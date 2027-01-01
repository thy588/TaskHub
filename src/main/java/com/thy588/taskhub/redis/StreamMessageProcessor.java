package com.thy588.taskhub.redis;

import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.domain.TaskStatus;
import com.thy588.taskhub.handler.TaskHandler;
import com.thy588.taskhub.handler.TaskHandlerRegistry;
import com.thy588.taskhub.lease.LeaseRenewer;
import com.thy588.taskhub.mapper.TaskMapper;
import com.thy588.taskhub.util.BackoffUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

/**
 * 流消息处理器：消费循环里的分支表逻辑
 *
 * <p>可靠性纪律：
 * 1. 所有状态判断以 MySQL 为唯一真相（流驱动、库决策）;
 * 2. 只有返回 true 的分支才允许 ack——"还需要人处理"的消息一律留 PEL；
 * 3. claim、markSucceeded、markFailedRetry、markDead 都是带守卫的条件 UPDATE，影响行数定胜负。
 */
@Component
public class StreamMessageProcessor {

    private static final Logger log = LoggerFactory.getLogger(StreamMessageProcessor.class);

    private final TaskMapper taskMapper;
    private final TaskHandlerRegistry handlerRegistry;

    /** 第 5 周：心跳续期器——执行期间延长租约，避免长任务被监管者误回收 */
    private final LeaseRenewer leaseRenewer;

    /** 租约时长（秒）：可配 taskhub.worker.lease-seconds，默认 30（第 5 周从常量迁出） */
    private final int leaseSeconds;

    public StreamMessageProcessor(TaskMapper taskMapper,
                                  TaskHandlerRegistry handlerRegistry,
                                  LeaseRenewer leaseRenewer,
                                  @Value("${taskhub.worker.lease-seconds:30}") int leaseSeconds) {
        this.taskMapper = taskMapper;
        this.handlerRegistry = handlerRegistry;
        this.leaseRenewer = leaseRenewer;
        this.leaseSeconds = leaseSeconds;
    }

    /**
     * 处理一条已投递的消息。
     *
     * @param record   流消息（消息体含 taskId 字段）
     * @param workerId 本工位的标识（写入 owner，参与守卫）
     * @return true=可以 ack（已终态处理或已降级跳过）；false=不能 ack（消息留 PEL 等待重投递）
     */
    //往后的性能考虑：
    // 消息一直存在流中，前面先拿到任务id，紧接着就是查库操作
    // 可以查完库后再放到缓存中
    // 往后拿到任务id可以直接查缓存不用查库
    public boolean process(MapRecord<String, ?, ?> record, String workerId) {
        Object taskIdObj = record.getValue().get("taskId");
        //为什么会null，什么情况会触发，taskidobj这个是什么
        if (taskIdObj == null) {
            log.warn("[Worker] 消息缺少 taskId 字段，ack+跳过: msgId={}", record.getId());
            return true;
        }
        Long taskId;
        try {
            taskId = Long.valueOf(taskIdObj.toString());
            //taskid本身可能出现异常
        } catch (NumberFormatException e) {
            log.warn("[Worker] taskId 非法，ack+跳过: msgId={}, taskId={}", record.getId(), taskIdObj);
            return true;
        }
//-------------------------------以上是拿到任务id--------------------------------------------------------
        Task task = taskMapper.selectById(taskId);
        //幽灵消息：库中无此任务行。第 3 周 Outbox 化之后，提交路径已不可能产生
        //（事件行与任务行同事务，事件存在 ⇒ 任务存在）；此分支防的是流重放、人工误操作等防御性场景。
        if (task == null) {
            log.warn("[Worker] 幽灵消息：任务 {} 在 MySQL 不存在，ack+跳过", taskId);
            return true;
        }

        switch (task.getStatus()) {
            case WAITING:
                return processWaiting(task, workerId);
            case PROCESSING:
                // 已在别的持有者手里：重复投递的消息 ack+跳过，不执行、不抢。
                // 持有者若真的崩溃（租约到期），回收由 LeaseReclaimer 负责（任务行 → WAITING + 退避），
                // 到期后 scanner 补投新事件——消息层的旧 PEL 记录同样会被 XAUTOCLAIM 清理/重投。
                log.info("[Worker] 任务 {} 处于 PROCESSING（持有者 {}，租约截止 {}），ack+跳过",
                        taskId, task.getOwner(), task.getLeaseDeadline());
                return true;
            case SUCCEEDED:
            case DEAD:
                // 终态：重复投递的幂等消费核心——不重复执行，直接确认消息
                log.debug("[Worker] 任务 {} 已处于终态 {}，ack+跳过", taskId, task.getStatus());
                return true;
            default:
                log.warn("[Worker] 任务 {} 状态未知，ack+跳过", taskId);
                return true;
        }
    }

    /** WAITING 分支：claim 抢占 → 登记心跳 → 路由处理器执行 → 守卫提交 */
    private boolean processWaiting(Task task, String workerId) {
        // 原子抢占并写租约：租约截止时间由数据库时钟 NOW()+leaseSeconds 计算（与监管者回收条件同源）
        int claimRows = taskMapper.claim(task.getId(), workerId, leaseSeconds);
        //原子操作，update语句会返回影响的行数，影响0行代表抢占失败
        if (claimRows == 0) {
            // 抢占失败：其他工位已领取，或任务未到执行退避时间（claim 守卫的 next_execute_time 条件）
            //为什么未胜出要发ack，这不就代表了消息已经被消费了吗，但是实际上抢占失败和已消费是两个东西
            log.debug("[Worker] 任务 {} claim 未胜出（已被他人领取或退避期未满），ack+跳过", task.getId());
            return true;
        }

        // 第 5 周心跳：执行期间由 LeaseRenewer 定期延长 lease_deadline；任何结束路径都要注销
        leaseRenewer.register(task.getId(), workerId);
        try {
            TaskHandler handler = handlerRegistry.getHandler(task.getTaskType());
            if (handler == null) {
                // 降级策略 (c)（第 3 周）：未注册类型 → 守卫提交 DEAD + 现场 last_error → ack。
                // 不再释放回 WAITING：否则 scanner 会重投、Worker 又降级，形成"降级-重投热环"。
                int deadRows = taskMapper.markDead(task.getId(), workerId, "未注册处理器: " + task.getTaskType());
                if (deadRows == 0) {
                    // 所有权中途丢失：不 ack，消息留 PEL
                    log.error("[Worker] 任务 {} 未注册类型转 DEAD 提交失败（所有权已丢失），不 ack", task.getId());
                    return false;
                }
                log.error("[Worker] 任务 {} 的类型 [{}] 未注册处理器，已转 DEAD，ack",
                        task.getId(), task.getTaskType());
                return true;
            }

            String result;
            try {
                result = handler.execute(task);
            } catch (Exception e) {
                // 业务执行失败，退避三元组：回 WAITING + ack，重试由 scanner 到期触发
                //如果在执行任务的过程中是服务节点出问题，挂了，是否也会走这条路
                return handleExecutionFailure(task, workerId, e);
            }

            int commitRows = taskMapper.markSucceeded(task.getId(), workerId, result);
            if (commitRows == 0) {
                // 守卫提交失败：所有权中途丢失（被监管者回收），本次执行结果作废
                //任务执行成功但是更新状态失败，为什么
                log.error("[Worker] 任务 {} 守卫提交失败（所有权已丢失），不 ack", task.getId());
                return false;
            }

            log.info("[Worker] 任务 {} 执行成功并提交 SUCCEEDED，ack", task.getId());
            return true;
        } finally {
            leaseRenewer.unregister(task.getId());
        }
    }

    /**
     * 执行失败分支
     *
     * <p>为什么 ack：重试的触发器是 scanner（到期重投），不是 PEL 重投递——
     * 后者本周没有可控触发器（XAUTOCLAIM 是第 4 周）。ack 之后消息不再挂在本工位名下，
     * 任务行回到 WAITING 并写好退避时刻，到期后由 scanner 重新写事件 → relay 转发。
     *
     * <p>耗尽路径：retry_count 达到 max_retries 时转 DEAD + 保留现场，ack。
     *
     * @return true=守卫提交成功，可以 ack；false=所有权已丢失，不得 ack
     */
    private boolean handleExecutionFailure(Task task, String workerId, Exception cause) {
        //这一步为什么要判断是否为null，一开始创建任务的时候不就是设置好了固定数值，创建任务的时候也会出问题？
        int retryCount = task.getRetryCount() == null ? 0 : task.getRetryCount();
        int maxRetries = task.getMaxRetries() == null ? 0 : task.getMaxRetries();
        int newCount = retryCount + 1;

        String error = truncate(cause.toString());

        if (newCount >= maxRetries) {
            int deadRows = taskMapper.markDead(task.getId(), workerId, error);
            if (deadRows == 0) {
                log.error("[Worker] 任务 {} 重试耗尽转 DEAD 提交失败（所有权已丢失），不 ack", task.getId(), cause);
                return false;
            }
            log.error("[Worker] 任务 {} 重试耗尽（{}/{}），已转 DEAD，ack",
                    task.getId(), newCount, maxRetries, cause);
            return true;
        }

        // 退避三元组：retry_count+1 / next_execute_time=退避时刻 / 清 owner 与租约，一次写齐
        LocalDateTime nextExecuteTime = BackoffUtil.backoffAt(newCount);
        int retryRows = taskMapper.markFailedRetry(task.getId(), workerId, nextExecuteTime, error);
        if (retryRows == 0) {
            log.error("[Worker] 任务 {} 失败退避提交失败（所有权已丢失），不 ack", task.getId(), cause);
            return false;
        }
        log.warn("[Worker] 任务 {} 执行失败（{}/{}），已回 WAITING 并退避至 {}，ack 待 scanner 重投",
                task.getId(), newCount, maxRetries, nextExecuteTime, cause);
        return true;
    }

    /** last_error 列宽 1024，截断避免超长异常信息写库失败 */
    private String truncate(String s) {
        return s.length() > 1024 ? s.substring(0, 1024) : s;
    }
}
