package com.thy588.taskhub.lease;

import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.mapper.TaskMapper;
import com.thy588.taskhub.util.BackoffUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 租约监管者（第 4 周）：回收"持有者失联"的 PROCESSING 任务
 *
 * <p>它治的是第 3 周遗留的崩溃型失败：Worker claim 成功后进程死亡（OOM / kill / 断电），
 * 任务永远停在 PROCESSING，没人提交、没人释放——路 B 只覆盖"处理器抛异常"。
 *
 * <p>判据是租约过期（lease_deadline &lt; NOW()），不是"消息有没有被 ack"：
 * <ul>
 *   <li>租约是任务行的所有权凭证；持有者死亡后无法续租，租约到期即可判定失联；</li>
 *   <li>回收动作 = 守卫 UPDATE：清所有权 + retry_count+1 + 执行侧退避 + 回 WAITING（或耗尽转 DEAD）。</li>
 * </ul>
 *
 * <p>为什么回收也要 retry_count+1：若崩溃不计数，一个让 Worker 必崩的任务会
 * 在 WAITING↔PROCESSING 之间无限循环。
 * 回收消耗重试预算后，崩溃循环最多 max_retries 次就会转 DEAD 止损。
 *
 * <p>只改任务行、不写流：回收回 WAITING 的任务到期后由 scanner 补投事件 → relay 转发。
 * 全系统 XADD 的作者仍然只有 relay。
 *
 * <p>并发安全：守卫包含 status='PROCESSING' AND lease_deadline &lt; NOW()。
 * 若持有者在扫描与回收之间抢先提交了 SUCCEEDED，UPDATE 影响 0 行，结果优先。
 *
 * <p>test profile 下不启动（集成测试不运行后台线程）。
 */
//监管者处理的是worker出问题后当前正在执行的任务该怎么重试的问题
    //扫描者是处理投流的问题
    //所以，监管者面对的任务应该不需要有重试机制的策略，毕竟问题并不是出在任务本身
@Component
@Profile("!test")
public class LeaseReclaimer {

    private static final Logger log = LoggerFactory.getLogger(LeaseReclaimer.class);

    /** 单轮回收上限（taskhub.lease.reclaim-limit，默认 100） */
    private final int reclaimLimit;

    private final TaskMapper taskMapper;

    public LeaseReclaimer(TaskMapper taskMapper,
                          @Value("${taskhub.lease.reclaim-limit:100}") int reclaimLimit) {
        this.taskMapper = taskMapper;
        this.reclaimLimit = Math.max(1, reclaimLimit);
    }

    /** 每轮扫描一次过期租约（间隔 taskhub.lease.reclaim-interval-ms，默认 5s） */
    @Scheduled(fixedDelayString = "${taskhub.lease.reclaim-interval-ms:5000}")
    public void reclaimOnce() {
        List<Task> expired = taskMapper.selectExpiredProcessing(reclaimLimit);
        if (expired.isEmpty()) {
            return;
        }

        int retried = 0;
        int dead = 0;
        for (Task task : expired) {
            if (task.getOwner() == null) {
                // 脏数据防御：正常 claim 必写 owner；NULL 无法通过 owner 守卫，跳过并告警
                log.warn("[Reclaimer] 任务 {} 处于 PROCESSING 但 owner 为空，跳过", task.getId());
                continue;
            }
            int retryCount = task.getRetryCount() == null ? 0 : task.getRetryCount();
            int maxRetries = task.getMaxRetries() == null ? 0 : task.getMaxRetries();
            int newCount = retryCount + 1;

            if (newCount >= maxRetries) {
                int rows = taskMapper.markReclaimedDead(task.getId(), task.getOwner(),
                        truncate("租约超时回收（原持有者: " + task.getOwner() + "），第 "
                                + newCount + " 次尝试耗尽重试"));
                if (rows == 1) {
                    dead++;
                    log.error("[Reclaimer] 任务 {} 租约超时且重试耗尽（{}/{}），已转 DEAD，原持有者={}",
                            task.getId(), newCount, maxRetries, task.getOwner());
                } else {
                    log.info("[Reclaimer] 任务 {} 回收转 DEAD 未胜出（状态/所有权已变），跳过", task.getId());
                }
                continue;
            }

            LocalDateTime nextExecuteTime = BackoffUtil.backoffAt(newCount);
            int rows = taskMapper.markReclaimedRetry(task.getId(), task.getOwner(), nextExecuteTime,
                    truncate("租约超时回收（原持有者: " + task.getOwner() + "），第 " + newCount
                            + " 次尝试，退避后重试"));
            if (rows == 1) {
                retried++;
                log.warn("[Reclaimer] 任务 {} 租约超时（原持有者 {}），已回收：重试 {}/{}，退避至 {}",
                        task.getId(), task.getOwner(), newCount, maxRetries, nextExecuteTime);
            } else {
                log.info("[Reclaimer] 任务 {} 回收未胜出（状态/所有权已变），跳过", task.getId());
            }
        }
        log.info("[Reclaimer] 本轮过期 {} 条，回收回 WAITING {} 条，转 DEAD {} 条",
                expired.size(), retried, dead);
    }

    /** last_error 列宽 1024，截断避免超长信息写库失败 */
    private String truncate(String s) {
        return s.length() > 1024 ? s.substring(0, 1024) : s;
    }
}
