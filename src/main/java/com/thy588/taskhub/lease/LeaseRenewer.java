package com.thy588.taskhub.lease;

import com.thy588.taskhub.mapper.TaskMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 租约续期器（心跳，第 5 周缺口 1）
 *
 * <p>它治的是第 4 周记录的边界：处理器执行时长超过租约（默认 30s）会被 LeaseReclaimer
 * 误判为"持有者失联"而回收、消耗一次 retry，甚至导致重复执行。
 *
 * <p>工作方式：
 * <ul>
 *   <li>Worker claim 成功后调用 {@link #register(Long, String)} 登记在途任务（taskId → owner）；</li>
 *   <li>本组件按 {@code taskhub.lease.renew-interval-ms}（默认 10s）周期性调用
 *       {@link TaskMapper#renewLease(Long, String, int)} 把 lease_deadline 推到 NOW()+leaseSeconds；</li>
 *   <li>处理器结束（成功/失败/降级）后 Worker 在 finally 中 {@link #unregister(Long)}；</li>
 *   <li>续租返回 0 行 = 所有权已丢失（被回收/已提交/已转 DEAD）：停止续租并记 WARN；</li>
 *   <li>续租抛异常（数据库抖动）时保留登记，下一轮重试——租约窗口（30s）远大于
 *       续租间隔（10s），偶发一两轮失败不会让租约过期。</li>
 * </ul>
 *
 * <p>不标 @Profile("!test")：它是 {@code StreamMessageProcessor} 的依赖（测试上下文也会创建处理器），
 * 无在途任务时 {@link #renewOnce()} 直接返回，不产生任何副作用。
 */
@Component
public class LeaseRenewer {

    private static final Logger log = LoggerFactory.getLogger(LeaseRenewer.class);

    private final TaskMapper taskMapper;
    private final int leaseSeconds;

    /** 在途任务登记表：taskId → owner（本实例内，线程安全） */
    private final Map<Long, String> inFlight = new ConcurrentHashMap<>();

    public LeaseRenewer(TaskMapper taskMapper,
                        @Value("${taskhub.worker.lease-seconds:30}") int leaseSeconds) {
        this.taskMapper = taskMapper;
        this.leaseSeconds = leaseSeconds;
    }

    /** 处理器开始执行前登记：接下来由心跳负责续租 */
    public void register(Long taskId, String owner) {
        inFlight.put(taskId, owner);
    }

    /** 处理器结束（任何路径）后注销：停止续租 */
    public void unregister(Long taskId) {
        inFlight.remove(taskId);
    }

    /** 当前在途登记数（测试/观测用） */
    public int inFlightCount() {
        return inFlight.size();
    }

    /**
     * 每轮续租：成功的留在登记表；守卫返回 0 行说明所有权已丢失，移除登记并告警。
     * 异常不清除登记（可能是数据库瞬时抖动，下一轮重试）。
     */
    @Scheduled(fixedDelayString = "${taskhub.lease.renew-interval-ms:10000}")
    public void renewOnce() {
        if (inFlight.isEmpty()) {
            return;
        }
        int renewed = 0;
        int lost = 0;
        int failed = 0;
        for (Map.Entry<Long, String> entry : inFlight.entrySet()) {
            Long taskId = entry.getKey();
            String owner = entry.getValue();
            try {
                int rows = taskMapper.renewLease(taskId, owner, leaseSeconds);
                if (rows == 1) {
                    renewed++;
                } else {
                    lost++;
                    inFlight.remove(taskId, owner);
                    log.warn("[LeaseRenewer] 任务 {} 续租未胜出（所有权已丢失，原持有者 {}），停止续租",
                            taskId, owner);
                }
            } catch (Exception e) {
                failed++;
                log.error("[LeaseRenewer] 任务 {} 续租异常，保留登记下轮重试: {}", taskId, e.toString());
            }
        }
        if (renewed > 0 || lost > 0 || failed > 0) {
            log.debug("[LeaseRenewer] 本轮续租成功 {}，所有权丢失 {}，异常 {}（lease={}s）",
                    renewed, lost, failed, leaseSeconds);
        }
    }
}
