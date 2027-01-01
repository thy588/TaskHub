package com.thy588.taskhub.outbox;

import com.thy588.taskhub.domain.OutboxEvent;
import com.thy588.taskhub.mapper.OutboxEventMapper;
import com.thy588.taskhub.redis.StreamDispatcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.UUID;

/**
 * Outbox relay：把已固化的分发意图转发到 Redis Stream
 *
 * <ul>
 *   <li>事件行与任务行在同一个本地事务里落库 → 意图永不丢失；</li>
 *   <li>抢占用 CAS（PENDING→SENDING，写 owner + claimed_at），防的是并发；</li>
 *   <li>崩溃窗口（投流成功、写 SENT 前）防不住 → SENDING 是"结局未知"的租约状态：
 *       超过 leaseSeconds 未标 SENT 的事件由 {@link OutboxEventMapper#resetStaleSending(int)}
 *       重置为 PENDING 重新转发（第 4 周：从"启动全量重置"升级为"按租约回收"，才能支持多实例）；</li>
 *   <li>重复转发产生的重复消息由 Worker 分支表消化（终态跳过 / claim 互斥）——至少一次转发 + 下游幂等。
 *       重复消息的任务 id 都一致：消息体存的就是 taskId。</li>
 * </ul>
 *
 * <p>第 4 周多实例化：
 * <ul>
 *   <li>每个 relay 实例有唯一 relayId（主机名-UUID前8位），只处理 owner = 自己的 SENDING 批次；</li>
 *   <li>所有确认/回退都带 owner 守卫：租约被其他实例接管后，旧实例的写操作影响 0 行、不会破坏状态；</li>
 *   <li>不再做启动全量重置——那会把其他存活实例正在转发的事件抢走。</li>
 * </ul>
 *
 * <p>test profile 下不启动（避免集成测试期间往真实流里写消息）。
 */
@Component
@Profile("!test")
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    /** 单轮抢占上限：太小积压处理慢，太大单轮占用连接久（taskhub.relay.batch-limit，默认 50） */
    private final int batchLimit;

    private final OutboxEventMapper outboxEventMapper;
    private final StreamDispatcher streamDispatcher;

    /** 本 relay 实例标识（多实例下区分"谁抢到的"） */
    private final String relayId;

    /** SENDING 租约时长（秒）：超时未标 SENT 的事件视为持有者已死，可被其他实例接管 */
    private final int leaseSeconds;

    public OutboxRelay(OutboxEventMapper outboxEventMapper,
                       StreamDispatcher streamDispatcher,
                       @Value("${taskhub.relay.lease-seconds:60}") int leaseSeconds,
                       @Value("${taskhub.relay.batch-limit:50}") int batchLimit) {
        this.outboxEventMapper = outboxEventMapper;
        this.streamDispatcher = streamDispatcher;
        this.leaseSeconds = leaseSeconds;
        this.batchLimit = Math.max(1, batchLimit);
        this.relayId = generateRelayId();
        log.info("[Relay] 实例已初始化: relayId={}, leaseSeconds={}, batchLimit={}",
                relayId, leaseSeconds, this.batchLimit);
    }

    /** relayId = 主机名-UUID前8位：UUID 保证全局唯一，主机名只为运维可读 */
    private String generateRelayId() {
        String host;
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            host = "unknown-host";
        }
        return host + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    /**
     * 每 5 秒一轮：回收过期 SENDING → 抢占一批 → 逐条 XADD → 标 SENT；失败回退 PENDING 等下轮。
     *
     * <p>批处理耗时必须远小于 leaseSeconds，否则自己的在途事件会被当作过期回收（产生重复转发，下游幂等消化）。
     */
    @Scheduled(fixedDelayString = "${taskhub.relay.interval-ms:5000}")
    public void relayOnce() {
        // 1. 回收死掉的 relay 实例遗留的 SENDING（租约过期或迁移遗留 claimed_at 为空）
        int stale = outboxEventMapper.resetStaleSending(leaseSeconds);
        if (stale > 0) {
            log.warn("[Relay] 回收过期 SENDING 事件 {} 条（持有者已失联或迁移遗留），将重新转发（重复由下游幂等消化）",
                    stale);
        }

        // 2. CAS 抢占一批 PENDING（写入 owner=本实例、claimed_at=NOW()）
        int claimed = outboxEventMapper.claimPending(relayId, batchLimit);
        if (claimed == 0) {
            return; // 无待转发事件
        }

        // 3. 只取回本实例抢到的批次（多实例下 SENDING 里可能混着别人的）
        List<OutboxEvent> batch = outboxEventMapper.selectSending(relayId, batchLimit);
        int sent = 0;
        for (OutboxEvent event : batch) {
            try {
                streamDispatcher.dispatchPayload(event.getPayload());
                int rows = outboxEventMapper.markSent(event.getId(), relayId);
                if (rows == 1) {
                    sent++;
                } else {
                    // 租约到期被其他实例接管：本次转发作废（对方会再转发一次，重复由下游幂等消化）
                    log.warn("[Relay] 事件 {} 标 SENT 未胜出（所有权已被接管），本次转发作废", event.getId());
                }
            } catch (Exception e) {
                // 意图已固化：回退为 PENDING，下轮重试；记录原因供排查
                int rows = outboxEventMapper.revertToPending(event.getId(), relayId, truncate(e.toString()));
                if (rows == 0) {
                    log.warn("[Relay] 事件 {} 回退 PENDING 未胜出（所有权已被接管），跳过: {}",
                            event.getId(), e.toString());
                } else {
                    log.error("[Relay] 事件 {} 转发失败，已回退 PENDING: {}", event.getId(), e.toString());
                }
            }
        }
        log.info("[Relay] 实例 {} 本轮抢占 {} 条，成功转发 {} 条", relayId, claimed, sent);
    }

    /** last_error 列宽 1024，截断避免超长异常信息写库失败 */
    private String truncate(String s) {
        return s.length() > 1024 ? s.substring(0, 1024) : s;
    }
}
