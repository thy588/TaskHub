package com.thy588.taskhub.outbox;

import com.thy588.taskhub.domain.OutboxEvent;
import com.thy588.taskhub.mapper.OutboxEventMapper;
import com.thy588.taskhub.redis.StreamDispatcher;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Outbox relay：把已固化的分发意图转发到 Redis Stream（docs/04 第 4.3 节）。
 *
 * <p>它是全系统 XADD 的唯一作者。核心可靠性论证：
 * <ul>
 *   <li>事件行与任务行在同一个本地事务里落库 → 意图永不丢失；</li>
 *   <li>抢占用 CAS（PENDING→SENDING），防的是并发；</li>
 *   <li>崩溃窗口（XADD 成功、标 SENT 前）防不住 → 启动时把孤儿 SENDING 重置为 PENDING 重新转发；</li>
 *   <li>重复转发产生的重复消息由 Worker 分支表消化（终态跳过 / claim 互斥）——至少一次转发 + 下游幂等。</li>
 * </ul>
 *
 * <p>本周假设单实例：批量 CAS 之后"再查 SENDING"取回本轮批次是安全的，
 * 因为启动重置保证 SENDING 里没有上一程遗留。多实例化需要 owner 列（第 4 周）。
 *
 * <p>test profile 下不启动（避免集成测试期间往真实流里写消息）。
 */
@Component
@Profile("!test")
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    /** 单轮抢占上限：太小积压处理慢，太大单轮占用连接久 */
    private static final int BATCH_LIMIT = 50;

    private final OutboxEventMapper outboxEventMapper;
    private final StreamDispatcher streamDispatcher;

    public OutboxRelay(OutboxEventMapper outboxEventMapper, StreamDispatcher streamDispatcher) {
        this.outboxEventMapper = outboxEventMapper;
        this.streamDispatcher = streamDispatcher;
    }

    /**
     * 启动恢复：上一程 relay 死在半路的 SENDING 事件，结局未知，一律重置为 PENDING 重新转发。
     * 重复转发的代价是一条多余的消息，由下游幂等消化；不重置的代价是任务永久滞留。
     */
    @PostConstruct
    public void resetOrphans() {
        int rows = outboxEventMapper.resetOrphanSending();
        if (rows > 0) {
            log.warn("[Relay] 启动恢复：{} 条孤儿 SENDING 事件已重置为 PENDING（将重新转发，重复由下游幂等消化）", rows);
        }
    }

    /** 每 5 秒转发一批：抢占 → 逐条 XADD → 标 SENT；失败回退 PENDING 等下轮 */
    @Scheduled(fixedDelay = 5000)
    public void relayOnce() {
        int claimed = outboxEventMapper.claimPending(BATCH_LIMIT);
        if (claimed == 0) {
            return; // 无待转发事件
        }

        List<OutboxEvent> batch = outboxEventMapper.selectSending(BATCH_LIMIT);
        int sent = 0;
        for (OutboxEvent event : batch) {
            try {
                streamDispatcher.dispatchPayload(event.getPayload());
                outboxEventMapper.markSent(event.getId());
                sent++;
            } catch (Exception e) {
                // 意图已固化：回退为 PENDING，下轮重试；记录原因供排查
                outboxEventMapper.revertToPending(event.getId(), truncate(e.toString()));
                log.error("[Relay] 事件 {} 转发失败，已回退 PENDING: {}", event.getId(), e.toString());
            }
        }
        log.info("[Relay] 本轮抢占 {} 条，成功转发 {} 条", claimed, sent);
    }

    /** last_error 列宽 1024，截断避免超长异常信息写库失败 */
    private String truncate(String s) {
        return s.length() > 1024 ? s.substring(0, 1024) : s;
    }
}
