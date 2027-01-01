package com.thy588.taskhub.redis;

import io.lettuce.core.XTrimArgs;
import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.PendingMessagesSummary;
import org.springframework.data.redis.connection.stream.StreamInfo;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * 流维护（第 5 周缺口 6）：安全裁剪历史消息 + 清理死消费者
 *
 * <p><b>XTRIM MINID 安全修剪</b>：只删除"确定不会再被任何 pending 需要的"历史条目。
 * 安全阈值取：
 * <ul>
 *   <li>PEL 非空 → 最小 pending 消息 ID（MINID 只删严格小于它的条目，pending 全部保留）；</li>
 *   <li>PEL 为空 → 消费组 lastDeliveredId（未投递的新消息 ID 都更大，不会被删）；</li>
 *   <li>组不存在 / lastDeliveredId 为 0-0 → 不裁剪。</li>
 * </ul>
 * 用精确（非 "~"）修剪，保证不会多删。
 *
 * <p><b>XGROUP DELCONSUMER 清理死消费者</b>：Worker 每次启动/每线程名字都不同（主机名-UUID8），
 * 死消费者会一直留在组里。只删除同时满足"pending==0 且心跳键已不存在"的消费者——
 * Worker 每轮循环刷新心跳键（TTL = taskhub.stream.consumer-heartbeat-ttl-ms，默认 30s），
 * 存活 Worker 的键在，死/重启前旧名与手工创建的幽灵消费者键不在。
 * 不用 XINFO idle 判活：Redis 6.2 对"存活但空闲阻塞"的消费者 idle 也会持续增长（端到端实测踩到，会误删存活 Worker）。
 * 有 pending 的消费者绝不删除（删了会丢掉它的 PEL 记录）。
 *
 * <p>两者都只做运维清理，不改任何任务状态；失败只记日志，下轮重试。test profile 下不启动。
 */
@Component
@Profile("!test")
public class StreamMaintenance {

    private static final Logger log = LoggerFactory.getLogger(StreamMaintenance.class);

    private final StringRedisTemplate redisTemplate;
    private final TaskStreamConfig streamConfig;
    private final boolean enabled;

    public StreamMaintenance(StringRedisTemplate redisTemplate,
                             TaskStreamConfig streamConfig,
                             @Value("${taskhub.stream.maintenance-enabled:true}") boolean enabled) {
        this.redisTemplate = redisTemplate;
        this.streamConfig = streamConfig;
        this.enabled = enabled;
    }

    @Scheduled(fixedDelayString = "${taskhub.stream.maintenance-interval-ms:60000}")
    public void maintainOnce() {
        if (!enabled) {
            return;
        }
        try {
            int consumersRemoved = cleanIdleConsumers();
            Long trimmed = trimStream();
            if (consumersRemoved > 0 || (trimmed != null && trimmed > 0)) {
                log.info("[StreamMaintenance] 本轮维护完成: 清理死消费者 {} 个，XTRIM 删除 {} 条",
                        consumersRemoved, trimmed == null ? 0 : trimmed);
            }
        } catch (Exception e) {
            if (TaskStreamConfig.isNoGroup(e)) {
                log.debug("[StreamMaintenance] 消费组暂不存在，跳过本轮（Worker 会负责重建）");
            } else {
                log.warn("[StreamMaintenance] 本轮维护失败（下轮重试）: {}", e.toString());
            }
        }
    }

    /** 清理"无 pending 且心跳键不存在"的死消费者，返回清理数量 */
    int cleanIdleConsumers() {
        String key = streamConfig.streamKey();
        String group = streamConfig.groupName();
        StreamOperations<String, Object, Object> streamOps = redisTemplate.opsForStream();
        StreamInfo.XInfoConsumers consumers = streamOps.consumers(key, group);
        if (consumers == null || consumers.isEmpty()) {
            return 0;
        }
        int removed = 0;
        for (StreamInfo.XInfoConsumer consumer : consumers) {
            if (consumer.pendingCount() != 0) {
                continue; // 有 pending 的消费者绝不删（会丢 PEL 记录）
            }
            String heartbeatKey = streamConfig.consumerHeartbeatKey(consumer.consumerName());
            if (Boolean.TRUE.equals(redisTemplate.hasKey(heartbeatKey))) {
                continue; // 心跳键仍有效：存活 Worker（可能正空闲阻塞在 XREADGROUP）
            }
            Boolean ok = streamOps.deleteConsumer(key, Consumer.from(group, consumer.consumerName()));
            if (Boolean.TRUE.equals(ok)) {
                removed++;
                log.info("[StreamMaintenance] 清理死消费者: name={}, pending=0, 心跳键已过期",
                        consumer.consumerName());
            }
        }
        return removed;
    }

    /**
     * 安全修剪流历史：XTRIM MINID &lt;安全阈值&gt;。
     *
     * @return 删除条数；无法确定安全阈值或执行失败抛异常时由 {@link #maintainOnce()} 处理
     */
    Long trimStream() {
        String key = streamConfig.streamKey();
        String group = streamConfig.groupName();
        StreamOperations<String, Object, Object> streamOps = redisTemplate.opsForStream();

        PendingMessagesSummary pending = streamOps.pending(key, group);
        String threshold;
        if (pending != null && pending.getTotalPendingMessages() > 0) {
            threshold = pending.minMessageId();
        } else {
            String lastDelivered = null;
            StreamInfo.XInfoGroups groups = streamOps.groups(key);
            if (groups != null) {
                for (StreamInfo.XInfoGroup g : groups) {
                    if (group.equals(g.groupName())) {
                        lastDelivered = g.lastDeliveredId();
                        break;
                    }
                }
            }
            threshold = lastDelivered;
        }
        if (threshold == null || threshold.isEmpty() || threshold.startsWith("0-0")) {
            return 0L; // 组内尚无已投递消息：不裁剪
        }

        Long removed = xtrimMinId(key, threshold);
        if (removed != null && removed > 0) {
            log.info("[StreamMaintenance] XTRIM 流 {} 清理 {} 条历史消息（安全阈值 minId={}）",
                    key, removed, threshold);
        }
        return removed;
    }

    /** 原生 XTRIM MINID（Spring StreamOperations.trim 只有 MAXLEN 形式） */
    @SuppressWarnings("unchecked")
    private Long xtrimMinId(String streamKey, String minId) {
        byte[] keyBytes = streamKey.getBytes(StandardCharsets.UTF_8);
        return redisTemplate.execute((RedisCallback<Long>) connection -> {
            Object nativeConnection = connection.getNativeConnection();
            if (!(nativeConnection instanceof RedisClusterAsyncCommands<?, ?>)) {
                throw new IllegalStateException(
                        "当前 Redis 原生连接不支持异步集群命令，无法调用 XTRIM: "
                                + nativeConnection.getClass().getName());
            }
            RedisClusterAsyncCommands<byte[], byte[]> commands =
                    (RedisClusterAsyncCommands<byte[], byte[]>) nativeConnection;
            XTrimArgs args = new XTrimArgs().exactTrimming().minId(minId);
            try {
                return commands.xtrim(keyBytes, args).get();
            } catch (Exception e) {
                throw new IllegalStateException("XTRIM 执行失败", e);
            }
        });
    }
}
