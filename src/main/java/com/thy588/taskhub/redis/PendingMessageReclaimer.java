package com.thy588.taskhub.redis;

import io.lettuce.core.Consumer;
import io.lettuce.core.StreamMessage;
import io.lettuce.core.XAutoClaimArgs;
import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands;
import io.lettuce.core.models.stream.ClaimedMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * PEL 闲置消息认领器：XAUTOCLAIM 的封装
 *
 * <p>它治的是消息层失联：消息已投递给某个消费者（进入 PEL）但长期未 ack——
 * 典型场景是"提交 SUCCEEDED 后、ack 前崩溃"（任务已是终态，消息却挂在死消费者名下）。
 * XAUTOCLAIM 扫描 PEL，把闲置超过阈值的消息转交给当前存活消费者。
 *
 * <p>为什么用原生命令：Spring Data Redis 3.2.5 的 StreamOperations 只有 XCLAIM，
 * 没有暴露 XAUTOCLAIM（后者一步完成"扫描 PEL + 按 idle 过滤 + 转移所有权"）。
 * 这里通过 Lettuce 原生异步命令 xautoclaim 调用，返回的消息转换成 MapRecord 交给
 * StreamMessageProcessor 的同一张分支表——库状态仍是唯一真相，重投不会重复执行。
 *
 * <p>闲置信道阈值（minIdle）必须大于正常执行耗时、与租约量级对齐：
 * 太短会把"正在执行"的消息抢走（产生冗余重投递），太长则故障恢复变慢。
 *
 * <p>第 5 周加固（缺口 6）：维护每个 workerId 的 next-start 游标——
 * XAUTOCLAIM 每轮返回 nextStartId，下一次从该位置继续扫描，扫描到末尾（返回 0-0）后重置。
 * 这样 PEL 积压很多时不会每轮都从 0-0 重扫前 count 条。
 */
@Component
public class PendingMessageReclaimer {

    private static final Logger log = LoggerFactory.getLogger(PendingMessageReclaimer.class);

    private final StringRedisTemplate redisTemplate;
    private final TaskStreamConfig streamConfig;

    /** 每个消费者（workerId）的 XAUTOCLAIM 扫描游标：workerId → next-start-id */
    private final Map<String, String> nextStartByWorker = new ConcurrentHashMap<>();

    public PendingMessageReclaimer(StringRedisTemplate redisTemplate, TaskStreamConfig streamConfig) {
        this.redisTemplate = redisTemplate;
        this.streamConfig = streamConfig;
    }

    /**
     * 认领 PEL 中闲置超过 minIdle 的消息（转交给 workerId 名下）。
     *
     * @param workerId 认领者（写入消费者名，也是后续 ack 的身份；同时是扫描游标的 key）
     * @param minIdle  最小闲置时长
     * @param count    单次最多认领条数
     * @return 认领到的消息（已转换成与 XREADGROUP 相同形态的 MapRecord，可直接交给处理器）
     */
    @SuppressWarnings("unchecked")
    public List<MapRecord<String, String, String>> claimIdlePending(String workerId,
                                                                   Duration minIdle,
                                                                   int count) {
        String streamKeyStr = streamConfig.streamKey();
        String groupStr = streamConfig.groupName();
        byte[] streamKey = streamKeyStr.getBytes(StandardCharsets.UTF_8);
        byte[] group = groupStr.getBytes(StandardCharsets.UTF_8);
        byte[] consumerName = workerId.getBytes(StandardCharsets.UTF_8);
        String startId = nextStartByWorker.getOrDefault(workerId, "0-0");

        ClaimedMessages<byte[], byte[]> claimed = redisTemplate.execute(
                (RedisCallback<ClaimedMessages<byte[], byte[]>>) connection -> {
                    Object nativeConnection = connection.getNativeConnection();
                    if (!(nativeConnection instanceof RedisClusterAsyncCommands<?, ?>)) {
                        throw new IllegalStateException(
                                "当前 Redis 原生连接不支持异步集群命令，无法调用 XAUTOCLAIM: "
                                        + nativeConnection.getClass().getName());
                    }
                    RedisClusterAsyncCommands<byte[], byte[]> commands =
                            (RedisClusterAsyncCommands<byte[], byte[]>) nativeConnection;
                    XAutoClaimArgs<byte[]> args = XAutoClaimArgs.Builder
                            .xautoclaim(Consumer.from(group, consumerName), minIdle, startId)
                            .count(count);
                    try {
                        return commands.xautoclaim(streamKey, args).get();
                    } catch (Exception e) {
                        throw new IllegalStateException("XAUTOCLAIM 执行失败", e);
                    }
                });

        if (claimed == null) {
            return List.of();
        }

        // 游标推进：next-start-id 为 0-0 表示本轮已扫到 PEL 末尾 → 重置，下轮从头开始
        String nextStart = claimed.getId();
        if (nextStart == null || nextStart.isEmpty() || "0-0".equals(nextStart)) {
            nextStartByWorker.remove(workerId);
        } else {
            nextStartByWorker.put(workerId, nextStart);
        }

        if (claimed.getMessages() == null || claimed.getMessages().isEmpty()) {
            log.debug("[PendingReclaimer] workerId={} startId={} 无闲置 pending 消息，nextStart={}",
                    workerId, startId, nextStart);
            return List.of();
        }

        List<MapRecord<String, String, String>> records = new ArrayList<>(claimed.getMessages().size());
        for (StreamMessage<byte[], byte[]> message : claimed.getMessages()) {
            // 已从流删除的 pending 条目可能没有消息体：以空 map 交给处理器，走"缺少 taskId → ack+跳过"清理 PEL
            Map<String, String> body = new HashMap<>();
            if (message.getBody() != null) {
                message.getBody().forEach((k, v) ->
                        body.put(new String(k, StandardCharsets.UTF_8), new String(v, StandardCharsets.UTF_8)));
            }
            records.add(StreamRecords.newRecord()
                    .in(streamKeyStr)
                    .withId(RecordId.of(message.getId()))
                    .ofMap(body));
        }
        log.debug("[PendingReclaimer] workerId={} startId={} 认领 {} 条闲置 pending 消息，nextStart={}",
                workerId, startId, records.size(), nextStart);
        return records;
    }

    /** 消费者退出时清理其扫描游标（避免 workerId 重启累积） */
    public void forgetWorker(String workerId) {
        nextStartByWorker.remove(workerId);
    }
}
