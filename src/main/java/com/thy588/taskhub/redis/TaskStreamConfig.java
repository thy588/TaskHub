package com.thy588.taskhub.redis;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * Redis Streams 基础设施
 *
 * <p>职责：
 * <ul>
 *   <li>流名称与消费者组名称（第 5 周加固：从 static 常量改为可配置属性
 *       taskhub.stream.key / taskhub.stream.group，默认值与原常量一致）</li>
 *   <li>启动时幂等创建消费者组（XGROUP CREATE ... 0 MKSTREAM）</li>
 *   <li>第 5 周加固：运行期自愈——Redis 重启且丢失数据时消费组会消失，Worker/维护任务
 *       收到 NOGROUP 后调用 {@link #ensureConsumerGroup()} 重建（带 5s 节流，避免日志与命令风暴）</li>
 * </ul>
 *
 * <p>为什么从 0 开始消费：组被删除重建后会重放历史消息，
 * 配合消费端的幂等分支（已 SUCCEEDED 的任务 ack+跳过），重放是安全的。
 */
@Component
public class TaskStreamConfig {

    private static final Logger log = LoggerFactory.getLogger(TaskStreamConfig.class);

    /** 运行期重建消费组的节流窗口：同一时刻只允许一次建组尝试 */
    private static final long ENSURE_THROTTLE_MS = 5000;

    private final StringRedisTemplate redisTemplate;

    private final String streamKey;

    private final String groupName;

    /** 最近一次运行期建组尝试时刻（volatile + synchronized 方法保证可见/互斥） */
    private volatile long lastEnsureAttemptAt = 0L;

    public TaskStreamConfig(StringRedisTemplate redisTemplate,
                            @Value("${taskhub.stream.key:taskhub:stream}") String streamKey,
                            @Value("${taskhub.stream.group:taskhub-workers}") String groupName) {
        this.redisTemplate = redisTemplate;
        this.streamKey = streamKey;
        this.groupName = groupName;
    }

    /** 流名称（可配置：taskhub.stream.key） */
    public String streamKey() {
        return streamKey;
    }

    /** 消费者组名称（可配置：taskhub.stream.group） */
    public String groupName() {
        return groupName;
    }

    /**
     * 消费者存活心跳键（第 5 周）：Worker 每轮循环 SET ... EX ttl 续期；
     * 停机/崩溃后键自动过期。流维护据此判断消费者是否还活着（不再依赖 XINFO idle——
     * Redis 6.2 的空闲阻塞消费者 idle 也会增长，会误删存活 Worker）。
     */
    public String consumerHeartbeatKey(String workerId) {
        return "taskhub:consumer:" + groupName + ":" + workerId;
    }

    /**
     * 启动时创建消费者组。
     * BUSYGROUP（组已存在，重启场景）视为正常；其他异常直接抛出导致启动失败——
     * 系统已硬依赖 Redis，隐藏依赖比启动失败更有害。
     */
    @PostConstruct
    public void initConsumerGroup() {
        try {
            ensureConsumerGroupNow();
        } catch (RuntimeException e) {
            throw new IllegalStateException(
                    "消费者组初始化失败，请检查 Redis 是否在线: stream=" + streamKey + ", group=" + groupName, e);
        }
    }

    /**
     * 运行期幂等确保消费组存在（带节流）。
     *
     * @return true=本次确实执行了建组尝试且成功（含"组已存在"）；false=处于节流窗口内，本次未尝试
     * @throws IllegalStateException Redis 不可用或建组失败（由调用方决定是否吞掉并重试）
     */
    public synchronized boolean ensureConsumerGroup() {
        long now = System.currentTimeMillis();
        if (lastEnsureAttemptAt != 0 && now - lastEnsureAttemptAt < ENSURE_THROTTLE_MS) {
            return false;
        }
        lastEnsureAttemptAt = now;
        ensureConsumerGroupNow();
        return true;
    }

    private void ensureConsumerGroupNow() {
        try {
            redisTemplate.opsForStream().createGroup(streamKey, ReadOffset.from("0"), groupName);
            log.info("[TaskStream] 消费者组已创建: stream={}, group={}, 从头开始消费", streamKey, groupName);
        } catch (Exception e) {
            if (isGroupAlreadyExists(e)) {
                log.info("[TaskStream] 消费者组已存在（重启/自愈场景）: stream={}, group={}", streamKey, groupName);
            } else {
                throw new IllegalStateException(
                        "消费者组创建失败: stream=" + streamKey + ", group=" + groupName, e);
            }
        }
    }

    /** Redis/Lettuce 把服务端错误包在嵌套异常里，沿 cause 链查找 BUSYGROUP */
    public static boolean isGroupAlreadyExists(Throwable e) {
        return causeChainContains(e, "BUSYGROUP");
    }

    /** 沿 cause 链判断是否为 NOGROUP（消费组不存在：Redis 重启丢数据/被手工删除的典型症状） */
    public static boolean isNoGroup(Throwable e) {
        return causeChainContains(e, "NOGROUP");
    }

    private static boolean causeChainContains(Throwable e, String keyword) {
        Throwable current = e;
        while (current != null) {
            String msg = current.getMessage();
            if (msg != null && msg.contains(keyword)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
