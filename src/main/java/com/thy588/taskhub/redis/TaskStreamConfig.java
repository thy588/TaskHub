package com.thy588.taskhub.redis;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * Redis Streams 基础设施（第 2 周模块 1）。
 *
 * <p>职责：
 * <ul>
 *   <li>定义流名称与消费者组名称（后续模块统一引用这里的常量）</li>
 *   <li>应用启动时幂等创建消费者组（XGROUP CREATE ... 0 MKSTREAM）</li>
 * </ul>
 *
 * <p>为什么从 0 开始消费：组被删除重建后会重放历史消息，
 * 配合消费端的幂等分支（已 SUCCEEDED 的任务 ack+跳过），重放是安全的。
 */
@Component
public class TaskStreamConfig {

    /** 流名称：任务分发的唯一通道 */
    public static final String STREAM_KEY = "taskhub:stream";

    /** 消费者组名称：所有 Worker 在组内竞争领取任务 */
    public static final String GROUP_NAME = "taskhub-workers";

    private static final Logger log = LoggerFactory.getLogger(TaskStreamConfig.class);

    private final StringRedisTemplate redisTemplate;

    public TaskStreamConfig(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    /**
     * 启动时创建消费者组。
     * BUSYGROUP（组已存在，重启场景）视为正常；其他异常直接抛出导致启动失败——
     * 第 2 周系统已硬依赖 Redis，隐藏依赖比启动失败更有害。
     */
    @PostConstruct
    public void initConsumerGroup() {
        try {
            redisTemplate.opsForStream().createGroup(STREAM_KEY, ReadOffset.from("0"), GROUP_NAME);
            log.info("[TaskStream] 消费者组已创建: stream={}, group={}, 从头开始消费", STREAM_KEY, GROUP_NAME);
        } catch (Exception e) {
            if (isGroupAlreadyExists(e)) {
                log.info("[TaskStream] 消费者组已存在（重启场景）: stream={}, group={}", STREAM_KEY, GROUP_NAME);
            } else {
                throw new IllegalStateException(
                        "消费者组创建失败，请检查 Redis 是否在线: " + STREAM_KEY, e);
            }
        }
    }

    /** Lettuce 把 Redis 服务端错误包在嵌套异常里，沿 cause 链查找 BUSYGROUP */
    private boolean isGroupAlreadyExists(Exception e) {
        Throwable current = e;
        while (current != null) {
            String msg = current.getMessage();
            if (msg != null && msg.contains("BUSYGROUP")) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
