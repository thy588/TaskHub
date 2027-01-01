package com.thy588.taskhub.redis;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

/**
 * 优雅停机单元测试（第 5 周缺口 3）：
 * 1) 默认在等待窗口内 join 消费线程，让其自行退出（不立刻中断）；
 * 2) 等待窗口为 0 时立即中断线程并快速返回。
 */
@ExtendWith(MockitoExtension.class)
class StreamWorkerStopTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOps;

    @Mock
    private StreamMessageProcessor processor;

    @Mock
    private PendingMessageReclaimer pendingMessageReclaimer;

    @Mock
    private TaskStreamConfig streamConfig;

    private StreamWorker newWorker(int shutdownAwaitSeconds) {
        when(streamConfig.streamKey()).thenReturn("s:stream");
        when(streamConfig.groupName()).thenReturn("s:group");
        when(streamConfig.consumerHeartbeatKey(anyString())).thenReturn("hb:key");
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        // 让消费循环不断抛异常并进入 2 秒退避睡眠，模拟"在途等待"
        when(redisTemplate.opsForStream()).thenThrow(new RuntimeException("redis down"));
        return new StreamWorker(redisTemplate, processor, pendingMessageReclaimer, streamConfig,
                1, 10, 60, 0, shutdownAwaitSeconds, 30_000);
    }

    @Test
    void stopWaitsForWorkerLoopToExitWithinGraceWindow() throws Exception {
        StreamWorker worker = newWorker(5);
        worker.run(null);
        Thread.sleep(300); // 让消费线程进入 2s 异常退避睡眠

        long start = System.nanoTime();
        worker.stop();
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;

        assertTrue(elapsedMs < 4000, "优雅停机应在等待窗口内等线程自行退出（实际 " + elapsedMs + "ms）");
    }

    @Test
    void stopWithZeroGraceInterruptsAndReturnsImmediately() throws Exception {
        StreamWorker worker = newWorker(0);
        worker.run(null);
        Thread.sleep(300);

        long start = System.nanoTime();
        worker.stop();
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;

        assertTrue(elapsedMs < 1000, "等待窗口为 0 时应立即中断并返回（实际 " + elapsedMs + "ms）");
    }
}
