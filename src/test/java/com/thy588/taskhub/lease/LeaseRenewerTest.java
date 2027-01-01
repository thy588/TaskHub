package com.thy588.taskhub.lease;

import com.thy588.taskhub.mapper.TaskMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 租约续期器单元测试（第 5 周缺口 1）：续租成功保留登记 / 注销不再续租 /
 * 所有权丢失停止续租 / 瞬时异常保留登记下轮重试。
 */
@ExtendWith(MockitoExtension.class)
class LeaseRenewerTest {

    @Mock
    private TaskMapper taskMapper;

    private LeaseRenewer renewer;

    @BeforeEach
    void setUp() {
        renewer = new LeaseRenewer(taskMapper, 30);
    }

    @Test
    void registeredTaskIsRenewedWithConfiguredLease() {
        when(taskMapper.renewLease(1L, "worker-1", 30)).thenReturn(1);
        renewer.register(1L, "worker-1");

        renewer.renewOnce();

        verify(taskMapper).renewLease(1L, "worker-1", 30);
        assertEquals(1, renewer.inFlightCount());

        renewer.unregister(1L);
        assertEquals(0, renewer.inFlightCount());
        renewer.renewOnce();
        verify(taskMapper, times(1)).renewLease(1L, "worker-1", 30);
    }

    @Test
    void unregisteredTaskIsNotRenewed() {
        renewer.register(2L, "worker-1");
        renewer.unregister(2L);

        renewer.renewOnce();

        verifyNoInteractions(taskMapper);
    }

    @Test
    void ownershipLostStopsRenewing() {
        when(taskMapper.renewLease(3L, "worker-1", 30)).thenReturn(0);
        renewer.register(3L, "worker-1");

        renewer.renewOnce();
        assertEquals(0, renewer.inFlightCount(), "续租 0 行说明所有权已丢失，应移除登记");

        renewer.renewOnce();
        verify(taskMapper, times(1)).renewLease(3L, "worker-1", 30);
    }

    @Test
    void transientFailureKeepsRegistrationForNextRound() {
        when(taskMapper.renewLease(4L, "worker-1", 30))
                .thenThrow(new RuntimeException("db down"))
                .thenReturn(1);
        renewer.register(4L, "worker-1");

        renewer.renewOnce();
        assertEquals(1, renewer.inFlightCount(), "数据库瞬时异常不清登记");

        renewer.renewOnce();
        verify(taskMapper, times(2)).renewLease(4L, "worker-1", 30);
        assertEquals(1, renewer.inFlightCount());
    }
}
