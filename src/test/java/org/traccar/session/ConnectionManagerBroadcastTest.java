package org.traccar.session;

import io.netty.util.Timeout;
import io.netty.util.Timer;
import org.junit.jupiter.api.Test;
import org.traccar.broadcast.BroadcastService;
import org.traccar.config.Config;
import org.traccar.config.Keys;
import org.traccar.database.DeviceLookupService;
import org.traccar.database.NotificationManager;
import org.traccar.model.Device;
import org.traccar.model.Position;
import org.traccar.session.cache.CacheManager;
import org.traccar.storage.Storage;

import java.util.Date;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ConnectionManagerBroadcastTest {

    private BroadcastService broadcastService;

    private ConnectionManager create(boolean positions, long deviceInterval) {
        Config config = mock(Config.class);
        when(config.getBoolean(Keys.BROADCAST_POSITIONS)).thenReturn(positions);
        when(config.getLong(Keys.BROADCAST_DEVICE_INTERVAL)).thenReturn(deviceInterval);
        when(config.getLong(Keys.STATUS_TIMEOUT)).thenReturn(600L);

        Device device = new Device();
        device.setId(1);
        device.setStatus(Device.STATUS_OFFLINE);
        CacheManager cacheManager = mock(CacheManager.class);
        when(cacheManager.getObject(eq(Device.class), anyLong())).thenReturn(device);

        Timer timer = mock(Timer.class);
        when(timer.newTimeout(any(), anyLong(), any())).thenReturn(mock(Timeout.class));

        broadcastService = mock(BroadcastService.class);
        return new ConnectionManager(
                config, cacheManager, mock(Storage.class), mock(NotificationManager.class), timer,
                broadcastService, mock(DeviceLookupService.class));
    }

    @Test
    public void testDefaultBroadcastsEverything() {
        var connectionManager = create(true, 0);
        for (int i = 0; i < 5; i++) {
            connectionManager.updateDevice(1, Device.STATUS_ONLINE, new Date());
            connectionManager.updatePosition(true, new Position());
        }
        verify(broadcastService, times(5)).updateDevice(eq(true), any());
        verify(broadcastService, times(5)).updatePosition(eq(true), any());
    }

    @Test
    public void testThrottled() {
        var connectionManager = create(false, 3600);
        for (int i = 0; i < 5; i++) {
            connectionManager.updateDevice(1, Device.STATUS_ONLINE, new Date());
            connectionManager.updatePosition(true, new Position());
        }
        // first message (status change) only
        verify(broadcastService, times(1)).updateDevice(eq(true), any());
        verify(broadcastService, never()).updatePosition(anyBoolean(), any());

        // status change is always broadcast
        connectionManager.updateDevice(1, Device.STATUS_UNKNOWN, null);
        verify(broadcastService, times(2)).updateDevice(eq(true), any());

        // device reported online by another instance resets the throttle
        connectionManager.updateDevice(1, Device.STATUS_ONLINE, new Date());
        verify(broadcastService, times(3)).updateDevice(eq(true), any());
        Device remote = new Device();
        remote.setId(1);
        remote.setStatus(Device.STATUS_ONLINE);
        connectionManager.updateDevice(false, remote);
        connectionManager.updateDevice(1, Device.STATUS_ONLINE, new Date());
        verify(broadcastService, times(4)).updateDevice(eq(true), any());
    }

}
