package org.traccar.handler;

import org.junit.jupiter.api.Test;
import org.traccar.helper.UnitsConverter;
import org.traccar.model.Position;
import org.traccar.session.cache.CacheManager;

import java.util.Date;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class OutdatedHandlerTest {

    @Test
    public void testSpeedNotConvertedAgain() {

        for (int speed = 0; speed <= 200; speed++) {

            Position last = new Position();
            last.setFixTime(new Date());
            last.setSpeed(UnitsConverter.knotsFromKph(speed));
            assertEquals(speed, last.getSpeed());

            var cacheManager = mock(CacheManager.class);
            OutdatedHandler handler = new OutdatedHandler(cacheManager);

            // consecutive outdated positions must keep the last known speed
            for (int i = 0; i < 5; i++) {
                when(cacheManager.getPosition(anyLong())).thenReturn(last);
                Position position = new Position();
                position.setDeviceTime(new Date());
                position.setOutdated(true);
                handler.onPosition(position, filtered -> { });
                assertEquals(speed, position.getSpeed());
                last = position;
            }
        }

    }

}
