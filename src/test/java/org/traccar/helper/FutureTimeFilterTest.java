package org.traccar.helper;

import org.junit.jupiter.api.Test;
import org.traccar.model.Position;

import java.util.Date;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class FutureTimeFilterTest {

    private static final long YEAR_2080 = 3471552036000L; // 2080-01-06 00:00:36 UTC

    private static Position position(long time) {
        Position position = new Position("test");
        position.setTime(new Date(time));
        return position;
    }

    @Test
    public void testNormalTimeKept() {
        Position position = position(System.currentTimeMillis() - 60_000);
        Date time = position.getFixTime();
        assertSame(position, FutureTimeFilter.apply(position, false));
        assertEquals(time, position.getFixTime());
        assertNull(position.getAttributes().get(FutureTimeFilter.KEY_TIME_FROM_SERVER));
    }

    @Test
    public void testSmallClockDriftKept() {
        Position position = position(System.currentTimeMillis() + 5 * 60_000);
        FutureTimeFilter.apply(position, false);
        assertNull(position.getAttributes().get(FutureTimeFilter.KEY_TIME_FROM_SERVER));
    }

    @Test
    public void testFutureTimeUsesServerTime() {
        Position position = position(YEAR_2080);
        assertSame(position, FutureTimeFilter.apply(position, false));
        assertTrue(Math.abs(position.getFixTime().getTime() - System.currentTimeMillis()) < 60_000);
        assertEquals(position.getFixTime(), position.getDeviceTime());
        assertEquals(true, position.getAttributes().get(FutureTimeFilter.KEY_TIME_FROM_SERVER));
        assertEquals(YEAR_2080, position.getAttributes().get(FutureTimeFilter.KEY_ORIGINAL_TIME));
    }

    @Test
    public void testFutureTimeDropped() {
        assertNull(FutureTimeFilter.apply(position(YEAR_2080), true));

        Position offline = position(YEAR_2080);
        offline.set("offlineBatch", true);
        Position normal = position(System.currentTimeMillis());
        Object result = FutureTimeFilter.apply(List.of(offline, normal), false);
        assertEquals(List.of(normal), result);
    }

    @Test
    public void testOtherObjectsUntouched() {
        assertNull(FutureTimeFilter.apply(null, true));
        assertEquals("x", FutureTimeFilter.apply("x", true));
    }

}
