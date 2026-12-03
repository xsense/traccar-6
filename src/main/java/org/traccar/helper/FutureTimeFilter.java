/*
 * Copyright 2026 Anton Tananaev (anton@traccar.org)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.traccar.helper;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.traccar.model.Position;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.List;

/**
 * Handles decoded positions whose device or fix time lies in the future.
 * <p>
 * Seen in production: GPS module default time 1980-01-06 sent with a 2-digit year (decoded as 2080),
 * sentinel values such as 2099-12-31 23:59:58 or 2047-11-30 00:00 local, and corrupted year bits.
 * Such positions create events dated decades ahead (event_time in ClickHouse, Tracking Next).
 * <p>
 * Real-time positions get the server receive time (attributes {@code timeFromServer=true} and
 * {@code originalTime} in epoch milliseconds). Positions whose real time is unknown are dropped:
 * offline batch records ({@code offlineBatch=true}) or everything when {@code dropAll} is set.
 */
public final class FutureTimeFilter {

    private static final Logger LOGGER = LoggerFactory.getLogger(FutureTimeFilter.class);

    public static final long MAX_FUTURE_TIME_MS = 60 * 60 * 1000L;

    public static final String KEY_TIME_FROM_SERVER = "timeFromServer";
    public static final String KEY_ORIGINAL_TIME = "originalTime";

    private FutureTimeFilter() {
    }

    public static boolean isFuture(Date time, Date now) {
        return time != null && time.getTime() - now.getTime() > MAX_FUTURE_TIME_MS;
    }

    /**
     * @param decoded  decoder result (Position, collection of positions or anything else)
     * @param dropAll  drop future positions instead of correcting them to server time
     * @return decoded object with future positions corrected or removed; null if a single position was dropped
     */
    public static Object apply(Object decoded, boolean dropAll) {
        Date now = new Date();
        if (decoded instanceof Position position) {
            return process(position, dropAll, now) ? position : null;
        } else if (decoded instanceof Collection<?> collection) {
            boolean changed = false;
            List<Object> result = new ArrayList<>(collection.size());
            for (Object item : collection) {
                if (item instanceof Position position && !process(position, dropAll, now)) {
                    changed = true;
                } else {
                    result.add(item);
                }
            }
            return changed ? result : decoded;
        }
        return decoded;
    }

    private static boolean process(Position position, boolean dropAll, Date now) {
        Date deviceTime = position.getDeviceTime();
        Date fixTime = position.getFixTime();
        if (!isFuture(deviceTime, now) && !isFuture(fixTime, now)) {
            return true;
        }
        Date original = isFuture(deviceTime, now) ? deviceTime : fixTime;
        if (dropAll || position.getBoolean("offlineBatch")) {
            LOGGER.warn("Position dropped: future time {} for device {} protocol {}",
                    original, position.getDeviceId(), position.getProtocol());
            return false;
        }
        LOGGER.warn("Future time {} for device {} protocol {}, using server time",
                original, position.getDeviceId(), position.getProtocol());
        position.set(KEY_ORIGINAL_TIME, original.getTime());
        position.set(KEY_TIME_FROM_SERVER, true);
        position.setDeviceTime(now);
        position.setFixTime(now);
        return true;
    }

}
