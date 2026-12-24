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
package org.traccar.handler.events;

import jakarta.inject.Inject;
import org.traccar.model.Event;
import org.traccar.model.Position;

import java.util.List;

/**
 * Reports every breath test, whatever the result. Completed tests (passed or exceeded) are also reported as an alarm.
 */
public class AlcoholEventHandler extends BaseEventHandler {

    public static final String KEY_ALCOHOL_TEST = "alcoholTest";
    public static final String TEST_STARTED = "started";
    public static final String TEST_RESULT = "result";

    private static final List<String> RESULT_KEYS = List.of(
            "alcoholState", "alcoholConcentration", "alcoholThreshold", "alcoholStartTime", "alcoholEndTime");

    @Inject
    public AlcoholEventHandler() {
    }

    @Override
    public void onPosition(Position position, Callback callback) {
        String test = position.getString(KEY_ALCOHOL_TEST);
        if (TEST_STARTED.equals(test)) {
            callback.eventDetected(new Event(Event.TYPE_ALCOHOL_TEST_STARTED, position));
        } else if (TEST_RESULT.equals(test)) {
            Event event = new Event(Event.TYPE_ALCOHOL_TEST_RESULT, position);
            for (String key : RESULT_KEYS) {
                if (position.hasAttribute(key)) {
                    event.getAttributes().put(key, position.getAttributes().get(key));
                }
            }
            callback.eventDetected(event);
        }
    }

}
