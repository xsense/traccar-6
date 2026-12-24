package org.traccar.handler.events;

import org.junit.jupiter.api.Test;
import org.traccar.BaseTest;
import org.traccar.model.Event;
import org.traccar.model.Position;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AlcoholEventHandlerTest extends BaseTest {

    private List<Event> analyze(Position position) {
        List<Event> events = new ArrayList<>();
        new AlcoholEventHandler().analyzePosition(position, events::add);
        return events;
    }

    @Test
    public void testStarted() {
        Position position = new Position();
        position.set("alcoholTest", "started");
        List<Event> events = analyze(position);
        assertEquals(1, events.size());
        assertEquals("alcoholTestStarted", events.get(0).getType());
    }

    @Test
    public void testResultForEveryState() {
        for (int state = 0; state <= 3; state++) {
            Position position = new Position();
            position.set("alcoholTest", "result");
            position.set("alcoholState", state);
            position.set("alcoholConcentration", 350);
            position.set("alcoholThreshold", 20);
            position.set("alcoholStartTime", 1796798959000L);
            position.set("alcoholEndTime", 1796798975000L);
            List<Event> events = analyze(position);
            assertEquals(1, events.size());
            assertEquals("alcoholTestResult", events.get(0).getType());
            assertEquals(state, events.get(0).getAttributes().get("alcoholState"));
            assertEquals(350, events.get(0).getAttributes().get("alcoholConcentration"));
            assertEquals(20, events.get(0).getAttributes().get("alcoholThreshold"));
            assertEquals(1796798959000L, events.get(0).getAttributes().get("alcoholStartTime"));
            assertEquals(1796798975000L, events.get(0).getAttributes().get("alcoholEndTime"));
        }
    }

    @Test
    public void testOtherPositions() {
        Position position = new Position();
        position.set("alcoholState", 1);
        assertTrue(analyze(position).isEmpty());
    }

}
