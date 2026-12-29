package io.kervan.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class SimulationTest {

    @Test
    void runsEventsInTimeThenInsertionOrder() {
        var sim = new Simulation(1);
        var order = new ArrayList<String>();
        sim.schedule(20, () -> order.add("c"));
        sim.schedule(10, () -> order.add("a"));
        sim.schedule(10, () -> order.add("b"));
        sim.runFor(100);
        assertEquals(List.of("a", "b", "c"), order);
        assertEquals(100, sim.now());
    }

    @Test
    void cancelledEventDoesNotRun() {
        var sim = new Simulation(1);
        var ran = new boolean[1];
        sim.schedule(5, () -> ran[0] = true).cancel();
        sim.runFor(10);
        assertFalse(ran[0]);
    }

    @Test
    void eventsCanScheduleEvents() {
        var sim = new Simulation(1);
        var times = new ArrayList<Long>();
        Runnable[] tick = new Runnable[1];
        tick[0] = () -> {
            times.add(sim.now());
            sim.schedule(30, tick[0]);
        };
        sim.schedule(0, tick[0]);
        sim.runFor(100);
        assertEquals(List.of(0L, 30L, 60L, 90L), times);
    }

    @Test
    void runUntilStopsAtConditionOrDeadline() {
        var sim = new Simulation(1);
        var count = new int[1];
        for (int i = 1; i <= 10; i++) {
            sim.schedule(i * 10L, () -> count[0]++);
        }
        assertTrue(sim.runUntil(() -> count[0] == 3, 1_000));
        assertEquals(30, sim.now());
        assertFalse(sim.runUntil(() -> count[0] == 100, 50));
        assertEquals(80, sim.now());
    }

    @Test
    void afterEachHookSeesEveryEvent() {
        var sim = new Simulation(1);
        var seen = new ArrayList<Long>();
        sim.afterEach(() -> seen.add(sim.now()));
        sim.schedule(1, () -> { });
        sim.schedule(2, () -> { });
        sim.runFor(5);
        assertEquals(List.of(1L, 2L), seen);
    }
}
