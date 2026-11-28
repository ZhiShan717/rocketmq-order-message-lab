package com.example.ordermq;

import com.example.ordermq.model.OrderEvent;
import com.example.ordermq.service.SequenceTracker;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SequenceTrackerTest {
    @Test
    void recordsArrivalOrderWithoutSortingAndCompletesThreeTransitions() {
        SequenceTracker tracker = new SequenceTracker();
        assertTrue(tracker.record(new OrderEvent("A", 1, "CREATE"), 2, 40));
        assertFalse(tracker.snapshot("A").complete());
        assertTrue(tracker.record(new OrderEvent("A", 2, "PAY"), 2, 41));
        assertTrue(tracker.record(new OrderEvent("A", 3, "SHIP"), 2, 42));
        assertTrue(tracker.snapshot("A").complete());
        assertEquals(List.of(1, 2, 3), tracker.snapshot("A").received().stream()
                .map(SequenceTracker.Delivery::seq).toList());
        assertEquals(List.of("CREATE", "PAY", "SHIP"), tracker.snapshot("A").received().stream()
                .map(SequenceTracker.Delivery::event).toList());
    }

    @Test
    void interleavedOrdersMaintainIndependentProgress() {
        SequenceTracker tracker = new SequenceTracker();
        tracker.record(new OrderEvent("A", 1, "CREATE"), 0, 10);
        tracker.record(new OrderEvent("B", 1, "CREATE"), 1, 4);
        tracker.record(new OrderEvent("A", 2, "PAY"), 0, 11);
        tracker.record(new OrderEvent("B", 2, "PAY"), 1, 5);
        tracker.record(new OrderEvent("B", 3, "SHIP"), 1, 6);
        assertFalse(tracker.snapshot("A").complete());
        assertTrue(tracker.snapshot("B").complete());
        assertEquals(2, tracker.snapshot("A").received().size());
    }

    @Test
    void outOfOrderArrivalIsRejectedInsteadOfBeingSortedIntoSuccess() {
        SequenceTracker tracker = new SequenceTracker();
        assertThrows(IllegalStateException.class,
                () -> tracker.record(new OrderEvent("A", 2, "PAY"), 0, 20));
        assertTrue(tracker.snapshot("A").received().isEmpty());
        tracker.record(new OrderEvent("A", 1, "CREATE"), 0, 21);
        assertThrows(IllegalStateException.class,
                () -> tracker.record(new OrderEvent("A", 3, "SHIP"), 0, 22));
        assertEquals(1, tracker.snapshot("A").received().size());
    }

    @Test
    void replayDoesNotApplyTheSameBusinessTransitionTwice() {
        SequenceTracker tracker = new SequenceTracker();
        OrderEvent created = new OrderEvent("A", 1, "CREATE");
        assertTrue(tracker.record(created, 0, 30));
        assertFalse(tracker.record(created, 0, 30));
        assertFalse(tracker.record(created, 0, 31));
        assertEquals(1, tracker.snapshot("A").received().size());
        assertEquals(30, tracker.snapshot("A").received().get(0).queueOffset());
    }

    @Test
    void validatesEventNamesQueueIdentityAndIncreasingOffsets() {
        SequenceTracker tracker = new SequenceTracker();
        assertThrows(IllegalArgumentException.class,
                () -> tracker.record(new OrderEvent("A", 1, "SHIP"), 0, 1));
        tracker.record(new OrderEvent("A", 1, "CREATE"), 0, 2);
        assertThrows(IllegalStateException.class,
                () -> tracker.record(new OrderEvent("A", 2, "PAY"), 1, 3));
        assertThrows(IllegalStateException.class,
                () -> tracker.record(new OrderEvent("A", 2, "PAY"), 0, 2));
    }
}
