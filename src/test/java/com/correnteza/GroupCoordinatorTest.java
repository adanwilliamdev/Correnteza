package com.correnteza;

import com.correnteza.consumer.GroupCoordinator;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class GroupCoordinatorTest {
    private final AtomicLong now = new AtomicLong();
    private final GroupCoordinator groups = new GroupCoordinator(1000, now::get);

    @Test
    void splitsPartitionsBetweenMembers() {
        var a = groups.join("g", "t", "a", 5);
        assertEquals(List.of(0, 1, 2, 3, 4), a.partitions());
        var b = groups.join("g", "t", "b", 5);
        a = groups.heartbeat("g", "t", "a", 5);
        assertEquals(List.of(0, 2, 4), a.partitions());
        assertEquals(List.of(1, 3), b.partitions());
        assertEquals(a.generation(), b.generation());
    }

    @Test
    void silentMemberExpiresAndCannotCommit() {
        var a = groups.join("g", "t", "a", 2);
        var b = groups.join("g", "t", "b", 2);
        now.set(800);
        groups.heartbeat("g", "t", "b", 2);
        now.set(1500);
        var after = groups.heartbeat("g", "t", "b", 2);
        assertEquals(List.of(0, 1), after.partitions());
        assertTrue(after.generation() > b.generation());
        assertNull(groups.heartbeat("g", "t", "a", 2));
        assertFalse(groups.canCommit("g", "t", 0, "a", a.generation(), 2));
        assertTrue(groups.canCommit("g", "t", 0, "b", after.generation(), 2));
    }

    @Test
    void oldGenerationIsFenced() {
        var a = groups.join("g", "t", "a", 2);
        groups.join("g", "t", "b", 2);
        assertFalse(groups.canCommit("g", "t", 0, "a", a.generation(), 2));
    }

    @Test
    void manualCommitOnlyWithoutActiveMembers() {
        assertTrue(groups.canCommit("g", "t", 0, "", 0, 1));
        groups.join("g", "t", "a", 1);
        assertFalse(groups.canCommit("g", "t", 0, "", 0, 1));
        groups.leave("g", "t", "a");
        assertTrue(groups.canCommit("g", "t", 0, "", 0, 1));
    }
}
