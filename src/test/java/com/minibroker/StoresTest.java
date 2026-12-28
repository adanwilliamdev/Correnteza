package com.minibroker;

import com.minibroker.storage.LogConfig;
import com.minibroker.storage.OffsetStore;
import com.minibroker.storage.TopicStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class StoresTest {
    @TempDir Path dir;

    @Test
    void commitAfterRestartKeepsOtherOffsets() throws IOException {
        var store = new OffsetStore(dir);
        store.commit("g", "a", 0, 5);
        store.commit("g", "b", 0, 9);
        store = new OffsetStore(dir);
        store.commit("g", "a", 0, 6);
        assertEquals(6, store.fetch("g", "a", 0));
        assertEquals(9, new OffsetStore(dir).fetch("g", "b", 0));
    }

    @Test
    void rejectsNamesThatEscapeTheDataDir() throws IOException {
        var offsets = new OffsetStore(dir.resolve("o"));
        try (var topics = new TopicStore(dir.resolve("t"), LogConfig.defaults())) {
            for (String bad : new String[]{"", ".", "..", "../x", "a/b", "a\\b", "a:b", "x".repeat(101)}) {
                assertThrows(IllegalArgumentException.class, () -> topics.create(bad, 1), bad);
                assertThrows(IllegalArgumentException.class, () -> offsets.commit(bad, "t", 0, 1), bad);
            }
        }
    }

    @Test
    void topicsAreReloaded() throws IOException {
        try (var topics = new TopicStore(dir, LogConfig.defaults())) {
            topics.create("pedidos", 3);
            topics.create("pedidos", 3); // idempotente
            assertThrows(IllegalArgumentException.class, () -> topics.create("pedidos", 4));
        }
        try (var topics = new TopicStore(dir, LogConfig.defaults())) {
            assertEquals(3, topics.partitionCount("pedidos"));
            assertNull(topics.log("pedidos", 3));
        }
    }
}
