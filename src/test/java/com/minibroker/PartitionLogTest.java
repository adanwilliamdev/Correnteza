package com.minibroker;

import com.minibroker.storage.LogConfig;
import com.minibroker.storage.PartitionLog;
import com.minibroker.storage.PartitionLog.Entry;
import com.minibroker.storage.Record;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

class PartitionLogTest {
    @TempDir Path dir;

    private static final LogConfig BIG = new LogConfig(1 << 26, 100, 0, 0);
    private static final LogConfig SMALL = new LogConfig(4096, 3, 0, 0);

    private static void fill(PartitionLog log, int count, int size) throws IOException {
        for (int i = 0; i < count; i++) log.append(List.of(new Entry(null, new byte[size])), false);
    }

    @Test
    void readsFromMiddleWithSmallMaxBytes() throws IOException {
        try (var log = new PartitionLog(dir, BIG)) {
            fill(log, 200, 1000);
            List<Record> records = log.read(50, 8192);
            assertEquals(50, records.getFirst().offset());
            assertEquals(7, records.size());
        }
    }

    @Test
    void indexSurvivesRestart() throws IOException {
        try (var log = new PartitionLog(dir, BIG)) {
            fill(log, 200, 1000);
        }
        try (var log = new PartitionLog(dir, BIG)) {
            assertEquals(200, log.endOffset());
            assertEquals(150, log.read(150, 8192).getFirst().offset());
            fill(log, 5, 1000);
            assertEquals(10, log.read(10, 8192).getFirst().offset());
        }
    }

    @Test
    void recordLargerThanMaxBytesIsStillDelivered() throws IOException {
        try (var log = new PartitionLog(dir, BIG)) {
            fill(log, 3, 10_000);
            assertEquals(1, log.read(1, 100).size());
        }
    }

    @Test
    void readsAcrossSegments() throws IOException {
        try (var log = new PartitionLog(dir, SMALL)) {
            fill(log, 100, 500);
            assertTrue(log.segmentCount() > 5);
        }
        try (var log = new PartitionLog(dir, SMALL)) {
            List<Record> all = log.read(0, Integer.MAX_VALUE);
            assertEquals(100, all.size());
            for (int i = 0; i < 100; i++) assertEquals(i, all.get(i).offset());
        }
    }

    @Test
    void tornWriteIsTruncatedOnRecovery() throws IOException {
        try (var log = new PartitionLog(dir, BIG)) {
            fill(log, 10, 100);
        }
        Path file = dir.resolve("00000000000000000000.log");
        long good = Files.size(file);
        Files.write(file, new byte[]{1, 2, 3, 4, 5, 6, 7}, StandardOpenOption.APPEND);
        try (var log = new PartitionLog(dir, BIG)) {
            assertEquals(good, Files.size(file));
            assertEquals(10, log.endOffset());
            fill(log, 1, 100);
            assertEquals(11, log.read(0, Integer.MAX_VALUE).size());
        }
    }

    @Test
    void retentionRemovesOldSegmentsAndReadStartsAtOldest() throws IOException {
        try (var log = new PartitionLog(dir, new LogConfig(4096, 3, 0, 10_000))) {
            fill(log, 100, 500);
            log.enforceRetention();
            assertTrue(log.startOffset() > 0);
            assertEquals(100, log.endOffset());
            assertEquals(log.startOffset(), log.read(0, 1000).getFirst().offset());
        }
    }

    @Test
    void retentionByAgeKeepsActiveSegment() throws Exception {
        try (var log = new PartitionLog(dir, new LogConfig(4096, 3, 1, 0))) {
            fill(log, 100, 500);
            Thread.sleep(20);
            log.enforceRetention();
            assertEquals(1, log.segmentCount());
            assertEquals(100, log.endOffset());
        }
    }

    @Test
    void concurrentProducersGetUniqueContiguousOffsets() throws Exception {
        try (var log = new PartitionLog(dir, SMALL);
             var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> tasks = new ArrayList<>();
            for (int t = 0; t < 8; t++) {
                tasks.add(pool.submit(() -> {
                    fill(log, 100, 100);
                    return null;
                }));
                tasks.add(pool.submit(() -> {
                    for (int i = 0; i < 50; i++) {
                        log.read(0, 2000);
                        log.enforceRetention();
                    }
                    return null;
                }));
            }
            for (Future<?> f : tasks) f.get();
            List<Record> all = log.read(0, Integer.MAX_VALUE);
            assertEquals(800, all.size());
            for (int i = 0; i < 800; i++) assertEquals(i, all.get(i).offset());
        }
    }
}
