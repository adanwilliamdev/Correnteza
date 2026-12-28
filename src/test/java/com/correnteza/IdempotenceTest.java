package com.correnteza;

import com.correnteza.storage.LogConfig;
import com.correnteza.storage.OutOfOrderSequenceException;
import com.correnteza.storage.PartitionLog;
import com.correnteza.storage.PartitionLog.Entry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class IdempotenceTest {
    @TempDir Path dir;

    private static final LogConfig CONFIG = new LogConfig(4096, 3, 0, 0);

    private static List<Entry> batch(int n) {
        return IntStream.range(0, n).mapToObj(i -> new Entry(null, new byte[300])).toList();
    }

    @Test
    void resendingTheSameBatchWritesOnce() throws IOException {
        try (var log = new PartitionLog(dir, CONFIG)) {
            var first = log.append(batch(20), true, 7, 0);
            var again = log.append(batch(20), true, 7, 0);
            assertEquals(20, again.duplicates());
            assertEquals(first.firstOffset(), again.firstOffset());
            assertEquals(first.lastOffset(), again.lastOffset());
            assertEquals(20, log.endOffset());
        }
    }

    @Test
    void duplicatesAreRecognizedAfterRestart() throws IOException {
        try (var log = new PartitionLog(dir, CONFIG)) {
            log.append(batch(20), true, 7, 0);
            log.append(batch(5), true, 7, 20);
        }
        try (var log = new PartitionLog(dir, CONFIG)) {
            var again = log.append(batch(5), true, 7, 20);
            assertEquals(20, again.firstOffset());
            assertEquals(5, again.duplicates());
            assertEquals(25, log.endOffset());
        }
    }

    @Test
    void retryOfAPartiallyWrittenBatchCompletesIt() throws IOException {
        try (var log = new PartitionLog(dir, CONFIG)) {
            log.append(batch(3), true, 7, 0); // como se uma queda tivesse cortado o lote de 5
            var retry = log.append(batch(5), true, 7, 0);
            assertEquals(3, retry.duplicates());
            assertEquals(5, log.endOffset());
        }
    }

    @Test
    void gapInSequenceIsRefused() throws IOException {
        try (var log = new PartitionLog(dir, CONFIG)) {
            log.append(batch(2), false, 7, 0);
            assertThrows(OutOfOrderSequenceException.class, () -> log.append(batch(1), false, 7, 5));
            assertEquals(2, log.endOffset());
        }
    }
}
