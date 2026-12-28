package com.correnteza;

import com.correnteza.broker.BrokerConfig;
import com.correnteza.broker.BrokerServer;
import com.correnteza.client.Client;
import com.correnteza.client.GroupConsumer;
import com.correnteza.client.Producer;
import com.correnteza.storage.LogConfig;
import com.correnteza.storage.PartitionLog;
import com.correnteza.storage.PartitionLog.Entry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class ResilienceTest {
    @TempDir Path dir;

    private BrokerServer start(int port, long sessionMillis, int requestMillis) throws IOException {
        var broker = new BrokerServer(new BrokerConfig("127.0.0.1", port, -1, dir, 32, 8 << 20,
                16 << 20, sessionMillis, 60_000, LogConfig.defaults(), "", requestMillis));
        broker.start();
        return broker;
    }

    private static List<Entry> one(String value) {
        return List.of(new Entry(null, value.getBytes()));
    }

    @Test
    void slowHandlerKeepsItsSession() throws Exception {
        try (var broker = start(0, 500, 30_000);
             var client = new Client("127.0.0.1", broker.port())) {
            client.createTopic("t", 1);
            client.produce("t", 0, 1, one("x"));
            try (var consumer = new GroupConsumer(client, "g", "t",
                    Duration.ofMillis(100), Duration.ofSeconds(10))) {
                consumer.poll(100, (p, r) -> {
                    try {
                        Thread.sleep(1_200);
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                });
                assertEquals(1, client.fetchOffset("g", "t", 0));
            }
        }
    }

    @Test
    void clientsRecoverAfterBrokerRestart() throws Exception {
        var broker = start(0, 10_000, 30_000);
        int port = broker.port();
        try (var client = new Client("127.0.0.1", port);
             var producer = new Producer("127.0.0.1", port)) {
            client.createTopic("a", 1);
            client.createTopic("b", 1);
            producer.send("a", null, "1");
            broker.close();
            broker = start(port, 10_000, 30_000);
            assertEquals(0, producer.send("b", null, "2").firstOffset());
            assertThrows(IOException.class, client::listTopics);
            assertEquals(2, client.listTopics().size());
        } finally {
            broker.close();
        }
    }

    @Test
    void corruptTailIsKeptAsBackup() throws Exception {
        var log = new PartitionLog(dir, LogConfig.defaults());
        for (int i = 0; i < 10; i++) log.append(one("abc"), false);
        log.close();
        Path file = dir.resolve("00000000000000000000.log");
        long before = Files.size(file);
        corrupt(file, 45);
        try (var reopened = new PartitionLog(dir, LogConfig.defaults());
             var files = Files.list(dir)) {
            assertEquals(1, reopened.endOffset());
            Path backup = files.filter(p -> p.toString().contains(".corrupt-")).findFirst().orElseThrow();
            assertEquals(before, Files.size(file) + Files.size(backup));
        }
    }

    @Test
    void corruptClosedSegmentIsNotTouched() throws Exception {
        var config = new LogConfig(100, 1, 0, 0);
        var log = new PartitionLog(dir, config);
        for (int i = 0; i < 10; i++) log.append(one("abc"), false);
        log.close();
        Path file = dir.resolve("00000000000000000000.log");
        long before = Files.size(file);
        corrupt(file, 45);
        assertThrows(IOException.class, () -> new PartitionLog(dir, config));
        assertEquals(before, Files.size(file));
    }

    @Test
    void offsetsBeyondTheLogAreClamped() throws Exception {
        var broker = start(0, 10_000, 30_000);
        try (var client = new Client("127.0.0.1", broker.port())) {
            client.createTopic("t", 1);
            client.produce("t", 0, 0, one("a"));
            client.commit("g", "t", 0, 1);
        }
        broker.close();
        try (var ch = FileChannel.open(dir.resolve("topics/t/p0/00000000000000000000.log"),
                StandardOpenOption.WRITE)) {
            ch.truncate(0);
        }
        try (var restarted = start(0, 10_000, 30_000);
             var client = new Client("127.0.0.1", restarted.port())) {
            assertEquals(0, client.fetchOffset("g", "t", 0));
        }
    }

    @Test
    void stalledFramesReleaseTheBudget() throws Exception {
        try (var broker = start(0, 10_000, 500);
             var a = new Socket("127.0.0.1", broker.port());
             var b = new Socket("127.0.0.1", broker.port())) {
            new DataOutputStream(a.getOutputStream()).writeInt(8 << 20);
            new DataOutputStream(b.getOutputStream()).writeInt(8 << 20);
            Thread.sleep(1_000);
            try (var client = new Client("127.0.0.1", broker.port())) {
                assertTrue(client.listTopics().isEmpty());
            }
        }
    }

    private static void corrupt(Path file, long position) throws IOException {
        try (var ch = FileChannel.open(file, StandardOpenOption.WRITE)) {
            ch.write(ByteBuffer.wrap(new byte[]{9}), position);
        }
    }
}
