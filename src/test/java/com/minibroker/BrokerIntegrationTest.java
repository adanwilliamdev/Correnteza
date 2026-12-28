package com.minibroker;

import com.minibroker.broker.BrokerConfig;
import com.minibroker.broker.BrokerServer;
import com.minibroker.client.GroupConsumer;
import com.minibroker.client.MiniClient;
import com.minibroker.protocol.BrokerException;
import com.minibroker.protocol.ErrorCode;
import com.minibroker.storage.LogConfig;
import com.minibroker.storage.PartitionLog.Entry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class BrokerIntegrationTest {
    @TempDir Path dir;
    private BrokerServer broker;
    private MiniClient client;

    private BrokerConfig config() {
        return new BrokerConfig("127.0.0.1", 0, 0, dir, 16, 1 << 20, 4 << 20,
                10_000, 10_000, LogConfig.defaults());
    }

    @BeforeEach
    void start() throws IOException {
        broker = new BrokerServer(config());
        broker.start();
        client = new MiniClient("127.0.0.1", broker.port());
    }

    @AfterEach
    void stop() throws IOException {
        client.close();
        broker.close();
    }

    private static List<Entry> messages(int n) {
        List<Entry> out = new ArrayList<>();
        for (int i = 0; i < n; i++) out.add(new Entry(("k" + i).getBytes(), ("v" + i).getBytes()));
        return out;
    }

    private static ErrorCode codeOf(org.junit.jupiter.api.function.Executable call) {
        return assertThrows(BrokerException.class, call).code();
    }

    @Test
    void produceFetchCommit() throws IOException {
        client.createTopic("demo", 1);
        var result = client.produce("demo", 0, 1, messages(10));
        assertEquals(0, result.firstOffset());
        assertEquals(9, result.lastOffset());
        var fetched = client.fetch("demo", 0, 3, 1 << 20, 0);
        assertEquals(10, fetched.endOffset());
        assertEquals("v3", new String(fetched.records().getFirst().value()));
        client.commit("g", "demo", 0, 4);
        assertEquals(4, client.fetchOffset("g", "demo", 0));
    }

    @Test
    void dataAndOffsetsSurviveRestart() throws IOException {
        client.createTopic("demo", 2);
        client.produce("demo", 1, 1, messages(5));
        client.commit("g", "demo", 1, 2);
        stop();
        start();
        assertEquals(2, client.listTopics().get("demo"));
        assertEquals(5, client.fetch("demo", 1, 0, 1 << 20, 0).records().size());
        assertEquals(2, client.fetchOffset("g", "demo", 1));
    }

    @Test
    void errorsKeepTheConnectionUsable() throws IOException {
        assertEquals(ErrorCode.UNKNOWN_TOPIC, codeOf(() -> client.produce("nada", 0, 1, messages(1))));
        assertEquals(ErrorCode.INVALID_REQUEST, codeOf(() -> client.createTopic("../fora", 1)));
        client.createTopic("demo", 1);
        assertEquals(ErrorCode.UNKNOWN_TOPIC, codeOf(() -> client.fetch("demo", 7, 0, 10, 0)));
        assertEquals(ErrorCode.INVALID_REQUEST, codeOf(() -> client.commit("g", "demo", 0, 99)));
        assertEquals(1, client.listTopics().size());
    }

    @Test
    void malformedFramesDoNotBreakTheBroker() throws IOException {
        // Tamanho absurdo: erro e conexão encerrada, sem alocar memória.
        try (var s = new Socket("127.0.0.1", broker.port())) {
            new DataOutputStream(s.getOutputStream()).writeInt(Integer.MAX_VALUE);
            var in = new DataInputStream(s.getInputStream());
            in.skipNBytes(in.readInt());
            assertEquals(-1, in.read());
        }
        // PRODUCE com tamanho de string mentiroso.
        try (var s = new Socket("127.0.0.1", broker.port())) {
            var out = new DataOutputStream(s.getOutputStream());
            out.writeInt(5);
            out.writeByte(1);
            out.writeInt(2_000_000_000);
            var in = new DataInputStream(s.getInputStream());
            in.readInt();
            assertEquals(0x7F, in.readByte());
        }
        client.createTopic("ainda-vivo", 1);
    }

    @Test
    void longPollReturnsAsSoonAsDataArrives() throws Exception {
        client.createTopic("demo", 1);
        try (var other = new MiniClient("127.0.0.1", broker.port())) {
            var pending = CompletableFuture.supplyAsync(() -> {
                try {
                    return other.fetch("demo", 0, 0, 1000, 20_000);
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            });
            Thread.sleep(200);
            assertFalse(pending.isDone());
            client.produce("demo", 0, 0, messages(1));
            assertEquals(1, pending.get(5, TimeUnit.SECONDS).records().size());
        }
    }

    @Test
    void groupConsumersSplitTheWorkAndRecoverWhenOneLeaves() throws IOException {
        client.createTopic("pedidos", 4);
        try (var c2 = new MiniClient("127.0.0.1", broker.port());
             var first = new GroupConsumer(client, "g", "pedidos")) {
            var second = new GroupConsumer(c2, "g", "pedidos");
            for (int p = 0; p < 4; p++) client.produce("pedidos", p, 1, messages(5));

            var seen = new HashSet<String>();
            first.poll(0, (p, r) -> assertTrue(seen.add(p + "@" + r.offset())));
            second.poll(0, (p, r) -> assertTrue(seen.add(p + "@" + r.offset())));
            assertEquals(20, seen.size());

            second.close();
            for (int p = 0; p < 4; p++) client.produce("pedidos", p, 1, messages(1));
            assertEquals(4, first.poll(0, (p, r) -> assertTrue(seen.add(p + "@" + r.offset()))));
            assertEquals(List.of(0, 1, 2, 3), first.assignedPartitions());
        }
    }

    @Test
    void exposesMetrics() throws Exception {
        client.createTopic("demo", 1);
        client.produce("demo", 0, 1, messages(3));
        client.commit("g", "demo", 0, 1);
        try (var http = HttpClient.newHttpClient()) {
            var uri = URI.create("http://127.0.0.1:" + broker.metricsPort() + "/metrics");
            String body = http.send(HttpRequest.newBuilder(uri).build(),
                    HttpResponse.BodyHandlers.ofString()).body();
            assertTrue(body.contains("minibroker_records_produced_total 3"), body);
            assertTrue(body.contains("minibroker_consumer_lag{group=\"g\",topic=\"demo\",partition=\"0\"} 2"), body);
        }
    }

    @Test
    void secondBrokerOnSameDataDirIsRefused() {
        assertThrows(IOException.class, () -> new BrokerServer(config()));
    }
}
