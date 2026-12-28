package com.correnteza;

import com.correnteza.broker.BrokerConfig;
import com.correnteza.broker.BrokerServer;
import com.correnteza.client.Client;
import com.correnteza.client.Producer;
import com.correnteza.protocol.BrokerException;
import com.correnteza.protocol.ErrorCode;
import com.correnteza.protocol.Tls;
import com.correnteza.storage.LogConfig;
import com.correnteza.storage.PartitionLog;
import com.correnteza.storage.PartitionLog.Entry;
import com.correnteza.storage.Record;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class FeaturesTest {
    @TempDir Path dir;

    private static Entry entry(String key, String value) {
        return new Entry(key.getBytes(), value == null ? null : value.getBytes());
    }

    private static List<String> contents(List<Record> records) {
        return records.stream().map(r -> r.offset() + ":" + new String(r.key()) + "="
                + (r.value() == null ? null : new String(r.value()))).toList();
    }

    @Test
    void compactionKeepsTheLatestValuePerKeyAndSurvivesRestart() throws IOException {
        var config = new LogConfig(1, 2, 0, 0); // um registro por segmento
        try (var log = new PartitionLog(dir, config)) {
            for (Entry e : List.of(entry("a", "1"), entry("b", "1"), entry("a", "2"),
                    entry("b", null), entry("c", "1"))) {
                log.append(List.of(e), false);
            }
            log.compact();
            assertEquals(List.of("2:a=2", "3:b=null", "4:c=1"), contents(log.read(0, 1 << 20)));
            assertEquals(5, log.endOffset());
        }
        try (var log = new PartitionLog(dir, config)) {
            assertEquals(List.of("2:a=2", "3:b=null", "4:c=1"), contents(log.read(0, 1 << 20)));
            assertEquals(5, log.append(List.of(entry("d", "1")), true).firstOffset());
        }
    }

    @Test
    void compactionKeepsProducerSequenceAcrossRestart() throws IOException {
        var config = new LogConfig(1, 1, 0, 0);
        try (var log = new PartitionLog(dir, config)) {
            log.append(List.of(entry("a", "1")), true, 7, 0);
            log.append(List.of(entry("a", "2")), true);
            log.append(List.of(entry("z", "1")), true);
            log.compact();
        }
        try (var log = new PartitionLog(dir, config)) {
            assertEquals(3, log.append(List.of(entry("a", "3")), true, 7, 1).firstOffset());
        }
    }

    private BrokerConfig config(String name) {
        return new BrokerConfig("127.0.0.1", 0, -1, dir.resolve(name), 32, 1 << 20, 4 << 20,
                10_000, 10_000, LogConfig.defaults(), "segredo");
    }

    private static void await(Check check) throws Exception {
        for (int i = 0; i < 200; i++) {
            try {
                if (check.ok()) return;
            } catch (BrokerException e) {
                // o tópico ainda não chegou ao seguidor
            }
            Thread.sleep(50);
        }
        fail("O seguidor não alcançou o líder");
    }

    private interface Check { boolean ok() throws IOException; }

    @Test
    void followerCopiesDataAndCanBePromoted() throws Exception {
        var leader = new BrokerServer(config("lider"));
        leader.start();
        var replica = new BrokerConfig.Replica("127.0.0.1", leader.port(), null);
        try (var follower = new BrokerServer(config("copia").withReplica(replica));
             var client = new Client("127.0.0.1", leader.port(), "segredo")) {
            follower.start();
            client.createTopic("t", 2);
            client.produce("t", 1, 1, List.of(entry("a", "1"), entry("b", "2")));
            client.commit("g", "t", 1, 2);
            try (var copy = new Client("127.0.0.1", follower.port(), "segredo")) {
                await(() -> copy.fetchOffset("g", "t", 1) == 2);
                assertEquals(List.of("0:a=1", "1:b=2"),
                        contents(copy.fetch("t", 1, 0, 1 << 20, 0).records()));
                var refused = assertThrows(BrokerException.class,
                        () -> copy.produce("t", 0, 1, List.of(entry("x", "y"))));
                assertEquals(ErrorCode.NOT_LEADER, refused.code());
            }
        } finally {
            leader.close();
        }
        try (var promoted = new BrokerServer(config("copia"))) {
            promoted.start();
            try (var client = new Client("127.0.0.1", promoted.port(), "segredo")) {
                assertEquals(2, client.produce("t", 1, 1, List.of(entry("c", "3"))).firstOffset());
            }
        }
    }

    private Path keytool(String... args) throws Exception {
        var command = new java.util.ArrayList<String>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
        command.addAll(List.of(args));
        var process = new ProcessBuilder(command).directory(dir.toFile()).inheritIO().start();
        assertEquals(0, process.waitFor());
        return dir;
    }

    @Test
    void tlsEncryptsAndRejectsPlainOrUntrustedClients() throws Exception {
        keytool("-genkeypair", "-alias", "b", "-keyalg", "EC", "-storetype", "PKCS12", "-keystore", "k.p12",
                "-storepass", "123456", "-dname", "CN=localhost", "-ext", "SAN=ip:127.0.0.1");
        keytool("-exportcert", "-alias", "b", "-keystore", "k.p12", "-storepass", "123456", "-file", "b.crt");
        keytool("-importcert", "-noprompt", "-alias", "b", "-file", "b.crt", "-storetype", "PKCS12",
                "-keystore", "t.p12", "-storepass", "123456");
        var trust = Tls.client(dir.resolve("t.p12"), "123456");
        var config = config("tls").withTls(Tls.server(dir.resolve("k.p12"), "123456"));
        try (var broker = new BrokerServer(config)) {
            broker.start();
            try (var admin = new Client("127.0.0.1", broker.port(), "segredo", trust);
                 var producer = new Producer("127.0.0.1", broker.port(), "segredo", trust)) {
                admin.createTopic("t", 1);
                assertEquals(0, producer.send("t", "k", "v").firstOffset());
            }
            assertThrows(IOException.class, () -> new Client("127.0.0.1", broker.port(), "segredo"));
            var system = javax.net.ssl.SSLContext.getDefault();
            assertThrows(IOException.class,
                    () -> new Client("127.0.0.1", broker.port(), "segredo", system));
        }
    }
}
