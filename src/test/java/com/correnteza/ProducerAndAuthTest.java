package com.correnteza;

import com.correnteza.broker.BrokerConfig;
import com.correnteza.broker.BrokerServer;
import com.correnteza.client.Client;
import com.correnteza.client.Producer;
import com.correnteza.protocol.BrokerException;
import com.correnteza.protocol.ErrorCode;
import com.correnteza.storage.LogConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class ProducerAndAuthTest {
    @TempDir Path dir;
    private BrokerServer broker;

    @BeforeEach
    void start() throws IOException {
        broker = new BrokerServer(new BrokerConfig("127.0.0.1", 0, 0, dir, 16, 1 << 20, 4 << 20,
                10_000, 10_000, LogConfig.defaults(), "segredo"));
        broker.start();
    }

    @AfterEach
    void stop() throws IOException {
        broker.close();
    }

    @Test
    void clientsNeedTheRightToken() throws IOException {
        assertEquals(ErrorCode.UNAUTHORIZED, assertThrows(BrokerException.class,
                () -> new Client("127.0.0.1", broker.port(), "errado")).code());
        try (var anonymous = new Client("127.0.0.1", broker.port())) {
            assertEquals(ErrorCode.UNAUTHORIZED,
                    assertThrows(BrokerException.class, anonymous::listTopics).code());
        }
        try (var client = new Client("127.0.0.1", broker.port(), "segredo")) {
            client.createTopic("demo", 1);
            assertEquals(1, client.listTopics().size());
        }
    }

    @Test
    void dashboardNeedsTheTokenButHealthDoesNot() throws Exception {
        String base = "http://127.0.0.1:" + broker.metricsPort();
        String basic = "Basic " + Base64.getEncoder().encodeToString("u:segredo".getBytes());
        try (var http = HttpClient.newHttpClient()) {
            for (String path : new String[]{"/", "/api/status", "/metrics"}) {
                var request = HttpRequest.newBuilder(URI.create(base + path));
                assertEquals(401, http.send(request.build(),
                        HttpResponse.BodyHandlers.ofString()).statusCode(), path);
                assertEquals(200, http.send(request.header("Authorization", basic).build(),
                        HttpResponse.BodyHandlers.ofString()).statusCode(), path);
            }
            assertEquals(200, http.send(HttpRequest.newBuilder(URI.create(base + "/health")).build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode());
        }
    }

    @Test
    void lostResponseDoesNotDuplicateTheMessage() throws Exception {
        try (var admin = new Client("127.0.0.1", broker.port(), "segredo");
             var proxy = new FlakyProxy(broker.port())) {
            admin.createTopic("demo", 1);
            try (var producer = new Producer("127.0.0.1", proxy.port(), "segredo")) {
                producer.send("demo", null, "um");
                proxy.dropNextProduceResponse = true;
                assertEquals(1, producer.send("demo", null, "dois").firstOffset());
                producer.send("demo", null, "tres");
            }
            var records = admin.fetch("demo", 0, 0, 1 << 20, 0).records();
            assertEquals(3, records.size());
            assertEquals("dois", new String(records.get(1).value()));
            assertFalse(proxy.dropNextProduceResponse);
        }
    }

    /** Repassa frames e, quando pedido, derruba a conexão depois de o broker já ter gravado. */
    private static final class FlakyProxy implements AutoCloseable {
        private final ServerSocket server = new ServerSocket(0);
        volatile boolean dropNextProduceResponse;

        FlakyProxy(int brokerPort) throws IOException {
            Thread.ofVirtual().start(() -> {
                while (!server.isClosed()) {
                    try {
                        Socket client = server.accept();
                        Thread.ofVirtual().start(() -> relay(client, brokerPort));
                    } catch (IOException e) {
                        return;
                    }
                }
            });
        }

        int port() {
            return server.getLocalPort();
        }

        private void relay(Socket client, int brokerPort) {
            try (client; var upstream = new Socket("127.0.0.1", brokerPort)) {
                while (true) {
                    byte[] request = readFrame(client.getInputStream());
                    write(upstream.getOutputStream(), request);
                    byte[] response = readFrame(upstream.getInputStream());
                    if (dropNextProduceResponse && request[4] == 0x01) {
                        dropNextProduceResponse = false;
                        return;
                    }
                    write(client.getOutputStream(), response);
                }
            } catch (IOException e) {
                // conexão encerrada
            }
        }

        /** Frame completo, incluindo os 4 bytes de tamanho. */
        private static byte[] readFrame(InputStream in) throws IOException {
            var data = new DataInputStream(in);
            int length = data.readInt();
            byte[] frame = new byte[4 + length];
            java.nio.ByteBuffer.wrap(frame).putInt(length);
            data.readFully(frame, 4, length);
            return frame;
        }

        private static void write(OutputStream out, byte[] frame) throws IOException {
            out.write(frame);
            out.flush();
        }

        @Override
        public void close() throws IOException {
            server.close();
        }
    }
}
