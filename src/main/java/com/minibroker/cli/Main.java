package com.minibroker.cli;

import com.minibroker.broker.BrokerConfig;
import com.minibroker.broker.BrokerServer;
import com.minibroker.client.GroupConsumer;
import com.minibroker.client.MiniClient;
import com.minibroker.storage.PartitionLog.Entry;
import com.minibroker.storage.Record;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public final class Main {
    private static final String USAGE = """
            Uso: java -jar mini-broker.jar <comando>

              server                              sobe o broker (configure com variáveis MB_*)
              create-topic <topico> <particoes>
              topics                              lista os tópicos
              produce <topico> [--key <chave>]    cada linha digitada vira uma mensagem
              consume <topico> <grupo>            consome até Ctrl+C
              bench <mensagens> <bytes> <lote>    mede a vazão de escrita

            Os comandos de cliente usam MB_HOST (localhost) e MB_PORT (9092).
            """;

    private Main() {}

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.out.print(USAGE);
            return;
        }
        try {
            switch (args[0]) {
                case "server" -> server();
                case "create-topic" -> {
                    require(args, 3);
                    try (var c = connect()) {
                        c.createTopic(args[1], Integer.parseInt(args[2]));
                        System.out.println("Tópico '" + args[1] + "' pronto");
                    }
                }
                case "topics" -> {
                    try (var c = connect()) {
                        c.listTopics().forEach((t, p) -> System.out.println(t + "\t" + p + " partições"));
                    }
                }
                case "produce" -> produce(args);
                case "consume" -> consume(args);
                case "bench" -> bench(args);
                default -> {
                    System.err.print(USAGE);
                    System.exit(2);
                }
            }
        } catch (IOException | IllegalArgumentException e) {
            System.err.println("Erro: " + e.getMessage());
            System.exit(1);
        }
    }

    private static void server() throws Exception {
        BrokerConfig config = BrokerConfig.fromEnv(System.getenv());
        BrokerServer server = new BrokerServer(config);
        server.start();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                server.close();
            } catch (IOException e) {
                System.err.println("Erro ao encerrar: " + e.getMessage());
            }
        }));
        System.out.println("Mini-broker em " + config.host() + ":" + server.port()
                + " | métricas em :" + server.metricsPort() + " | dados em " + config.dataDir());
        Thread.currentThread().join();
    }

    private static void produce(String[] args) throws IOException {
        require(args, 2);
        String key = args.length > 3 && args[2].equals("--key") ? args[3] : null;
        try (var c = connect();
             var lines = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            String line;
            while ((line = lines.readLine()) != null) {
                var result = c.send(args[1], key, line);
                System.out.println("offset " + result.firstOffset());
            }
        }
    }

    private static void consume(String[] args) throws IOException {
        require(args, 3);
        MiniClient client = connect();
        GroupConsumer consumer = new GroupConsumer(client, args[2], args[1]);
        System.out.println("Partições atribuídas: " + consumer.assignedPartitions());
        // Sai do grupo no Ctrl+C, para as partições não esperarem o timeout de sessão.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                consumer.close();
            } catch (IOException ignored) {
                // o broker expira o membro
            }
        }));
        while (true) {
            consumer.poll(1_000, Main::print);
        }
    }

    private static void print(int partition, Record r) {
        String key = r.key() == null ? "-" : new String(r.key(), StandardCharsets.UTF_8);
        String value = r.value() == null ? "<tombstone>" : new String(r.value(), StandardCharsets.UTF_8);
        System.out.println("p" + partition + " @" + r.offset() + " " + key + " => " + value);
    }

    private static void bench(String[] args) throws IOException {
        require(args, 4);
        int messages = Integer.parseInt(args[1]);
        int size = Integer.parseInt(args[2]);
        int batchSize = Integer.parseInt(args[3]);
        if (messages <= 0 || size < 0 || batchSize <= 0) {
            throw new IllegalArgumentException("Use valores positivos");
        }
        byte[] value = new byte[size];
        try (var c = connect()) {
            for (int acks : new int[]{0, 1}) {
                String topic = "bench-acks" + acks;
                c.createTopic(topic, 1);
                long t0 = System.nanoTime();
                for (int sent = 0; sent < messages; ) {
                    int n = Math.min(batchSize, messages - sent);
                    List<Entry> batch = new ArrayList<>(n);
                    for (int i = 0; i < n; i++) batch.add(new Entry(null, value));
                    c.produce(topic, 0, acks, batch);
                    sent += n;
                }
                double seconds = (System.nanoTime() - t0) / 1e9;
                System.out.printf("acks=%d: %.0f msg/s, %.1f MB/s%n", acks,
                        messages / seconds, messages * (double) size / seconds / 1e6);
            }
        }
    }

    private static MiniClient connect() throws IOException {
        String host = System.getenv().getOrDefault("MB_HOST", "localhost");
        int port = Integer.parseInt(System.getenv().getOrDefault("MB_PORT", "9092"));
        return new MiniClient(host, port);
    }

    private static void require(String[] args, int n) {
        if (args.length < n) throw new IllegalArgumentException("Argumentos faltando.\n" + USAGE);
    }
}
