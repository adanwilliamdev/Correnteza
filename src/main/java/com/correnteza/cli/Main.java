package com.correnteza.cli;

import com.correnteza.broker.BrokerConfig;
import com.correnteza.broker.BrokerServer;
import com.correnteza.client.GroupConsumer;
import com.correnteza.client.Client;
import com.correnteza.client.Producer;
import com.correnteza.storage.PartitionLog.Entry;
import com.correnteza.storage.Record;
import com.correnteza.protocol.Tls;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public final class Main {
    private static final String USAGE = """
            Uso: java -jar correnteza.jar <comando>

              server                              sobe o broker (configure com variáveis CORRENTEZA_*)
              create-topic <topico> <particoes>
              topics                              lista os tópicos
              produce <topico> [--key <chave>]    cada linha digitada vira uma mensagem
              consume <topico> <grupo>            consome até Ctrl+C
              bench <mensagens> <bytes> <lote> [produtores]   mede a vazão de escrita

            Os comandos de cliente usam CORRENTEZA_HOST (localhost), CORRENTEZA_PORT (9092)
            CORRENTEZA_TOKEN e, com TLS, CORRENTEZA_TLS_TRUSTSTORE[_PASSWORD]
            ou CORRENTEZA_TLS=true.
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
        if (config.token().isEmpty() && !config.host().equals("127.0.0.1")) {
            System.out.println("AVISO: escutando em " + config.host() + " sem CORRENTEZA_TOKEN");
        }
        System.out.println("Correnteza em " + config.host() + ":" + server.port()
                + " | painel em " + (config.tls() == null ? "http" : "https") + "://localhost:" + server.metricsPort() + " | dados em " + config.dataDir());
        Thread.currentThread().join();
    }

    private static void produce(String[] args) throws IOException {
        require(args, 2);
        String key = args.length > 3 && args[2].equals("--key") ? args[3] : null;
        try (var producer = new Producer(host(), port(), token(), Tls.clientFromEnv(System.getenv()));
             var lines = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            String line;
            while ((line = lines.readLine()) != null) {
                System.out.println("offset " + producer.send(args[1], key, line).firstOffset());
            }
        }
    }

    private static void consume(String[] args) throws IOException {
        require(args, 3);
        Client client = connect();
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
            try {
                consumer.poll(1_000, Main::print);
            } catch (IOException e) {
                System.err.println("Falha ao consumir, tentando de novo: " + e.getMessage());
                try {
                    Thread.sleep(1_000);
                } catch (InterruptedException interrupted) {
                    return;
                }
            }
        }
    }

    private static void print(int partition, Record r) {
        String key = r.key() == null ? "-" : new String(r.key(), StandardCharsets.UTF_8);
        String value = r.value() == null ? "<tombstone>" : new String(r.value(), StandardCharsets.UTF_8);
        System.out.println("p" + partition + " @" + r.offset() + " " + key + " => " + value);
    }

    private static void bench(String[] args) throws Exception {
        require(args, 4);
        int messages = Integer.parseInt(args[1]);
        int size = Integer.parseInt(args[2]);
        int batchSize = Integer.parseInt(args[3]);
        int producers = args.length > 4 ? Integer.parseInt(args[4]) : 1;
        if (messages <= 0 || size < 0 || batchSize <= 0 || producers <= 0) {
            throw new IllegalArgumentException("Use valores positivos");
        }
        byte[] value = new byte[size];
        for (int acks : new int[]{0, 1}) {
            String topic = "bench-acks" + acks;
            try (var c = connect()) {
                c.createTopic(topic, 1);
            }
            int perProducer = Math.max(1, messages / producers);
            long t0 = System.nanoTime();
            try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<?>> tasks = new ArrayList<>();
                for (int p = 0; p < producers; p++) {
                    tasks.add(pool.submit(() -> {
                        try (var c = connect()) {
                            for (int sent = 0; sent < perProducer; ) {
                                int n = Math.min(batchSize, perProducer - sent);
                                List<Entry> batch = new ArrayList<>(n);
                                for (int i = 0; i < n; i++) batch.add(new Entry(null, value));
                                c.produce(topic, 0, acks, batch);
                                sent += n;
                            }
                        }
                        return null;
                    }));
                }
                for (Future<?> task : tasks) task.get();
            }
            double seconds = (System.nanoTime() - t0) / 1e9;
            double total = (double) perProducer * producers;
            System.out.printf("acks=%d, %d produtor(es): %.0f msg/s, %.1f MB/s%n", acks, producers,
                    total / seconds, total * size / seconds / 1e6);
        }
    }

    private static Client connect() throws IOException {
        return new Client(host(), port(), token(), Tls.clientFromEnv(System.getenv()));
    }

    private static String host() {
        return System.getenv().getOrDefault("CORRENTEZA_HOST", "localhost");
    }

    private static int port() {
        return Integer.parseInt(System.getenv().getOrDefault("CORRENTEZA_PORT", "9092"));
    }

    private static String token() {
        return System.getenv().getOrDefault("CORRENTEZA_TOKEN", "");
    }

    private static void require(String[] args, int n) {
        if (args.length < n) throw new IllegalArgumentException("Argumentos faltando.\n" + USAGE);
    }
}
