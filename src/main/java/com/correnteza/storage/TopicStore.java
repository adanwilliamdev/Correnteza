package com.correnteza.storage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/** Tópicos e suas partições. Cada tópico é um diretório {@code <nome>/p<N>}. */
public final class TopicStore implements AutoCloseable {
    public static final int MAX_PARTITIONS = 128;

    private final Path dir;
    private final LogConfig config;
    private final Set<String> compacted;
    private final Map<String, List<PartitionLog>> topics = new ConcurrentHashMap<>();

    public TopicStore(Path dir, LogConfig config) throws IOException {
        this(dir, config, Set.of());
    }

    /** @param compacted tópicos que guardam o último valor por chave, sem retenção por idade ou tamanho */
    public TopicStore(Path dir, LogConfig config, Set<String> compacted) throws IOException {
        this.compacted = Set.copyOf(compacted);
        this.dir = dir;
        this.config = config;
        Files.createDirectories(dir);
        try (var entries = Files.list(dir)) {
            for (Path topic : entries.filter(Files::isDirectory).toList()) {
                String name = topic.getFileName().toString();
                if (name.startsWith(".")) continue; // criação interrompida
                int count = 0;
                while (Files.isDirectory(topic.resolve("p" + count))) count++;
                if (count > 0) topics.put(name, open(name, count));
            }
        }
    }

    /**
     * Cria o tópico. Repetir com o mesmo número de partições não faz nada.
     * A criação é atômica: monta num diretório temporário e renomeia.
     */
    public synchronized void create(String name, int partitions) throws IOException {
        Names.validate(name);
        if (partitions < 1 || partitions > MAX_PARTITIONS) {
            throw new IllegalArgumentException("Partições devem estar entre 1 e " + MAX_PARTITIONS);
        }
        List<PartitionLog> existing = topics.get(name);
        if (existing != null) {
            if (existing.size() == partitions) return;
            throw new IllegalArgumentException(
                    "Tópico '" + name + "' já existe com " + existing.size() + " partições");
        }
        Names.rejectCaseClash(name, topics.keySet());
        Path tmp = Files.createTempDirectory(dir, ".new-");
        for (int i = 0; i < partitions; i++) Files.createDirectory(tmp.resolve("p" + i));
        Files.move(tmp, dir.resolve(name), StandardCopyOption.ATOMIC_MOVE);
        topics.put(name, open(name, partitions));
    }

    private List<PartitionLog> open(String name, int partitions) throws IOException {
        List<PartitionLog> logs = new ArrayList<>(partitions);
        LogConfig own = compacted.contains(name)
                ? new LogConfig(config.maxSegmentBytes(), config.indexInterval(), 0, 0, config.segmentMillis())
                : config;
        for (int i = 0; i < partitions; i++) {
            logs.add(new PartitionLog(dir.resolve(name).resolve("p" + i), own));
        }
        return List.copyOf(logs);
    }

    /** @return o log, ou null se o tópico ou a partição não existir */
    public PartitionLog log(String topic, int partition) {
        List<PartitionLog> logs = topics.get(topic);
        return logs == null || partition < 0 || partition >= logs.size() ? null : logs.get(partition);
    }

    /** @return o número de partições, ou 0 se o tópico não existir */
    public int partitionCount(String topic) {
        List<PartitionLog> logs = topics.get(topic);
        return logs == null ? 0 : logs.size();
    }

    /** Nome do tópico → número de partições, em ordem alfabética. */
    public SortedMap<String, Integer> list() {
        SortedMap<String, Integer> out = new TreeMap<>();
        topics.forEach((name, logs) -> out.put(name, logs.size()));
        return out;
    }

    public void compact() throws IOException {
        for (String name : compacted) {
            for (PartitionLog log : topics.getOrDefault(name, List.of())) log.compact();
        }
    }

    public void enforceRetention() throws IOException {
        for (List<PartitionLog> logs : topics.values()) {
            for (PartitionLog log : logs) log.enforceRetention();
        }
    }

    @Override
    public void close() throws IOException {
        for (List<PartitionLog> logs : topics.values()) {
            for (PartitionLog log : logs) log.close();
        }
    }
}
