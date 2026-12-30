package com.correnteza.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.function.ToLongBiFunction;

/**
 * Offsets confirmados, um arquivo por consumer group. Cada commit reescreve o arquivo
 * do grupo com fsync + rename atômico.
 */
public final class OffsetStore {
    private static final String SUFFIX = ".offsets";

    private final Path dir;
    private final Map<String, Group> groups = new ConcurrentHashMap<>();

    /** Commits são serializados por grupo; leituras usam o último mapa publicado, sem lock. */
    private static final class Group {
        volatile SortedMap<String, Long> offsets;

        Group(SortedMap<String, Long> offsets) {
            this.offsets = offsets;
        }
    }

    public OffsetStore(Path dir) throws IOException {
        this.dir = dir;
        Files.createDirectories(dir);
        try (var files = Files.list(dir)) {
            for (Path f : files.filter(p -> p.toString().endsWith(SUFFIX)).toList()) {
                String name = f.getFileName().toString();
                SortedMap<String, Long> offsets = new TreeMap<>();
                for (String line : Files.readAllLines(f, StandardCharsets.UTF_8)) {
                    int i = line.lastIndexOf('=');
                    if (i > 0) offsets.put(line.substring(0, i), Long.parseLong(line.substring(i + 1)));
                }
                groups.put(name.substring(0, name.length() - SUFFIX.length()), new Group(offsets));
            }
        }
    }

    public void commit(String group, String topic, int partition, long offset) throws IOException {
        commitIf(group, topic, partition, offset, () -> true);
    }

    /**
     * Confirma somente se {@code allowed} valer no momento da gravação. A checagem roda dentro
     * do lock do grupo, então um commit antigo nunca é gravado depois do commit do novo dono.
     *
     * @return false se a checagem recusou
     */
    public boolean commitIf(String group, String topic, int partition, long offset,
                            BooleanSupplier allowed) throws IOException {
        Group g = group(Names.validate(group));
        synchronized (g) {
            if (!allowed.getAsBoolean()) return false;
            SortedMap<String, Long> offsets = new TreeMap<>(g.offsets);
            offsets.put(topic + ":" + partition, offset);
            persist(group, offsets);
            g.offsets = offsets; // só atualiza a memória se o disco aceitou
            return true;
        }
    }

    private synchronized Group group(String name) {
        Group g = groups.get(name);
        if (g == null) {
            Names.rejectCaseClash(name, groups.keySet());
            g = new Group(new TreeMap<>());
            groups.put(name, g);
        }
        return g;
    }

    /**
     * Reduz os offsets que passam do fim do log (perda de dados), para o grupo não
     * pular as próximas mensagens.
     *
     * @param endOffset (tópico, partição) → fim do log, ou -1 se não existir
     */
    public void clamp(ToLongBiFunction<String, Integer> endOffset) throws IOException {
        for (var group : snapshot().entrySet()) {
            for (var entry : group.getValue().entrySet()) {
                int i = entry.getKey().lastIndexOf(':');
                String topic = entry.getKey().substring(0, i);
                int partition = Integer.parseInt(entry.getKey().substring(i + 1));
                long end = endOffset.applyAsLong(topic, partition);
                if (end >= 0 && entry.getValue() > end) {
                    System.getLogger(OffsetStore.class.getName()).log(System.Logger.Level.WARNING,
                            "Grupo " + group.getKey() + " em " + entry.getKey() + ": offset "
                                    + entry.getValue() + " além do fim do log, ajustado para " + end);
                    commit(group.getKey(), topic, partition, end);
                }
            }
        }
    }

    /** @return o offset confirmado, ou 0 se o grupo nunca confirmou */
    public long fetch(String group, String topic, int partition) {
        Group g = groups.get(group);
        return g == null ? 0 : g.offsets.getOrDefault(topic + ":" + partition, 0L);
    }

    /** Cópia de tudo: grupo → ("topico:particao" → offset). */
    public Map<String, SortedMap<String, Long>> snapshot() {
        Map<String, SortedMap<String, Long>> copy = new TreeMap<>();
        groups.forEach((name, g) -> copy.put(name, new TreeMap<>(g.offsets)));
        return copy;
    }

    private void persist(String group, SortedMap<String, Long> offsets) throws IOException {
        StringBuilder sb = new StringBuilder();
        offsets.forEach((k, v) -> sb.append(k).append('=').append(v).append('\n'));
        Path tmp = dir.resolve(group + SUFFIX + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buf = StandardCharsets.UTF_8.encode(sb.toString());
            while (buf.hasRemaining()) ch.write(buf);
            ch.force(true);
        }
        Files.move(tmp, dir.resolve(group + SUFFIX),
                StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }
}
