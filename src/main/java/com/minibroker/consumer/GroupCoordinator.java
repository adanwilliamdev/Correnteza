package com.minibroker.consumer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.LongSupplier;

/**
 * Membros e atribuição de partições dos consumer groups (em memória).
 *
 * Cada entrada ou saída de membro incrementa a geração do grupo. Um membro que ficou
 * para trás não consegue confirmar offsets com a geração antiga (fencing).
 */
public final class GroupCoordinator {
    public record Assignment(String memberId, int generation, List<Integer> partitions) {}

    private record Key(String group, String topic) {}

    private static final class Group {
        int generation;
        /** memberId → instante do último sinal de vida. TreeMap dá ordem estável. */
        final TreeMap<String, Long> members = new TreeMap<>();
    }

    private final Map<Key, Group> groups = new HashMap<>();
    private final long sessionTimeoutMillis;
    private final LongSupplier clock;

    public GroupCoordinator(long sessionTimeoutMillis, LongSupplier clock) {
        this.sessionTimeoutMillis = sessionTimeoutMillis;
        this.clock = clock;
    }

    /** Entra no grupo. Passe memberId vazio para receber um novo. */
    public synchronized Assignment join(String group, String topic, String memberId, int partitions) {
        Group g = groups.computeIfAbsent(new Key(group, topic), k -> new Group());
        expire(g);
        String id = memberId.isEmpty() ? UUID.randomUUID().toString() : memberId;
        if (g.members.put(id, clock.getAsLong()) == null) g.generation++;
        return assignment(g, id, partitions);
    }

    /** Renova a sessão. Devolve a atribuição atual, ou null se o membro foi expirado. */
    public synchronized Assignment heartbeat(String group, String topic, String memberId, int partitions) {
        Group g = groups.get(new Key(group, topic));
        if (g == null) return null;
        expire(g);
        if (g.members.replace(memberId, clock.getAsLong()) == null) return null;
        return assignment(g, memberId, partitions);
    }

    public synchronized void leave(String group, String topic, String memberId) {
        Group g = groups.get(new Key(group, topic));
        if (g != null && g.members.remove(memberId) != null) g.generation++;
    }

    /**
     * Um commit é aceito se vier de um membro na geração atual e dono da partição,
     * ou, sem memberId, se o grupo não tiver membros ativos.
     */
    public synchronized boolean canCommit(String group, String topic, int partition,
                                          String memberId, int generation, int partitions) {
        Group g = groups.get(new Key(group, topic));
        if (g != null) expire(g);
        if (memberId.isEmpty()) return g == null || g.members.isEmpty();
        return g != null
                && g.members.containsKey(memberId)
                && g.generation == generation
                && assignment(g, memberId, partitions).partitions().contains(partition);
    }

    private void expire(Group g) {
        long limit = clock.getAsLong() - sessionTimeoutMillis;
        if (g.members.values().removeIf(lastSeen -> lastSeen < limit)) g.generation++;
    }

    /** Distribuição round-robin: a partição p vai para o membro p mod N. */
    private static Assignment assignment(Group g, String memberId, int partitions) {
        int index = g.members.headMap(memberId).size();
        List<Integer> mine = new ArrayList<>();
        for (int p = index; p < partitions; p += g.members.size()) mine.add(p);
        return new Assignment(memberId, g.generation, List.copyOf(mine));
    }
}
