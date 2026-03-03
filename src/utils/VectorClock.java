package utils;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

/**
 * Relógio vetorial (Vector Clock) para rastrear causalidade exata.
 *
 * Regras:
 * - Evento interno / envio: incrementa o contador local.
 * - Recebimento: faz merge componente-a-componente (max), depois incrementa o contador local.
 */
public final class VectorClock {

    public enum Relation {
        BEFORE,
        AFTER,
        EQUAL,
        CONCURRENT
    }

    private final String processId;
    private final Object lock = new Object();
    private final Map<String, Long> clock = new HashMap<>();

    public VectorClock(String processId) {
        this.processId = Objects.requireNonNull(processId, "processId");
        clock.put(processId, 0L);
    }

    public String getProcessId() {
        return processId;
    }

    /** Incrementa contador local para um evento interno relevante. */
    public Map<String, Long> internalEvent() {
        synchronized (lock) {
            incrementLocal();
            return snapshotUnsafe();
        }
    }

    /** Carimba uma mensagem (envio): incrementa local e devolve o vetor. */
    public Map<String, Long> onSend() {
        synchronized (lock) {
            incrementLocal();
            return snapshotUnsafe();
        }
    }

    /** Atualiza no recebimento: merge remoto e incrementa local. */
    public Map<String, Long> onReceive(Map<String, Long> remote) {
        synchronized (lock) {
            if (remote != null) {
                for (Map.Entry<String, Long> e : remote.entrySet()) {
                    String pid = e.getKey();
                    long remoteValue = (e.getValue() == null) ? 0L : e.getValue();
                    long localValue = clock.getOrDefault(pid, 0L);
                    if (remoteValue > localValue) {
                        clock.put(pid, remoteValue);
                    }
                }
            }
            incrementLocal();
            return snapshotUnsafe();
        }
    }

    /** Snapshot imutável do relógio vetorial. */
    public Map<String, Long> snapshot() {
        synchronized (lock) {
            return snapshotUnsafe();
        }
    }

    private void incrementLocal() {
        clock.put(processId, clock.getOrDefault(processId, 0L) + 1L);
    }

    private Map<String, Long> snapshotUnsafe() {
        // Ordena para logs determinísticos.
        return Collections.unmodifiableMap(new TreeMap<>(clock));
    }

    /**
     * Compara dois vetores (ordem parcial):
     * - a BEFORE b se a <= b e existe pelo menos um componente estritamente menor
     * - a AFTER b se a >= b e existe pelo menos um componente estritamente maior
     * - EQUAL se todos componentes são iguais
     * - CONCURRENT se há componentes em que a<b e outros em que a>b
     */
    public static Relation relation(Map<String, Long> a, Map<String, Long> b) {
        if (a == null) {
            a = Map.of();
        }
        if (b == null) {
            b = Map.of();
        }

        boolean aLess = false;
        boolean bLess = false;

        Set<String> keys = new java.util.HashSet<>();
        keys.addAll(a.keySet());
        keys.addAll(b.keySet());

        for (String k : keys) {
            long av = a.getOrDefault(k, 0L);
            long bv = b.getOrDefault(k, 0L);
            if (av < bv) {
                aLess = true;
            } else if (av > bv) {
                bLess = true;
            }
            if (aLess && bLess) {
                return Relation.CONCURRENT;
            }
        }

        if (!aLess && !bLess) {
            return Relation.EQUAL;
        }
        return aLess ? Relation.BEFORE : Relation.AFTER;
    }
}
