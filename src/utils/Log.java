package utils;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Controle simples de logs para evitar spam no console durante a demo interativa.
 * Por padrão, logs detalhados ficam desligados.
 */
public final class Log {

    // Coleta em buffer é ligada por padrão (background).
    private static final AtomicBoolean ENABLED = new AtomicBoolean(true);

    /**
     * Quando true, imprime também no stdout. Por padrão é false para não quebrar o input interativo.
     */
    private static final AtomicBoolean LIVE_TO_STDOUT = new AtomicBoolean(false);

    private static final int MAX_BUFFER_LINES = 5000;
    private static final ConcurrentLinkedDeque<String> BUFFER = new ConcurrentLinkedDeque<>();

    private Log() {
    }

    public static boolean isEnabled() {
        return ENABLED.get();
    }

    public static void setEnabled(boolean enabled) {
        ENABLED.set(enabled);
    }

    public static boolean isLiveToStdout() {
        return LIVE_TO_STDOUT.get();
    }

    public static void setLiveToStdout(boolean live) {
        LIVE_TO_STDOUT.set(live);
    }

    public static void clear() {
        BUFFER.clear();
    }

    /** Retorna as últimas N linhas (em ordem de chegada). */
    public static List<String> tail(int n) {
        if (n <= 0) {
            return List.of();
        }
        ArrayList<String> out = new ArrayList<>(Math.min(n, 256));
        int skip = Math.max(0, BUFFER.size() - n);
        int i = 0;
        for (String line : BUFFER) {
            if (i++ < skip) {
                continue;
            }
            out.add(line);
        }
        return out;
    }

    public static void d(String message) {
        if (!ENABLED.get()) {
            return;
        }

        String line = "[" + Instant.now() + "] " + message;
        BUFFER.addLast(line);
        while (BUFFER.size() > MAX_BUFFER_LINES) {
            BUFFER.pollFirst();
        }

        if (LIVE_TO_STDOUT.get()) {
            System.out.println(line);
        }
    }
}
