package demo;

import com.google.gson.JsonObject;
import nameservice.NameServiceClient;
import protocolo.Message;
import protocolo.MessageKind;
import servidor.ServidorMundo;
import util.tcp.JsonTcpConnection;
import utils.LamportClock;
import utils.Log;
import utils.VectorClock;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.Comparator;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Cliente console (usuário) para interação na Etapa 3.
 *
 * Permite alternar entre:
 * - ver ticks (EVENT WORLD_STATE)
 * - interagir: listar magos, selecionar e atacar
 */
public final class ConsoleUsuarioEtapa3 implements AutoCloseable {

    private final String nsHost;
    private final int nsPort;

    private volatile JsonTcpConnection conn;
    // Por padrão, não spama ticks no prompt (melhora UX do console).
    private final AtomicBoolean watchTicks = new AtomicBoolean(false);

    // Throttle para não poluir o input do usuário.
    private volatile long lastTickPrintMs = 0;
    private static final long TICK_PRINT_MIN_INTERVAL_MS = 750;

    // estado local espelhado a partir do WORLD_STATE
    private final Map<String, MageSnapshot> last = new ConcurrentHashMap<>();
    private volatile long lastTick = -1;

    private volatile String selecionado;

    // Relógio lógico do processo "Usuário".
    private final LamportClock lamport = new LamportClock();
    private final VectorClock vectorClock = new VectorClock("Usuario");

    public ConsoleUsuarioEtapa3(String nsHost, int nsPort) {
        this.nsHost = Objects.requireNonNull(nsHost, "nsHost");
        this.nsPort = nsPort;
    }

    /**
     * Executa o Console como processo separado.
     * args: <nsHost?> <nsPort?>
     */
    public static void main(String[] args) throws Exception {
        String nsHost = (args.length >= 1) ? args[0] : "localhost";
        int nsPort = (args.length >= 2) ? Integer.parseInt(args[1]) : NameServiceClient.DEFAULT_PORT;
        new ConsoleUsuarioEtapa3(nsHost, nsPort).start();
    }

    public void start() throws IOException {
        // Logs são coletados em background (buffer) por padrão. Live printing fica desligado.
        Log.setEnabled(true);
        Log.setLiveToStdout(false);

        InetSocketAddress mundo = new NameServiceClient(nsHost, nsPort, lamport, vectorClock, "Usuario")
                .resolve(ServidorMundo.SERVICE_NAME, Duration.ofSeconds(5));

        Socket socket = new Socket(mundo.getHostString(), mundo.getPort());
        this.conn = new JsonTcpConnection(socket, this::onEvent, ex -> {
        });

        printHelp();
        loopStdin();
    }

    private void loopStdin() {
        try (BufferedReader br = new BufferedReader(new InputStreamReader(System.in))) {
            while (true) {
                System.out.print("etapa3> ");
                String line = br.readLine();
                if (line == null) {
                    return;
                }
                line = line.trim();
                if (line.isEmpty()) {
                    continue;
                }

                String[] parts = line.split("\\s+");
                String cmd = parts[0].toLowerCase();

                switch (cmd) {
                    case "help" -> printHelp();
                    case "logs" -> {
                        if (parts.length == 1) {
                            // Mostra estado atual (coleta sempre ligada por padrão).
                            System.out.println("Logs: buffer=ON live=" + (Log.isLiveToStdout() ? "ON" : "OFF") + " (use: logs show [n])");
                            break;
                        }

                        String sub = parts[1].toLowerCase();
                        switch (sub) {
                            case "on", "ligar", "ligado", "true", "1" -> {
                                // Mantém buffer ON e liga live somente se usuário quiser.
                                Log.setEnabled(true);
                                Log.setLiveToStdout(false);
                                System.out.println("Logs: buffer=ON live=OFF. Use: logs show [n] (ou logs live on)");
                            }
                            case "off", "desligar", "desligado", "false", "0" -> {
                                // Não desliga buffer (para não perder rastreio). Só garante que live está OFF.
                                Log.setEnabled(true);
                                Log.setLiveToStdout(false);
                                System.out.println("Logs: buffer=ON live=OFF");
                            }
                            case "show" -> {
                                int n = 50;
                                if (parts.length >= 3) {
                                    try {
                                        n = Integer.parseInt(parts[2]);
                                    } catch (NumberFormatException ignored) {
                                    }
                                }
                                var lines = Log.tail(n);
                                if (lines.isEmpty()) {
                                    System.out.println("(sem logs no buffer)\n" +
                                            "Dicas: use `logs on` antes de interagir; o buffer só coleta a partir do momento em que os logs são ligados.\n" +
                                            "Se você rodar componentes em JVMs diferentes, cada processo tem seu próprio buffer.");
                                } else {
                                    for (String l : lines) {
                                        System.out.println(l);
                                    }
                                }
                            }
                            case "clear" -> {
                                Log.clear();
                                System.out.println("Buffer de logs limpo.");
                            }
                            case "live" -> {
                                boolean live = false;
                                if (parts.length >= 3) {
                                    String v = parts[2].toLowerCase();
                                    live = v.equals("on") || v.equals("1") || v.equals("true") || v.equals("ligar") || v.equals("ligado");
                                }
                                Log.setLiveToStdout(live);
                                System.out.println("Logs live: " + (Log.isLiveToStdout() ? "ON" : "OFF") + " (atenção: pode atrapalhar o prompt)");
                            }
                            default -> System.out.println("Uso: logs [on|off|show [n]|clear|live on|live off]");
                        }
                    }
                    case "watch" -> {
                        watchTicks.set(true);
                        System.out.println("Modo: vendo ticks (WORLD_STATE)");
                    }
                    case "interagir", "interact" -> {
                        watchTicks.set(false);
                        System.out.println("Modo: interagir (ticks ocultos)");
                    }
                    case "list" -> printMagos();
                    case "select" -> {
                        if (parts.length < 2) {
                            System.out.println("Uso: select <nome>");
                        } else {
                            String name = parts[1];
                            if (!last.containsKey(name)) {
                                System.out.println("Mago não encontrado no último WORLD_STATE: " + name);
                            } else {
                                selecionado = name;
                                System.out.println("Selecionado: " + selecionado);
                            }
                        }
                    }
                    case "attack" -> {
                        if (selecionado == null) {
                            System.out.println("Nenhum mago selecionado. Use: select <nome>");
                        } else {
                            sendAttack(selecionado);
                        }
                    }
                    case "quit", "exit" -> {
                        return;
                    }
                    default -> System.out.println("Comando desconhecido. Use: help");
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void sendAttack(String attacker) {
        Message cmd = Message.command("WORLD_ATTACK", "Usuario");
        cmd.lamportTimestamp = lamport.sendEvent();
        cmd.vectorTimestamp = vectorClock.onSend();
        JsonObject p = new JsonObject();
        p.addProperty("attacker", attacker);
        cmd.payload = p;
        conn.send(cmd);
        System.out.println("Enviado ataque com atacante=" + attacker + " (localLamport=" + cmd.lamportTimestamp + ")");
        Log.d("[USER] SEND WORLD_ATTACK attacker=" + attacker + " L=" + cmd.lamportTimestamp + " V=" + cmd.vectorTimestamp);
    }

    private void onEvent(Message msg) {
        if (msg == null || msg.kind != MessageKind.EVENT) {
            return;
        }

        long before = lamport.getClock();
        long after = lamport.receiveEvent(msg.lamportTimestamp);
        vectorClock.onReceive(msg.vectorTimestamp);

        switch (msg.name) {
            case "WORLD_STATE" -> {
                lastTick = msg.payload.get("tick").getAsLong();
                var arr = msg.payload.getAsJsonArray("magos");
                if (arr != null) {
                    for (int i = 0; i < arr.size(); i++) {
                        var jm = arr.get(i).getAsJsonObject();
                        String name = jm.get("name").getAsString();
                        int x = jm.get("x").getAsInt();
                        int y = jm.get("y").getAsInt();
                        int energia = jm.get("energia").getAsInt();
                        int ataques = jm.has("ataquesRecebidos") ? jm.get("ataquesRecebidos").getAsInt() : 0;
                        last.put(name, new MageSnapshot(name, x, y, energia, ataques));
                    }
                }

                if (watchTicks.get()) {
                    long now = System.currentTimeMillis();
                    if (now - lastTickPrintMs >= TICK_PRINT_MIN_INTERVAL_MS) {
                        lastTickPrintMs = now;
                        // Não imprime logs detalhados no stdout para não quebrar o input.
                        System.out.println("[USER] WORLD_STATE tick=" + lastTick + " magos=" + last.size());
                    }
                }
            }
            case "ATTACK_PERFORMED" -> {
                int updated = 0;
                if (msg.payload != null && msg.payload.has("victims")) {
                    var victims = msg.payload.getAsJsonArray("victims");
                    if (victims != null) {
                        for (int i = 0; i < victims.size(); i++) {
                            var v = victims.get(i).getAsJsonObject();
                            if (v == null || !v.has("name") || !v.has("energiaDepois")) {
                                continue;
                            }
                            String name = v.get("name").getAsString();
                            int energiaDepois = v.get("energiaDepois").getAsInt();

                            // Atualiza estado local para o próximo `list` refletir o ataque imediatamente.
                            last.computeIfPresent(name, (k, snap) -> new MageSnapshot(
                                    snap.name,
                                    snap.x,
                                    snap.y,
                                    energiaDepois,
                                    snap.ataquesRecebidos + 1
                            ));
                            updated++;
                        }
                    }
                }

                System.out.println("[USER][L=" + before + "] RECV ATTACK_PERFORMED remoteL=" + msg.lamportTimestamp +
                        " -> localL=" + after + " victimsUpdated=" + updated + " payload=" + msg.payload);
                if (updated == 0) {
                    System.out.println("[USER] Observação: este ataque pode não ter afetado ninguém (regra: só magos com energia menor que a do atacante).\n" +
                            "Use `list` e selecione o mago com maior energia para ver vítimas.");
                }
            }
            case "ATTACK_REJECTED" -> {
                System.out.println("[USER][L=" + before + "] RECV ATTACK_REJECTED remoteL=" + msg.lamportTimestamp + " -> localL=" + after + " payload=" + msg.payload);
            }
            case "MUTEX_CS_ENTER" -> {
                // Mantém no buffer via Log.d; não imprime ao vivo.
            }
            case "MUTEX_CS_EXIT" -> {
                // Mantém no buffer via Log.d; não imprime ao vivo.
            }
            default -> {
            }
        }
    }

    private void printMagos() {
        if (last.isEmpty()) {
            System.out.println("Ainda não recebi nenhum WORLD_STATE.");
            return;
        }
        System.out.println("Tick=" + lastTick);
        last.values().stream()
                .sorted(Comparator.comparingInt((MageSnapshot m) -> m.energia).reversed())
                .forEach(m -> {
                    String sel = (m.name.equals(selecionado)) ? " *" : "";
                    System.out.println("- " + m.name + sel + " energia=" + m.energia + " pos=(" + m.x + "," + m.y + ") ataquesRecebidos=" + m.ataquesRecebidos);
                });
    }

    private void printHelp() {
        System.out.println("Comandos:");
        System.out.println("- help");
        System.out.println("- logs [on|off]      (buffer fica ON sempre; on/off controla comportamento padrão; live OFF)");
        System.out.println("- logs show [n]      (mostra últimas n linhas do buffer; padrão 50)");
        System.out.println("- logs clear         (limpa buffer)");
        System.out.println("- logs live on|off   (imprime logs ao vivo; pode atrapalhar o prompt)");
        System.out.println("- watch              (mostra ticks no console)");
        System.out.println("- interagir          (oculta ticks; foca em comandos)");
        System.out.println("- list               (lista magos do último WORLD_STATE)");
        System.out.println("- select <nome>      (seleciona mago atacante)");
        System.out.println("- attack             (ataca: todos com energia menor recebem)");
        System.out.println("- quit               (sair)");
    }

    @Override
    public void close() throws Exception {
        if (conn != null) {
            conn.close();
        }
    }

    private record MageSnapshot(String name, int x, int y, int energia, int ataquesRecebidos) {
    }
}
