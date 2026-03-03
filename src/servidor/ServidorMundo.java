package servidor;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import nameservice.NameServiceClient;
import protocolo.Message;
import protocolo.Json;
import util.tcp.JsonTcpConnection;
import util.tcp.JsonTcpServer;
import utils.LamportClock;
import utils.Log;
import utils.VectorClock;

import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.Map;
import java.util.Random;
import java.util.HashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class ServidorMundo {

    public static final String SERVICE_NAME = "MUNDO";
    public static final int DEFAULT_PORT = 9000;

    /** Tamanho do micro-mundo (grid). */
    private static final int WORLD_W = 20;
    private static final int WORLD_H = 10;

    private static final class EstadoMago {
        final String nome;
        volatile int x;
        volatile int y;
        volatile int energia;
        volatile int dx;
        volatile int dy;
        volatile int ataquesRecebidos;

        private EstadoMago(String nome, int energia, int x, int y) {
            this.nome = nome;
            this.energia = energia;
            this.x = x;
            this.y = y;
        }
    }

    private static final class Sessao {
        // Cada conexão TCP que o Mundo aceitou vira uma sessão.
        JsonTcpConnection conn;

        // Nome do mago associado a essa sessão (definido no JOIN).
        volatile String mageName;

        private Sessao(JsonTcpConnection conn) {
            this.conn = conn;
        }
    }

    private final Map<String, EstadoMago> magos = new ConcurrentHashMap<>();

    // Lista de sessões para eu fazer broadcast de EVENTs.
    private final CopyOnWriteArrayList<Sessao> sessoes = new CopyOnWriteArrayList<>();

    // Executor do tick: roda uma vez a cada 250ms.
    private final ScheduledExecutorService tickExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "world-tick");
        t.setDaemon(true);
        return t;
    });
    private final Random random = new Random();

    private volatile long tick = 0;

    // Relógio lógico do processo Mundo.
    private final LamportClock lamport = new LamportClock();

    // Relógio vetorial do processo Mundo.
    private final VectorClock vectorClock = new VectorClock("ServidorMundo");

    // Para demonstrar concorrência entre comandos de diferentes processos.
    private final Map<String, Map<String, Long>> lastCommandVectorBySender = new ConcurrentHashMap<>();

    // Monitor (não-coordenador): valida se há violação de exclusão mútua.
    private final Map<String, String> resourceOwner = new ConcurrentHashMap<>();

    public static void main(String[] args) throws IOException {
        int port = DEFAULT_PORT;
        String nsHost = "localhost";
        int nsPort = NameServiceClient.DEFAULT_PORT;
        String advertiseHost = null;

        // args opcionais: <worldPort> <nsHost> <nsPort> <advertiseHost>
        if (args.length >= 1) {
            port = Integer.parseInt(args[0]);
        }
        if (args.length >= 2) {
            nsHost = args[1];
        }
        if (args.length >= 3) {
            nsPort = Integer.parseInt(args[2]);
        }
        if (args.length >= 4) {
            advertiseHost = args[3];
        }

        new ServidorMundo().start(port, nsHost, nsPort, advertiseHost);
    }

    public void start(int port, String nsHost, int nsPort) throws IOException {

        start(port, nsHost, nsPort, null);
    }

    public void start(int port, String nsHost, int nsPort, String advertiseHost) throws IOException {

        // Registra o Mundo no NameService (mecanismo de nomenclatura básico).
        try {
            String myHost = (advertiseHost != null && !advertiseHost.isBlank())
                    ? advertiseHost
                    : InetAddress.getLocalHost().getHostAddress();
            new NameServiceClient(nsHost, nsPort, lamport, vectorClock, "ServidorMundo")
                    .register(SERVICE_NAME, myHost, port, Duration.ofSeconds(2));
        } catch (Exception e) {
            System.out.println("[MUNDO] Aviso: não foi possível registrar no NameService: " + e.getMessage());
        }

        // Abre o servidor TCP do Mundo.
        JsonTcpServer server = new JsonTcpServer(port, this::handleSocket);
        System.out.println("Servidor Mundo (Etapa 3) rodando na porta " + server.getPort());

        // Tick periódico: mundo evolui e emite EVENTs mesmo sem COMMANDs (fluxo contínuo).
        tickExecutor.scheduleAtFixedRate(this::onTick, 0, 250, TimeUnit.MILLISECONDS);

        synchronized (this) {
            try {
                this.wait();
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void handleSocket(Socket socket) {
        try {
            // Sessão começa vazia; o nome só aparece depois do WORLD_JOIN.
            Sessao sessao = new Sessao(null);

            // Cada socket aceito vira uma conexão orientada a mensagens.
            JsonTcpConnection conn = new JsonTcpConnection(socket, msg -> onMessage(sessao, msg), ex -> {
                // erro por conexão
            }, false);

            sessao.conn = conn;
            sessoes.add(sessao);
            conn.start();
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private void onMessage(Sessao sessao, Message msg) {
        if (msg == null || msg.kind == null) {
            return;
        }

        // Recebimento é um evento: atualiza relógio local usando timestamp remoto.
        long before = lamport.getClock();
        long after = lamport.receiveEvent(msg.lamportTimestamp);
        vectorClock.onReceive(msg.vectorTimestamp);
        Log.d("[MUNDO][L=" + before + "] RECV " + msg.name + " from=" + msg.sender + " remoteL=" + msg.lamportTimestamp + " -> localL=" + after);

        // COMMANDs que o Mundo entende:
        // - WORLD_JOIN { name, energia }
        // - MAGE_SET_DIRECTION { dx, dy }
        // - WORLD_ATTACK { attacker }
        if (msg.kind == protocolo.MessageKind.COMMAND) {
            // Demonstração: detecta comandos concorrentes (incomparáveis) entre remetentes diferentes.
            if (msg.sender != null && msg.vectorTimestamp != null) {
                for (Map.Entry<String, Map<String, Long>> e : lastCommandVectorBySender.entrySet()) {
                    String otherSender = e.getKey();
                    if (otherSender == null || otherSender.equals(msg.sender)) {
                        continue;
                    }
                    VectorClock.Relation rel = VectorClock.relation(msg.vectorTimestamp, e.getValue());
                    if (rel == VectorClock.Relation.CONCURRENT) {
                        Log.d("[MUNDO] COMMANDs concorrentes: sender=" + msg.sender + " || sender=" + otherSender);
                        break;
                    }
                }
                lastCommandVectorBySender.put(msg.sender, new HashMap<>(msg.vectorTimestamp));
            }

            // Aqui eu decido qual handler chamar baseado no nome do comando.
            switch (msg.name) {
                case "WORLD_JOIN" -> handleJoin(sessao, msg);
                case "MAGE_SET_DIRECTION" -> handleSetDirection(sessao, msg);
                case "WORLD_ATTACK" -> handleAttack(sessao, msg);
                case "MUTEX_REQUEST" -> handleMutexRequest(sessao, msg);
                case "MUTEX_REPLY" -> handleMutexReply(sessao, msg);
                case "MUTEX_CS_ENTER" -> handleMutexCsEnter(sessao, msg);
                case "MUTEX_CS_EXIT" -> handleMutexCsExit(sessao, msg);
                default -> {
                }
            }
        }
    }

    private void handleMutexRequest(Sessao sessao, Message msg) {
        // O Mundo aqui só roteia: NÃO decide quem entra na seção crítica.
        Message ev = Message.event("MUTEX_REQUEST", msg.sender);
        ev.id = msg.id;
        ev.lamportTimestamp = msg.lamportTimestamp;
        ev.vectorTimestamp = msg.vectorTimestamp;
        ev.payload = msg.payload;
        broadcast(ev);
    }

    private void handleMutexReply(Sessao sessao, Message msg) {
        if (msg.payload == null || !msg.payload.has("to")) {
            return;
        }
        String to = msg.payload.get("to").getAsString();

        Message ev = Message.event("MUTEX_REPLY", msg.sender);
        ev.id = msg.id;
        ev.lamportTimestamp = msg.lamportTimestamp;
        ev.vectorTimestamp = msg.vectorTimestamp;
        ev.payload = msg.payload;
        sendToMage(to, ev);
    }

    private void handleMutexCsEnter(Sessao sessao, Message msg) {
        if (msg.payload == null || !msg.payload.has("resource")) {
            return;
        }
        String resource = msg.payload.get("resource").getAsString();
        String owner = resourceOwner.putIfAbsent(resource, msg.sender);
        if (owner != null && !owner.equals(msg.sender)) {
            System.out.println("[MUNDO][MUTEX VIOLATION] resource=" + resource + " owner=" + owner + " new=" + msg.sender +
                    " at L=" + lamport.getClock() + " V=" + vectorClock.snapshot());
        }

        Message ev = Message.event("MUTEX_CS_ENTER", msg.sender);
        ev.id = msg.id;
        ev.lamportTimestamp = msg.lamportTimestamp;
        ev.vectorTimestamp = msg.vectorTimestamp;
        ev.payload = msg.payload;
        broadcast(ev);
    }

    private void handleMutexCsExit(Sessao sessao, Message msg) {
        if (msg.payload == null || !msg.payload.has("resource")) {
            return;
        }
        String resource = msg.payload.get("resource").getAsString();
        resourceOwner.compute(resource, (k, v) -> {
            if (v == null) {
                return null;
            }
            if (v.equals(msg.sender)) {
                return null;
            }
            return v;
        });

        Message ev = Message.event("MUTEX_CS_EXIT", msg.sender);
        ev.id = msg.id;
        ev.lamportTimestamp = msg.lamportTimestamp;
        ev.vectorTimestamp = msg.vectorTimestamp;
        ev.payload = msg.payload;
        broadcast(ev);
    }

    private void sendToMage(String mageName, Message event) {
        if (mageName == null) {
            return;
        }
        for (Sessao s : sessoes) {
            try {
                if (mageName.equals(s.mageName) && s.conn != null) {
                    s.conn.send(event);
                    return;
                }
            } catch (Exception ignored) {
            }
        }
    }

    private void handleJoin(Sessao sessao, Message msg) {
        // Cliente manda nome e (opcionalmente) energia inicial.
        String nome = msg.payload.get("name").getAsString();
        int energia = msg.payload.has("energia") ? msg.payload.get("energia").getAsInt() : 100;

        // Spawn aleatório no grid.
        int x = random.nextInt(WORLD_W);
        int y = random.nextInt(WORLD_H);
        EstadoMago estado = new EstadoMago(nome, energia, x, y);
        magos.put(nome, estado);
        sessao.mageName = nome;

        System.out.println("[MUNDO] JOIN: " + nome + " energia=" + energia + " pos=(" + x + "," + y + ")");

        // EVENT imediato confirmando entrada.
        Message joined = Message.event("MAGE_JOINED", "ServidorMundo");
        joined.lamportTimestamp = lamport.sendEvent();
        joined.vectorTimestamp = vectorClock.onSend();
        JsonObject p = new JsonObject();
        p.addProperty("name", nome);
        p.addProperty("x", x);
        p.addProperty("y", y);
        joined.payload = p;
        broadcast(joined);
    }

    private void handleSetDirection(Sessao sessao, Message msg) {
        // O cliente pode mandar name no payload, mas se não mandar eu uso o da sessão.
        String nome = msg.payload.has("name") ? msg.payload.get("name").getAsString() : sessao.mageName;
        if (nome == null) {
            return;
        }
        EstadoMago estado = magos.get(nome);
        if (estado == null) {
            return;
        }

        // Direção desejada.
        int dx = msg.payload.get("dx").getAsInt();
        int dy = msg.payload.get("dy").getAsInt();

        // normaliza para -1/0/1
        estado.dx = Integer.compare(dx, 0);
        estado.dy = Integer.compare(dy, 0);
    }

    private void onTick() {
        // Tick é um evento interno relevante: uso Lamport para ordenar snapshots.
        long stateLamport = lamport.sendEvent();
        var stateVector = vectorClock.onSend();

        // Tick do mundo (contagem física do micromundo): a cada rodada eu evoluo e publico estado.
        tick++;

        // Atualiza posições.
        for (EstadoMago m : magos.values()) {
            // Movimento é só aplicar dx/dy, limitado no tamanho do grid.
            m.x = clamp(m.x + m.dx, 0, WORLD_W - 1);
            m.y = clamp(m.y + m.dy, 0, WORLD_H - 1);
        }

        // EVENT periódico com snapshot do mundo (demonstra fluxo e async).
        Message state = Message.event("WORLD_STATE", "ServidorMundo");
        state.lamportTimestamp = stateLamport;
        state.vectorTimestamp = stateVector;
        JsonObject p = new JsonObject();
        p.addProperty("tick", tick);
        p.addProperty("w", WORLD_W);
        p.addProperty("h", WORLD_H);

        JsonArray arr = new JsonArray();
        for (EstadoMago m : magos.values()) {
            // Para cada mago, eu envio um JSON com o estado “observável”.
            JsonObject jm = new JsonObject();
            jm.addProperty("name", m.nome);
            jm.addProperty("x", m.x);
            jm.addProperty("y", m.y);
            jm.addProperty("energia", m.energia);
            jm.addProperty("ataquesRecebidos", m.ataquesRecebidos);
            arr.add(jm);
        }
        p.add("magos", arr);
        state.payload = p;

        // Broadcast para todas as conexões.
        broadcast(state);
    }

    private void broadcast(Message event) {
        // Envio é um evento: se ainda não foi carimbado, gero um Lamport para este broadcast.
        if (event.lamportTimestamp <= 0) {
            event.lamportTimestamp = lamport.sendEvent();
        }

        // VectorClock: idem.
        if (event.vectorTimestamp == null) {
            event.vectorTimestamp = vectorClock.onSend();
        }

        // Mesmo EVENT vai pra todo mundo (clientes podem decidir o que mostrar).
        for (Sessao s : sessoes) {
            try {
                JsonTcpConnection c = s.conn;
                if (c != null) {
                    c.send(event);
                }
            } catch (Exception ignored) {
            }
        }
    }

    private static int clamp(int v, int min, int max) {
        // Garante que posição não sai do grid.
        return Math.max(min, Math.min(max, v));
    }

    /**
     * Mecânica de ataque (Etapa 3 – interação do usuário):
     * - O usuário escolhe um mago atacante.
     * - Ao atacar, TODOS os magos com energia menor “recebem o ataque”.
     * - Não há vida/remoção de magos.
     * - Para tornar o efeito visível, cada mago atingido perde uma quantidade fixa de energia.
     */
    private void handleAttack(Sessao sessao, Message msg) {
        if (msg.payload == null || !msg.payload.has("attacker")) {
            return;
        }

        // Guardo informações causais do comando que disparou o ataque.
        String causedByMsgId = msg.id;
        long causedByLamport = msg.lamportTimestamp;
        long serverLamportAtReceive = lamport.getClock();
        Map<String, Long> causedByVector = msg.vectorTimestamp;
        Map<String, Long> serverVectorAtReceive = vectorClock.snapshot();

        String attacker = msg.payload.get("attacker").getAsString();
        EstadoMago atk = magos.get(attacker);
        if (atk == null) {
            // Se o atacante não existe, eu mando um EVENT de erro só para quem pediu.
            Message ev = Message.event("ATTACK_REJECTED", "ServidorMundo");
            ev.lamportTimestamp = lamport.sendEvent();
            ev.vectorTimestamp = vectorClock.onSend();
            JsonObject p = new JsonObject();
            p.addProperty("reason", "Mago atacante não encontrado");
            p.addProperty("attacker", attacker);
            p.addProperty("causedByMsgId", causedByMsgId);
            p.addProperty("causedByLamport", causedByLamport);
            p.addProperty("serverLamportAtReceive", serverLamportAtReceive);
            p.add("causedByVector", Json.GSON.toJsonTree(causedByVector));
            p.add("serverVectorAtReceive", Json.GSON.toJsonTree(serverVectorAtReceive));
            p.add("serverVectorAtSend", Json.GSON.toJsonTree(ev.vectorTimestamp));
            ev.payload = p;
            sessao.conn.send(ev);
            return;
        }

        int attackerEnergy = atk.energia;
        final int danoEnergia = 5;

        JsonArray victims = new JsonArray();
        for (EstadoMago m : magos.values()) {
            if (m == atk) {
                continue;
            }
            // Regra: só afeta quem tem energia menor que a do atacante.
            if (m.energia < attackerEnergy) {
                int before = m.energia;
                m.energia = Math.max(0, m.energia - danoEnergia);
                m.ataquesRecebidos++;

                JsonObject v = new JsonObject();
                v.addProperty("name", m.nome);
                v.addProperty("energiaAntes", before);
                v.addProperty("energiaDepois", m.energia);
                victims.add(v);
            }
        }

        // EVENT com o resultado do ataque (quem atacou, dano, lista de vítimas).
        Message ev = Message.event("ATTACK_PERFORMED", "ServidorMundo");
        ev.lamportTimestamp = lamport.sendEvent();
        ev.vectorTimestamp = vectorClock.onSend();
        JsonObject p = new JsonObject();
        p.addProperty("attacker", attacker);
        p.addProperty("attackerEnergy", attackerEnergy);
        p.addProperty("danoEnergia", danoEnergia);
        p.add("victims", victims);

        // Demonstração de causalidade: este EVENT é causado pelo COMMAND recebido.
        p.addProperty("causedByMsgId", causedByMsgId);
        p.addProperty("causedByLamport", causedByLamport);
        p.addProperty("serverLamportAtReceive", serverLamportAtReceive);
        p.addProperty("serverLamportAtSend", ev.lamportTimestamp);

        // Vetores permitem dizer se este evento é causalmente depois do comando.
        p.add("causedByVector", Json.GSON.toJsonTree(causedByVector));
        p.add("serverVectorAtReceive", Json.GSON.toJsonTree(serverVectorAtReceive));
        p.add("serverVectorAtSend", Json.GSON.toJsonTree(ev.vectorTimestamp));

        ev.payload = p;
        broadcast(ev);
    }
}
