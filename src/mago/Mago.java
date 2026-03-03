package mago;

import com.google.gson.JsonObject;
import nameservice.NameServiceClient;
import protocolo.Message;
import protocolo.MessageKind;
import servidor.ServidorMundo;
import util.tcp.JsonTcpConnection;
import utils.LamportClock;
import utils.Log;
import utils.VectorClock;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.Random;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.Map;

public class Mago extends Thread {

    private final String nome;
    private final Random random = new Random();
    private final int energia;
    private final boolean verbose;

    private final LamportClock lamport = new LamportClock();
    private final VectorClock vectorClock;

    private volatile JsonTcpConnection conn;

    // ====== aqui começa a exclusão mútua distribuída ======
    private static final String RESOURCE_ID = "PONTO_RECURSO";
    private final Object raLock = new Object();
    private final Set<String> knownPeers = new HashSet<>();
    private boolean requesting = false;
    private boolean inCs = false;
    private long requestLamport = -1;
    private Map<String, Long> requestVector;
    private final Set<String> expectedReplies = new HashSet<>();
    private final Set<String> replies = new HashSet<>();
    private final Set<String> deferred = new HashSet<>();

    private long nextMutexAttemptAtMs = 0;

    private final String nameServiceHost;
    private final int nameServicePort;

    public Mago(String nome, int energia) {
        this(nome, energia, "localhost", NameServiceClient.DEFAULT_PORT, true);
    }

    public Mago(String nome, int energia, String nameServiceHost, int nameServicePort) {
        this(nome, energia, nameServiceHost, nameServicePort, true);
    }

    public Mago(String nome, int energia, String nameServiceHost, int nameServicePort, boolean verbose) {
        this.nome = nome;
        this.energia = energia;
        this.nameServiceHost = nameServiceHost;
        this.nameServicePort = nameServicePort;
        this.verbose = verbose;

        this.vectorClock = new VectorClock(nome);
    }

    @Override
    public void run() {
        try {
            // Descobre o endereço do Mundo via NameService.
            // Observação importante: em cenários de demo, o Mundo pode ainda não ter registrado.
            // Então fazemos retry por alguns segundos.
            InetSocketAddress mundo = resolveMundoWithRetry(Duration.ofSeconds(10));

              try (Socket socket = new Socket(mundo.getHostString(), mundo.getPort());
                  JsonTcpConnection c = new JsonTcpConnection(socket, this::onEvent, ex -> {
                  })) {

                 this.conn = c;

                // COMMAND: entra no mundo.
                Message join = Message.command("WORLD_JOIN", nome);
                join.lamportTimestamp = lamport.sendEvent();
                join.vectorTimestamp = vectorClock.onSend();
                JsonObject pj = new JsonObject();
                pj.addProperty("name", nome);
                pj.addProperty("energia", energia);
                join.payload = pj;
                c.send(join);

                long lastDirSentMs = 0;
                scheduleNextMutexAttempt();

                // Loop principal: movimentação + tentativas de seção crítica.
                while (!c.isClosed()) {
                    long now = System.currentTimeMillis();

                    if (now - lastDirSentMs >= 1000) {
                        lastDirSentMs = now;
                        Message dir = Message.command("MAGE_SET_DIRECTION", nome);
                        dir.lamportTimestamp = lamport.sendEvent();
                        dir.vectorTimestamp = vectorClock.onSend();
                        JsonObject pd = new JsonObject();
                        pd.addProperty("dx", random.nextInt(3) - 1);
                        pd.addProperty("dy", random.nextInt(3) - 1);
                        dir.payload = pd;
                        c.send(dir);
                    }

                    if (now >= nextMutexAttemptAtMs) {
                        maybeRequestCriticalSection();
                        scheduleNextMutexAttempt();
                    }

                    Thread.sleep(100);
                }
            }

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private InetSocketAddress resolveMundoWithRetry(Duration totalTimeout) throws IOException {
        long deadline = System.currentTimeMillis() + totalTimeout.toMillis();
        IOException last = null;

        while (System.currentTimeMillis() < deadline) {
            try {
                return new NameServiceClient(nameServiceHost, nameServicePort, lamport, vectorClock, nome)
                        .resolve(ServidorMundo.SERVICE_NAME, Duration.ofSeconds(1));
            } catch (IOException e) {
                last = e;
                // aguarda um pouco e tenta de novo
                try {
                    Thread.sleep(200);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrompido aguardando registro do Mundo no NameService", ie);
                }
            }
        }

        if (last != null) {
            throw last;
        }
        throw new IOException("Timeout aguardando registro do Mundo no NameService");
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
                updatePeersFromWorldState(msg);
                if (verbose) {
                    long tick = msg.payload.get("tick").getAsLong();
                    System.out.println("[" + nome + "][L=" + before + "] RECV WORLD_STATE remoteL=" + msg.lamportTimestamp + " -> localL=" + after + " tick=" + tick);
                }
            }
            case "MUTEX_REQUEST" -> handleMutexRequest(msg);
            case "MUTEX_REPLY" -> handleMutexReply(msg);
            case "MUTEX_CS_ENTER", "MUTEX_CS_EXIT" -> {
                if (verbose) {
                    System.out.println("[" + nome + "] EVENT " + msg.name + " from=" + msg.sender + " L=" + msg.lamportTimestamp + " V=" + msg.vectorTimestamp);
                }
            }
            default -> {
                if ("ATTACK_PERFORMED".equals(msg.name) || "ATTACK_REJECTED".equals(msg.name) || "MAGE_JOINED".equals(msg.name)) {
                    if (verbose) {
                        System.out.println("[" + nome + "][L=" + before + "] RECV " + msg.name + " remoteL=" + msg.lamportTimestamp + " -> localL=" + after + " payload=" + msg.payload);
                    }
                }
            }
        }
    }

    private void updatePeersFromWorldState(Message msg) {
        if (msg.payload == null || !msg.payload.has("magos")) {
            return;
        }
        var arr = msg.payload.getAsJsonArray("magos");
        if (arr == null) {
            return;
        }

        synchronized (raLock) {
            knownPeers.clear();
            for (int i = 0; i < arr.size(); i++) {
                var jm = arr.get(i).getAsJsonObject();
                if (jm == null || !jm.has("name")) {
                    continue;
                }
                String n = jm.get("name").getAsString();
                if (n != null && !n.equals(nome)) {
                    knownPeers.add(n);
                }
            }
        }
    }

    private void scheduleNextMutexAttempt() {
        // Intervalo aleatório para gerar concorrência real.
        this.nextMutexAttemptAtMs = System.currentTimeMillis() + (2500 + random.nextInt(2500));
    }

    private void maybeRequestCriticalSection() {
        JsonTcpConnection c = this.conn;
        if (c == null || c.isClosed()) {
            return;
        }

        List<String> peersSnapshot;
        synchronized (raLock) {
            if (requesting || inCs) {
                return;
            }
            peersSnapshot = new ArrayList<>(knownPeers);
            if (peersSnapshot.isEmpty()) {
                return;
            }

            requesting = true;
            replies.clear();
            expectedReplies.clear();
            expectedReplies.addAll(peersSnapshot);

            requestLamport = lamport.sendEvent();
            requestVector = vectorClock.onSend();
        }

        Message req = Message.command("MUTEX_REQUEST", nome);
        req.lamportTimestamp = requestLamport;
        req.vectorTimestamp = requestVector;
        JsonObject p = new JsonObject();
        p.addProperty("resource", RESOURCE_ID);
        p.addProperty("requestLamport", requestLamport);
        req.payload = p;
        c.send(req);

        Log.d("[" + nome + "] MUTEX_REQUEST resource=" + RESOURCE_ID + " ts=(" + requestLamport + "," + nome + ") peers=" + peersSnapshot.size());
    }

    private void handleMutexRequest(Message msg) {
        if (msg.sender == null || msg.sender.equals(nome) || msg.payload == null) {
            return;
        }
        if (!msg.payload.has("resource")) {
            return;
        }
        String resource = msg.payload.get("resource").getAsString();
        if (!RESOURCE_ID.equals(resource)) {
            return;
        }

        boolean shouldDefer;
        long myTs;
        Map<String, Long> myVector;
        synchronized (raLock) {
            myTs = requestLamport;
            myVector = requestVector;
            if (inCs) {
                shouldDefer = true;
            } else if (!requesting) {
                shouldDefer = false;
            } else {
                // Se eu também estou pedindo, comparo (timestamp, id) para prioridade.
                long otherTs = msg.lamportTimestamp;
                int cmp = compareRequest(myTs, nome, otherTs, msg.sender);
                // Se eu tenho prioridade (cmp < 0), eu DEFIRO responder.
                shouldDefer = (cmp < 0);

                // Demonstração opcional: simultaneidade pelo relógio vetorial.
                if (myVector != null && msg.vectorTimestamp != null) {
                    if (VectorClock.relation(myVector, msg.vectorTimestamp) == VectorClock.Relation.CONCURRENT) {
                        Log.d("[" + nome + "] REQUEST concorrente com " + msg.sender + " (VectorClock=CONCURRENT). Desempate por Lamport.");
                    }
                }
            }

            if (shouldDefer) {
                deferred.add(msg.sender);
            }
        }

        if (!shouldDefer) {
            sendMutexReply(msg.sender);
        }
    }

    private void handleMutexReply(Message msg) {
        if (msg.sender == null || msg.payload == null) {
            return;
        }
        if (msg.payload.has("resource")) {
            String r = msg.payload.get("resource").getAsString();
            if (!RESOURCE_ID.equals(r)) {
                return;
            }
        }

        boolean canEnter = false;
        synchronized (raLock) {
            if (!requesting || inCs) {
                return;
            }
            replies.add(msg.sender);
            if (replies.containsAll(expectedReplies)) {
                canEnter = true;
                // Marca entrada; sai da fase de requesting.
                inCs = true;
                requesting = false;
            }
        }

        if (canEnter) {
            new Thread(this::criticalSection, "cs-" + nome).start();
        }
    }

    private void criticalSection() {
        JsonTcpConnection c = this.conn;
        if (c == null || c.isClosed()) {
            synchronized (raLock) {
                inCs = false;
            }
            return;
        }

        // Notifica o Mundo apenas para monitoramento (não é coordenador).
        Message enter = Message.command("MUTEX_CS_ENTER", nome);
        enter.lamportTimestamp = lamport.sendEvent();
        enter.vectorTimestamp = vectorClock.onSend();
        JsonObject pe = new JsonObject();
        pe.addProperty("resource", RESOURCE_ID);
        pe.addProperty("requestLamport", requestLamport);
        enter.payload = pe;
        c.send(enter);

        Log.d("[" + nome + "] >>> ENTER CS resource=" + RESOURCE_ID + " ts=(" + requestLamport + "," + nome + ")");

        try {
            Thread.sleep(700 + random.nextInt(400));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        Message exit = Message.command("MUTEX_CS_EXIT", nome);
        exit.lamportTimestamp = lamport.sendEvent();
        exit.vectorTimestamp = vectorClock.onSend();
        JsonObject px = new JsonObject();
        px.addProperty("resource", RESOURCE_ID);
        px.addProperty("requestLamport", requestLamport);
        exit.payload = px;
        c.send(exit);

        Log.d("[" + nome + "] <<< EXIT  CS resource=" + RESOURCE_ID);

        // Ao sair, envio replies pendentes.
        List<String> deferredSnapshot;
        synchronized (raLock) {
            inCs = false;
            deferredSnapshot = new ArrayList<>(deferred);
            deferred.clear();
            requestLamport = -1;
            requestVector = null;
        }

        for (String d : deferredSnapshot) {
            sendMutexReply(d);
        }
    }

    private void sendMutexReply(String to) {
        JsonTcpConnection c = this.conn;
        if (c == null || c.isClosed()) {
            return;
        }
        Message rep = Message.command("MUTEX_REPLY", nome);
        rep.lamportTimestamp = lamport.sendEvent();
        rep.vectorTimestamp = vectorClock.onSend();
        JsonObject p = new JsonObject();
        p.addProperty("to", to);
        p.addProperty("resource", RESOURCE_ID);
        rep.payload = p;
        c.send(rep);
    }

    private static int compareRequest(long tsA, String idA, long tsB, String idB) {
        int cmp = Long.compare(tsA, tsB);
        if (cmp != 0) {
            return cmp;
        }
        // Empate: ordena por id para total order (justiça e determinismo)
        if (idA == null && idB == null) {
            return 0;
        }
        if (idA == null) {
            return 1;
        }
        if (idB == null) {
            return -1;
        }
        return idA.compareTo(idB);
    }

    /**
     * Executa um Mago como processo separado.
     * args: <nome> <energia?> <nsHost?> <nsPort?>
     */
    public static void main(String[] args) {
        String nome = (args.length >= 1) ? args[0] : ("Mago" + (int) (Math.random() * 1000));
        int energia = (args.length >= 2) ? Integer.parseInt(args[1]) : 100;
        String nsHost = (args.length >= 3) ? args[2] : "localhost";
        int nsPort = (args.length >= 4) ? Integer.parseInt(args[3]) : NameServiceClient.DEFAULT_PORT;

        new Mago(nome, energia, nsHost, nsPort).start();
    }
}
