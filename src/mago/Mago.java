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

import org.jgroups.JChannel;
import org.jgroups.Receiver;
import org.jgroups.View;
import org.jgroups.blocks.locking.LockService;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;

public class Mago extends Thread {

    private final String nome;
    private final Random random = new Random();
    private final int energia;
    private final boolean verbose;

    private final LamportClock lamport = new LamportClock();
    private final VectorClock vectorClock;

    private volatile JsonTcpConnection conn;

    // ====== Exclusão mútua via JGroups LockService ======
    private static final String RESOURCE_ID = "PONTO_RECURSO";
    private static final String JGROUPS_CLUSTER = "magos-mutex";
    private JChannel jChannel;
    private LockService lockService;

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
            // Inicializa o canal JGroups para exclusão mútua P2P.
            initJGroups();

            // Descobre o endereço do Mundo via NameService.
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
                long nextMutexAttemptAtMs = System.currentTimeMillis() + (2500 + random.nextInt(2500));

                // Loop principal: movimentação + tentativas de seção crítica via JGroups.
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

                    // Tenta entrar na seção crítica via JGroups LockService.
                    if (now >= nextMutexAttemptAtMs) {
                        tryJGroupsCriticalSection();
                        nextMutexAttemptAtMs = System.currentTimeMillis() + (2500 + random.nextInt(2500));
                    }

                    Thread.sleep(100);
                }
            }

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            if (jChannel != null) {
                jChannel.close();
            }
        }
    }

    private void initJGroups() throws Exception {
        // Carrega a config TCP (arquivo no classpath).
        jChannel = new JChannel("jgroups-tcp.xml");
        jChannel.setName(nome);

        // Listener de membership: detecta entrada/saída de magos no grupo.
        jChannel.setReceiver(new Receiver() {
            @Override
            public void viewAccepted(View newView) {
                Log.d("[" + nome + "][JGroups] View atualizada: " + newView);
                if (verbose) {
                    System.out.println("[" + nome + "][JGroups] Membros do grupo: " + newView.getMembers());
                }
            }
        });

        jChannel.connect(JGROUPS_CLUSTER);
        lockService = new LockService(jChannel);

        Log.d("[" + nome + "][JGroups] Conectado ao cluster '" + JGROUPS_CLUSTER + "'");
    }

    /**
     * Tenta adquirir o lock distribuído via JGroups LockService.
     * Substitui todo o Ricart-Agrawala manual (~200 linhas) por ~15 linhas.
     */
    private void tryJGroupsCriticalSection() {
        if (lockService == null) {
            return;
        }

        Lock lock = lockService.getLock(RESOURCE_ID);

        try {
            Log.d("[" + nome + "] Tentando adquirir lock '" + RESOURCE_ID + "' via JGroups...");

            // tryLock com timeout: não fica pendurado se algo der errado.
            boolean acquired = lock.tryLock(5, TimeUnit.SECONDS);
            if (!acquired) {
                Log.d("[" + nome + "] Não conseguiu lock '" + RESOURCE_ID + "' (timeout)");
                return;
            }

            try {
                Log.d("[" + nome + "] >>> ENTER CS (JGroups lock) resource=" + RESOURCE_ID);
                if (verbose) {
                    System.out.println("[" + nome + "] >>> ENTROU na seção crítica (via JGroups)");
                }

                // Simula trabalho na seção crítica.
                Thread.sleep(700 + random.nextInt(400));

                Log.d("[" + nome + "] <<< EXIT CS (JGroups lock) resource=" + RESOURCE_ID);
                if (verbose) {
                    System.out.println("[" + nome + "] <<< SAIU da seção crítica (via JGroups)");
                }
            } finally {
                lock.unlock();
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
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
                if (verbose) {
                    long tick = msg.payload.get("tick").getAsLong();
                    System.out.println("[" + nome + "][L=" + before + "] RECV WORLD_STATE remoteL=" + msg.lamportTimestamp + " -> localL=" + after + " tick=" + tick);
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
