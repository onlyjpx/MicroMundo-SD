package nameservice;

import com.google.gson.JsonObject;
import protocolo.Message;
import util.tcp.JsonTcpConnection;
import util.tcp.JsonTcpServer;
import utils.LamportClock;
import utils.Log;
import utils.VectorClock;

import java.io.IOException;
import java.net.Socket;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * NameService (Etapa 3): serviço básico de nomenclatura.
 *
 * Permite registrar e resolver nomes lógicos de processos/serviços.
 * Protocolo (NDJSON via TCP):
 * - COMMAND NS_REGISTER { name, host, port }
 * - COMMAND NS_RESOLVE  { name }
 * - EVENT   NS_REGISTERED { ok, name }
 * - EVENT   NS_RESOLVED { ok, name, host, port }
 */
public class NameService {

    public static final int PORT = 8000;

    private static final class ServiceEndpoint {
        final String host;
        final int port;

        private ServiceEndpoint(String host, int port) {
            this.host = host;
            this.port = port;
        }
    }

    private final Map<String, ServiceEndpoint> registry = new ConcurrentHashMap<>();

    // Relógio lógico do processo NameService.
    private final LamportClock lamport = new LamportClock();

    // Relógio vetorial do processo NameService.
    private final VectorClock vectorClock = new VectorClock("NameService");

    public static void main(String[] args) throws IOException {
        int port = PORT;
        // args opcionais: <port>
        if (args.length >= 1) {
            port = Integer.parseInt(args[0]);
        }
        new NameService().start(port);
    }

    public void start(int port) throws IOException {
        // Abro o servidor TCP e aceito conexões de clientes (Mundo e Magos).
        JsonTcpServer server = new JsonTcpServer(port, this::handleClient);
        System.out.println("NameService rodando na porta " + server.getPort());

        // Mantém a JVM viva.
        synchronized (this) {
            try {
                this.wait();
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void handleClient(Socket socket) {
        try {
            // Eu uso um AtomicReference porque o lambda de onMessage precisa acessar a conexão.
            AtomicReference<JsonTcpConnection> connRef = new AtomicReference<>();
            JsonTcpConnection conn = new JsonTcpConnection(socket, msg -> {
                JsonTcpConnection c = connRef.get();
                if (c == null) {
                    return;
                }

                long before = lamport.getClock();
                long after = lamport.receiveEvent(msg.lamportTimestamp);
                vectorClock.onReceive(msg.vectorTimestamp);
                Log.d("[NS][L=" + before + "] RECV " + msg.name + " from=" + msg.sender + " remoteL=" + msg.lamportTimestamp + " -> localL=" + after);

                // Aqui eu roteio pelo nome do comando.
                switch (msg.name) {
                    case "NS_REGISTER" -> handleRegister(msg, c);
                    case "NS_RESOLVE" -> handleResolve(msg, c);
                    default -> {
                        // ignora mensagens desconhecidas
                    }
                }
            }, ex -> {
                // erro por conexão
            }, false);

            // Depois de construir, eu guardo e dou start nas threads.
            connRef.set(conn);
            conn.start();
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private void handleRegister(Message msg, JsonTcpConnection conn) {
        // Extrai dados do payload.
        String name = msg.payload.get("name").getAsString();
        String host = msg.payload.get("host").getAsString();
        int port = msg.payload.get("port").getAsInt();

        // Atualiza o mapa (nome lógico -> endpoint).
        registry.put(name, new ServiceEndpoint(host, port));
        Log.d("[NS] Registrado: " + name + " -> " + host + ":" + port);

        // Responde com um EVENT confirmando o registro.
        Message event = Message.event("NS_REGISTERED", "NameService");
        event.lamportTimestamp = lamport.sendEvent();
        event.vectorTimestamp = vectorClock.onSend();
        JsonObject p = new JsonObject();
        p.addProperty("ok", true);
        p.addProperty("name", name);
        event.payload = p;
        conn.send(event);
    }

    private void handleResolve(Message msg, JsonTcpConnection conn) {
        // Cliente pede um nome, eu devolvo host/port se existir.
        String name = msg.payload.get("name").getAsString();
        ServiceEndpoint endpoint = registry.get(name);

        Message event = Message.event("NS_RESOLVED", "NameService");
        event.lamportTimestamp = lamport.sendEvent();
        event.vectorTimestamp = vectorClock.onSend();
        JsonObject p = new JsonObject();
        p.addProperty("name", name);
        if (endpoint == null) {
            // Não encontrado.
            p.addProperty("ok", false);
        } else {
            // Encontrado.
            p.addProperty("ok", true);
            p.addProperty("host", endpoint.host);
            p.addProperty("port", endpoint.port);
        }
        event.payload = p;
        conn.send(event);
    }
}
