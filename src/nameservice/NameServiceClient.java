package nameservice;

import com.google.gson.JsonObject;
import protocolo.Message;
import protocolo.MessageKind;
import util.tcp.JsonTcpConnection;
import utils.LamportClock;
import utils.VectorClock;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Cliente simples do NameService.
 *
 * Mantém o protocolo baseado em mensagens, mas usa um await com timeout
 * (suficiente para a Etapa 3, pois o foco de async é no fluxo do Mundo).
 */
public final class NameServiceClient {

    public static final int DEFAULT_PORT = 8000;

    private final String host;
    private final int port;

    private final LamportClock lamport;
    private final String processId;
    private final VectorClock vectorClock;

    public NameServiceClient(String host, int port) {
        this.host = Objects.requireNonNull(host, "host");
        this.port = port;
        this.lamport = new LamportClock();
        this.processId = "client";
        this.vectorClock = new VectorClock(this.processId);
    }

    public NameServiceClient(String host, int port, LamportClock lamport, String processId) {
        this(host, port, lamport, new VectorClock(processId), processId);
    }

    public NameServiceClient(String host, int port, LamportClock lamport, VectorClock vectorClock, String processId) {
        this.host = Objects.requireNonNull(host, "host");
        this.port = port;
        this.lamport = Objects.requireNonNull(lamport, "lamport");
        this.vectorClock = Objects.requireNonNull(vectorClock, "vectorClock");
        this.processId = Objects.requireNonNull(processId, "processId");
    }

    public void register(String logicalName, String serviceHost, int servicePort, Duration timeout) throws IOException {
        Objects.requireNonNull(timeout, "timeout");

        // Inbox local: eu coloco aqui o EVENT que chega do NameService.
        BlockingQueue<Message> inbox = new ArrayBlockingQueue<>(8);

        try (Socket socket = new Socket(host, port);
             JsonTcpConnection conn = new JsonTcpConnection(socket, msg -> {
                 lamport.receiveEvent(msg.lamportTimestamp);
                 vectorClock.onReceive(msg.vectorTimestamp);
                 inbox.offer(msg);
             }, ex -> {
                 // Surface exceptions to caller through timeout/IO failure.
             })) {

            // COMMAND: NS_REGISTER { name, host, port }
            Message cmd = Message.command("NS_REGISTER", processId);
            cmd.lamportTimestamp = lamport.sendEvent();
            cmd.vectorTimestamp = vectorClock.onSend();
            JsonObject p = new JsonObject();
            p.addProperty("name", logicalName);
            p.addProperty("host", serviceHost);
            p.addProperty("port", servicePort);
            cmd.payload = p;
            conn.send(cmd);

            // Eu espero o EVENT de confirmação (com timeout).
            Message resp = inbox.poll(timeout.toMillis(), TimeUnit.MILLISECONDS);
            if (resp == null || resp.kind != MessageKind.EVENT || !"NS_REGISTERED".equals(resp.name)) {
                throw new IOException("NameService não respondeu NS_REGISTERED em tempo hábil");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrompido aguardando NameService", e);
        }
    }

    public InetSocketAddress resolve(String serviceName, Duration timeout) throws IOException {
        Objects.requireNonNull(serviceName, "serviceName");
        Objects.requireNonNull(timeout, "timeout");

        // Inbox local: eu espero o NS_RESOLVED aqui.
        BlockingQueue<Message> inbox = new ArrayBlockingQueue<>(8);

        try (Socket socket = new Socket(host, port);
             JsonTcpConnection conn = new JsonTcpConnection(socket, msg -> {
                 lamport.receiveEvent(msg.lamportTimestamp);
                 vectorClock.onReceive(msg.vectorTimestamp);
                 inbox.offer(msg);
             }, ex -> {
             })) {

            // COMMAND: NS_RESOLVE { name }
            Message cmd = Message.command("NS_RESOLVE", processId);
            cmd.lamportTimestamp = lamport.sendEvent();
            cmd.vectorTimestamp = vectorClock.onSend();
            JsonObject p = new JsonObject();
            p.addProperty("name", serviceName);
            cmd.payload = p;
            conn.send(cmd);

            // Aguarda o EVENT com o endpoint.
            Message resp = inbox.poll(timeout.toMillis(), TimeUnit.MILLISECONDS);
            if (resp == null || resp.kind != MessageKind.EVENT || !"NS_RESOLVED".equals(resp.name)) {
                throw new IOException("NameService não respondeu NS_RESOLVED em tempo hábil");
            }

            boolean ok = resp.payload.has("ok") && resp.payload.get("ok").getAsBoolean();
            if (!ok) {
                throw new IOException("Serviço não encontrado no NameService: " + serviceName);
            }

            // Constrói o endereço que o cliente vai usar pra conectar no serviço.
            String resolvedHost = resp.payload.get("host").getAsString();
            int resolvedPort = resp.payload.get("port").getAsInt();
            return new InetSocketAddress(resolvedHost, resolvedPort);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrompido aguardando NameService", e);
        }
    }
}
