package util.tcp;

import protocolo.Json;
import protocolo.Message;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Conexão TCP orientada a mensagens JSON em uma linha (NDJSON):
 * cada {@link Message} é serializada em 1 linha, e o receptor lê com readLine().
 *
 * Implementa comunicação assíncrona:
 * - Thread de leitura: despacha mensagens para um handler
 * - Thread de escrita: consome fila e envia em background
 */
public final class JsonTcpConnection implements AutoCloseable {

    // Socket TCP já conectado (cliente ou servidor aceitou).
    private final Socket socket;

    // Leitura/escrita em UTF-8 (1 JSON por linha).
    private final BufferedReader in;
    private final BufferedWriter out;

    // Fila de saída: eu enfileiro JSON aqui e a writerThread manda em background.
    private final BlockingQueue<String> outboundLines = new LinkedBlockingQueue<>();

    // Flag de encerramento compartilhada entre threads.
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private final Thread readerThread;
    private final Thread writerThread;

    // Evita start() duas vezes.
    private final AtomicBoolean started = new AtomicBoolean(false);

    public JsonTcpConnection(Socket socket, Consumer<Message> onMessage, Consumer<Exception> onError) throws IOException {
        this(socket, onMessage, onError, true);
    }

    public JsonTcpConnection(Socket socket, Consumer<Message> onMessage, Consumer<Exception> onError, boolean autoStart) throws IOException {
        this.socket = Objects.requireNonNull(socket, "socket");
        Objects.requireNonNull(onMessage, "onMessage");
        Objects.requireNonNull(onError, "onError");

        // Aqui eu pego os streams do socket e embrulho com reader/writer.
        this.in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        this.out = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));

        // Thread de leitura: fica bloqueada em readLine() e despacha no handler.
        this.readerThread = new Thread(() -> {
            try {
                String line;
                while (!closed.get() && (line = in.readLine()) != null) {
                    // Se vier linha vazia, eu só ignoro.
                    if (line.isBlank()) {
                        continue;
                    }

                    // Converte a linha JSON em Message.
                    Message msg = Json.GSON.fromJson(line, Message.class);
                    if (msg != null) {
                        // Entrega para quem criou a conexão (server/client).
                        onMessage.accept(msg);
                    }
                }
            } catch (Exception e) {
                // Se não foi eu que fechei, eu sinalizo erro.
                if (!closed.get()) {
                    onError.accept(e);
                }
            } finally {
                // Garantia: qualquer saída do loop fecha a conexão.
                try {
                    close();
                } catch (Exception ignored) {
                }
            }
        }, "tcp-json-reader-" + socket.getPort());
        this.readerThread.setDaemon(true);

        // Thread de escrita: bloqueia esperando algo na fila (outboundLines.take()).
        this.writerThread = new Thread(() -> {
            try {
                while (!closed.get()) {
                    // Pega a próxima mensagem para enviar.
                    String line = outboundLines.take();
                    out.write(line);
                    out.write("\n");
                    out.flush();
                }
            } catch (InterruptedException ignored) {
                // Interrupção é o caminho normal de shutdown.
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                if (!closed.get()) {
                    onError.accept(e);
                }
            } finally {
                try {
                    close();
                } catch (Exception ignored) {
                }
            }
        }, "tcp-json-writer-" + socket.getPort());
        this.writerThread.setDaemon(true);

        if (autoStart) {
            // Conveniência: na maioria dos casos eu já começo lendo/escrevendo.
            start();
        }
    }

    public void start() {
        // start() é idempotente.
        if (!started.compareAndSet(false, true)) {
            return;
        }
        this.readerThread.start();
        this.writerThread.start();
    }

    public void send(Message msg) {
        // Se já fechou, eu não tento enfileirar.
        if (closed.get()) {
            return;
        }

        // Serializa e coloca na fila; a writerThread manda depois.
        outboundLines.offer(Json.GSON.toJson(msg));
    }

    public boolean isClosed() {
        return closed.get();
    }

    @Override
    public void close() throws IOException {
        // close() é idempotente.
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            // Fecho o socket: isso faz o readLine() retornar null e sair do loop.
            socket.close();
        } finally {
            // Acordo as threads caso estejam bloqueadas (especialmente a writerThread no take()).
            readerThread.interrupt();
            writerThread.interrupt();
        }
    }
}
