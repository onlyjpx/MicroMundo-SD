package util.tcp;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

/**
 * Servidor TCP simples que aceita conexões e delega o socket para um handler.
 */
public final class JsonTcpServer implements AutoCloseable {

    // ServerSocket que fica aceitando conexões.
    private final ServerSocket serverSocket;

    // Pool para processar cada socket aceito (não travar o accept loop).
    private final ExecutorService acceptPool;

    public JsonTcpServer(int port, Consumer<Socket> onAccept) throws IOException {
        Objects.requireNonNull(onAccept, "onAccept");

        // Abre porta TCP.
        this.serverSocket = new ServerSocket(port);

        // Pool dinâmico: cria threads conforme a demanda.
        this.acceptPool = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "tcp-accept-handler");
            t.setDaemon(true);
            return t;
        });

        // Thread dedicada só para aceitar conexões.
        Thread acceptThread = new Thread(() -> {
            while (!serverSocket.isClosed()) {
                try {
                    // Bloqueia até chegar um cliente.
                    Socket socket = serverSocket.accept();

                    // Entrega o socket para o handler em outra thread.
                    acceptPool.submit(() -> onAccept.accept(socket));
                } catch (IOException e) {
                    if (!serverSocket.isClosed()) {
                        e.printStackTrace();
                    }
                    break;
                }
            }
        }, "tcp-accept-loop-" + port);
        acceptThread.setDaemon(true);
        acceptThread.start();
    }

    public int getPort() {
        return serverSocket.getLocalPort();
    }

    @Override
    public void close() throws IOException {
        // Mata handlers pendentes e fecha a porta.
        acceptPool.shutdownNow();
        serverSocket.close();
    }
}
