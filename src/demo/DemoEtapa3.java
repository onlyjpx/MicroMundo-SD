package demo;

import mago.Mago;
import mago.MagoFactory;
import nameservice.NameService;
import nameservice.NameServiceClient;
import servidor.ServidorMundo;

import java.time.Duration;

/**
 * Demonstração completa da Etapa 3 em um único JVM:
 * - Sobe NameService
 * - Sobe ServidorMundo (registra no NameService)
 * - Inicia alguns Magos (threads) que enviam COMMANDs e recebem EVENTs
 */
public final class DemoEtapa3 {

    private DemoEtapa3() {
    }

    public static void main(String[] args) throws Exception {
        // Demo interativa por padrão.
        runInteractive(3);
    }

    public static void run(int qtdMagos, long duracaoMs) throws Exception {
        Thread ns = new Thread(() -> {
            try {
                new NameService().start(NameService.PORT);
            } catch (Exception e) {
                e.printStackTrace();
            }
        }, "demo-ns");
        ns.setDaemon(true);
        ns.start();

        // pequena folga para subir o NameService
        Thread.sleep(300);

        Thread mundo = new Thread(() -> {
            try {
                new ServidorMundo().start(ServidorMundo.DEFAULT_PORT, "localhost", NameService.PORT);
            } catch (Exception e) {
                e.printStackTrace();
            }
        }, "demo-mundo");
        mundo.setDaemon(true);
        mundo.start();

        // Espera o Mundo registrar no NameService antes de iniciar Magos.
        waitForMundo(Duration.ofSeconds(5));

        for (int i = 1; i <= qtdMagos; i++) {
            new Mago("Mago" + i, 100).start();
        }

        Thread.sleep(duracaoMs);
        System.out.println("[DEMO] Encerrando demonstração (fim do tempo).\n");
    }

    /**
     * Demo com interação do usuário via console.
     * O usuário pode escolher ver ticks ou enviar ataques.
     */
    public static void runInteractive(int qtdMagos) throws Exception {
        Thread ns = new Thread(() -> {
            try {
                new NameService().start(NameService.PORT);
            } catch (Exception e) {
                e.printStackTrace();
            }
        }, "demo-ns");
        ns.setDaemon(true);
        ns.start();

        Thread.sleep(300);

        Thread mundo = new Thread(() -> {
            try {
                new ServidorMundo().start(ServidorMundo.DEFAULT_PORT, "localhost", NameService.PORT);
            } catch (Exception e) {
                e.printStackTrace();
            }
        }, "demo-mundo");
        mundo.setDaemon(true);
        mundo.start();

        // Espera o Mundo registrar no NameService antes de iniciar Magos.
        waitForMundo(java.time.Duration.ofSeconds(5));

        for (int i = 1; i <= qtdMagos; i++) {
            // Obrigatório usar Factory: facilita criar tipos diferentes de mago (energias diferentes).
            // Na demo interativa, evita poluir o prompt com logs de WORLD_STATE dos magos.
            MagoFactory.TipoMago tipo = switch (i % 3) {
                case 1 -> MagoFactory.TipoMago.BASICO;
                case 2 -> MagoFactory.TipoMago.FORTE;
                default -> MagoFactory.TipoMago.ALEATORIO;
            };

            Mago m = MagoFactory.criar(tipo, "Mago" + i, "localhost", NameServiceClient.DEFAULT_PORT, false);
            m.start();
        }

        // Cliente do usuário (console) conecta no Mundo e permite interação.
        // Quando o usuário sair (`quit`), encerramos o processo para evitar ficar com threads rodando.
        new ConsoleUsuarioEtapa3("localhost", NameService.PORT).start();
        System.exit(0);
    }

    private static void waitForMundo(Duration timeout) throws Exception {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            try {
                new NameServiceClient("localhost", NameService.PORT)
                        .resolve(ServidorMundo.SERVICE_NAME, Duration.ofMillis(500));
                return;
            } catch (Exception ignored) {
                Thread.sleep(100);
            }
        }
        System.out.println("[DEMO] Aviso: Mundo ainda não registrado no NameService (Magos podem demorar a conectar). ");
    }
}
