public class Main {
    public static void main(String[] args) throws Exception {
        // Runner para facilitar a demonstração da Etapa 3.
        // Comandos:
        // - demo
        // - ns
        // - console [nsHost] [nsPort]
        // - mundo [porta] [nsHost] [nsPort]
        // - mago [nome] [energia] [nsHost] [nsPort]

        String cmd = (args.length == 0) ? "demo" : args[0];

        switch (cmd) {
            case "demo" -> demo.DemoEtapa3.main(new String[0]);
            case "ns" -> nameservice.NameService.main(new String[0]);
            case "console" -> {
                String[] rest = slice(args, 1);
                demo.ConsoleUsuarioEtapa3.main(rest);
            }
            case "mundo" -> {
                String[] rest = slice(args, 1);
                servidor.ServidorMundo.main(rest);
            }
            case "mago" -> {
                String[] rest = slice(args, 1);
                mago.Mago.main(rest);
            }
            default -> {
                System.out.println("Uso: java Main [demo|ns|console|mundo|mago]");
            }
        }
    }

    private static String[] slice(String[] a, int from) {
        if (a.length <= from) {
            return new String[0];
        }
        String[] r = new String[a.length - from];
        System.arraycopy(a, from, r, 0, r.length);
        return r;
    }
}