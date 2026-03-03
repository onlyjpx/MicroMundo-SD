package mago;

import java.util.Locale;
import java.util.Objects;
import java.util.Random;

public class MagoFactory {
    private static final Random RNG = new Random();

    /** Tipos padrão de mago para facilitar criação por configuração/string. */
    public enum TipoMago {
        BASICO(100),
        FORTE(150),
        FRACO(80),
        ALEATORIO(-1);

        final int energiaPadrao;

        TipoMago(int energiaPadrao) {
            this.energiaPadrao = energiaPadrao;
        }
    }

    public static Mago criarMagoBasico(String nome) {
        return new Mago(nome, 100);
    }

    public static Mago criarMagoForte(String nome) {
        return new Mago(nome, 150);
    }

    public static Mago criarMagoAleatorio() {
        String nome = "Mago" + (int)(Math.random() * 1000);
        int energia = 80 + (int)(Math.random() * 50);
        return new Mago(nome, energia);
    }

    /**
     * Cria um mago de um tipo conhecido, configurando NameService e nível de logs.
     * Aceita tipos como: "basico", "forte", "fraco", "aleatorio".
     */
    public static Mago criar(String tipo, String nome, String nsHost, int nsPort, boolean verbose) {
        Objects.requireNonNull(tipo, "tipo");
        Objects.requireNonNull(nome, "nome");
        return criar(parseTipo(tipo), nome, nsHost, nsPort, verbose);
    }

    public static Mago criar(TipoMago tipo, String nome, String nsHost, int nsPort, boolean verbose) {
        Objects.requireNonNull(tipo, "tipo");
        Objects.requireNonNull(nome, "nome");

        int energia;
        if (tipo == TipoMago.ALEATORIO) {
            energia = 80 + RNG.nextInt(71); // 80..150
        } else {
            energia = tipo.energiaPadrao;
        }

        return new Mago(nome, energia, nsHost, nsPort, verbose);
    }

    public static TipoMago parseTipo(String tipo) {
        String t = tipo.trim().toUpperCase(Locale.ROOT);
        return switch (t) {
            case "BASICO", "BASIC" -> TipoMago.BASICO;
            case "FORTE", "STRONG" -> TipoMago.FORTE;
            case "FRACO", "WEAK" -> TipoMago.FRACO;
            case "ALEATORIO", "RANDOM" -> TipoMago.ALEATORIO;
            default -> throw new IllegalArgumentException("Tipo de mago desconhecido: " + tipo);
        };
    }
}
