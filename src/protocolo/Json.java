package protocolo;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

/**
 * Ponto único para serialização/desserialização JSON.
 */
public final class Json {
    // Gson global: eu uso o mesmo objeto em todo lugar pra serializar/desserializar.
    public static final Gson GSON = new GsonBuilder()
            .serializeNulls()
            .create();

    private Json() {
        // Classe utilitária: não faz sentido instanciar.
    }
}
