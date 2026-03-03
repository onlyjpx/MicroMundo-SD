package protocolo;

import com.google.gson.JsonObject;

import java.util.Map;
import java.util.UUID;

/**
 * Mensagem trocada por sockets TCP usando JSON (1 linha = 1 mensagem).
 */
public class Message {

    /** Identificador único da mensagem (útil para rastrear fluxo). */
    public String id;

    /** COMMAND (intenção) ou EVENT (notificação). */
    public MessageKind kind;

    /** Nome do tipo de mensagem (ex.: WORLD_JOIN, MAGE_SET_DIRECTION, WORLD_STATE...). */
    public String name;

    /** Quem enviou (nome lógico do processo). */
    public String sender;

    /** Destino lógico (opcional). */
    public String target;

    /** Timestamp UTC em millis. */
    public long timestamp;

    public long lamportTimestamp;

    /** Relógio vetorial (Vector Clock): mapa processo -> contador. */
    public Map<String, Long> vectorTimestamp;

    /** Corpo da mensagem, flexível, mas sempre JSON. */
    public JsonObject payload;

    public static Message command(String name, String sender) {
        // Atalho: cria uma Message com kind=COMMAND.
        Message m = base(MessageKind.COMMAND, name, sender);
        return m;
    }

    public static Message event(String name, String sender) {
        // Atalho: cria uma Message com kind=EVENT.
        Message m = base(MessageKind.EVENT, name, sender);
        return m;
    }

    private static Message base(MessageKind kind, String name, String sender) {
        // Método central: eu inicializo os campos comuns de toda mensagem.
        Message m = new Message();

        // id único pra rastrear/debugar.
        m.id = UUID.randomUUID().toString();
        m.kind = kind;
        m.name = name;
        m.sender = sender;

        // Momento em que a mensagem foi criada.
        m.timestamp = System.currentTimeMillis();
        // Relógio lógico (Lamport) é preenchido no envio pelo processo.
        m.lamportTimestamp = 0L;

        // Relógio vetorial é preenchido no envio pelo processo.
        m.vectorTimestamp = null;

        // Payload começa vazio e eu preencho com addProperty/add(...).
        m.payload = new JsonObject();
        return m;
    }
}
