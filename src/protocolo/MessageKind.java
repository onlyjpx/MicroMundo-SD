package protocolo;

/**
 * Separa explicitamente intenções (COMMAND) de notificações (EVENT).
 */
public enum MessageKind {
    // Quando eu mando uma ação/ordem (ex.: JOIN, SET_DIRECTION, ATTACK).
    COMMAND,

    // Quando eu notifico algo que aconteceu (ex.: WORLD_STATE, MAGE_JOINED).
    EVENT
}
