package mago;

public class TesteMagos {
    public static void main(String[] args) {

        // cria 2 magos com o Factory
        Mago m1 = MagoFactory.criarMagoBasico("Merlin");
        Mago m2 = MagoFactory.criarMagoAleatorio();

        // Mago já é Thread.
        m1.start();
        m2.start();
    }
}
