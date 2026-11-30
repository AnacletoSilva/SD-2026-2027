package tpf;

public class PubSubHubTestServer {


    public static void main(String[] args) throws InterruptedException {

        PubSubHub hub = new PubSubHub(Wire.PORTO);

        hub.start();

        String token = hub.gerarToken();

        System.out.println("Servidor WebSocket iniciado.");
        System.out.println("Porta: " + Wire.PORTO);
        System.out.println("Token de teste: " + token);
        System.out.println(
                "Validade: " + Wire.TOKEN_VALIDADE_MS / 1000 + " segundos"
        );

        Thread.currentThread().join();
    }

}