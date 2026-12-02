
package tpf;

import java.nio.file.Path;

public class PubSubHubTestServer {

    public static void main(String[] args) throws Exception {

        // Diretório persistente partilhado pelo líder e pelo PubSubHub.
        Path dadosLider = Path.of("dados-lider")
                .toAbsolutePath()
                .normalize();

        ArquivoLider arquivoLider = new ArquivoLider(dadosLider);

        PubSubHub hub = new PubSubHub(
                Wire.PORTO,
                dadosLider,
                arquivoLider
        );

        // Carregar identidades antes de aceitar ligações.
        hub.carregarReplicas();

        // Gerar token temporário de teste.
        String token = hub.gerarToken();

        // Fechar os recursos do ArquivoLider quando a JVM terminar.
        Runtime.getRuntime().addShutdownHook(
                new Thread(arquivoLider::close)
        );

        hub.start();

        System.out.println("Servidor WebSocket iniciado.");
        System.out.println("Porta: " + Wire.PORTO);
        System.out.println("Token de teste: " + token);
        System.out.println(
                "Validade: "
                        + Wire.TOKEN_VALIDADE_MS / 1000
                        + " segundos"
        );

        Thread.currentThread().join();
    }
}
