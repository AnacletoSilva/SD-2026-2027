
package tpf.replica;

import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.GeneralSecurityException;
import java.util.Base64;
import java.util.concurrent.CountDownLatch;
import java.io.IOException;
import java.io.UncheckedIOException;


public final class ReplicaConnection extends WebSocketClient {

    private final ReplicaIdentity identity;
    private final String token;
    private final Path registrationFile;
    private final CountDownLatch closed = new CountDownLatch(1);
    private final HeartbeatPublisher heartbeatPublisher;
    private final ReplicaStorage storage;

    private volatile boolean authenticated = false;



    public ReplicaConnection(
            URI serverUri,
            ReplicaIdentity identity,
            String token,
            Path dataDirectory
    ) {
        super(serverUri);

        this.identity = identity;
        this.token = token;
        this.registrationFile = dataDirectory.resolve("registered.flag");

        try {
            this.storage = new ReplicaStorage(dataDirectory);
        } catch (IOException e) {
            throw new IllegalStateException(
                    "Não foi possível inicializar o armazenamento da réplica.",
                    e
            );
        }

        this.heartbeatPublisher = new HeartbeatPublisher(
                this,
                () -> {
                    try {
                        return storage.getEspacoUsadoBytes();
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                },
                8L * 1024 * 1024
        );


    }



    @Override
    public void onOpen(ServerHandshake handshake) {
        System.out.println("Ligação WebSocket estabelecida.");

        boolean registered = Files.exists(registrationFile);

        if (registered) {
            send("OLA;" + identity.getId());
        } else {
            if (token == null || token.isBlank()) {
                System.err.println(
                        "Primeiro registo exige um token do líder."
                );
                close();
                return;
            }

            send(
                    "OLA;"
                            + identity.getId()
                            + ";"
                            + identity.getPublicKeyBase64()
                            + ";"
                            + token
            );
        }
    }

    @Override
    public void onMessage(String message) {
        if (message == null || message.isBlank()) {
            return;
        }

        String[] parts = message.split(";", 3);

        switch (parts[0]) {
            case "DESAFIO" -> processarDesafio(parts);

            case "PROVA_VALIDA" -> processarAutenticacao(parts);

            case "SUB_OK" -> {
                if (parts.length == 2) {
                    System.out.println(
                            "Subscrição confirmada: " + parts[1]
                    );
                }
            }

            case "MSG" -> processarMensagemHub(parts);

            case "ERRO" -> {
                System.err.println(
                        "Erro comunicado pelo líder: "
                                + (parts.length > 1 ? parts[1] : "desconhecido")
                );
                close();
            }

            default -> System.out.println(
                    "Mensagem recebida do Hub: " + message
            );
        }
    }

    private void processarDesafio(String[] parts) {
        if (parts.length != 2) {
            System.err.println("Formato DESAFIO inválido.");
            close();
            return;
        }

        try {
            String assinatura = identity.assinarDesafio(parts[1]);

            send(
                    "PROVA;"
                            + identity.getId()
                            + ";"
                            + assinatura
            );

        } catch (GeneralSecurityException e) {
            System.err.println(
                    "Não foi possível assinar o desafio: " + e.getMessage()
            );
            close();
        }
    }

    private void processarAutenticacao(String[] parts) {
        if (parts.length != 2 || !identity.getId().equals(parts[1])) {
            System.err.println("Confirmação de autenticação inválida.");
            close();
            return;
        }

        try {
            guardarRegisto();
            authenticated = true;

            System.out.println(
                    "Réplica autenticada: " + identity.getId()
            );

            send("SUB;tpf-r-" + identity.getId());
            send("SUB;tpf-ctl");
            heartbeatPublisher.iniciar();

        } catch (IOException e) {
            System.err.println(
                    "Erro ao guardar estado de registo: " + e.getMessage()
            );
            close();
        }
    }

    private void guardarRegisto() throws IOException {
        Files.createDirectories(registrationFile.getParent());

        Path temporary = Files.createTempFile(
                registrationFile.getParent(),
                "registered-",
                ".tmp"
        );

        try {
            Files.writeString(
                    temporary,
                    identity.getId(),
                    StandardCharsets.UTF_8
            );

            try {
                Files.move(
                        temporary,
                        registrationFile,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING
                );
            } catch (java.nio.file.AtomicMoveNotSupportedException e) {
                Files.move(
                        temporary,
                        registrationFile,
                        StandardCopyOption.REPLACE_EXISTING
                );
            }
        } finally {
            Files.deleteIfExists(temporary);
        }
    }


    private void processarMensagemHub(String[] parts) {

        if (parts.length < 3) {
            System.err.println("Mensagem MSG inválida.");
            return;
        }

        String topic = parts[1];
        String payload = parts[2];

        if (!authenticated) {
            System.err.println("Mensagem recebida antes da autenticação.");
            return;
        }

        if (!topic.equals("tpf-r-" + identity.getId())
                && !topic.equals("tpf-ctl")) {
            System.err.println("Mensagem recebida num tópico não autorizado.");
            return;
        }

        if (topic.equals("tpf-r-" + identity.getId())
                && payload.equals("STORE")) {
            System.err.println(
                    "STORE incompleto: o payload foi truncado."
            );
            return;
        }

        if (topic.equals("tpf-r-" + identity.getId())
                && payload.startsWith("STORE;")) {
            processarStore(payload);
            return;
        }

        System.out.println(
                "Mensagem recebida no tópico " + topic + ": " + payload
        );
    }


    private void processarStore(String payload) {

        try {
            String chunkId = storage.armazenar(payload);

            System.out.println(
                    "Chunk armazenado com sucesso: " + chunkId
            );

            publicarParaLider(
                    "ACK;" + chunkId + ";" + chunkId
            );

            System.out.println(
                    "ACK enviado ao líder para o chunk " + chunkId
            );

        } catch (IllegalArgumentException | IOException e) {
            System.err.println(
                    "STORE rejeitado: " + e.getMessage()
            );
        }
    }


    public void publicarParaLider(String payload) {
        if (!authenticated || !isOpen()) {
            throw new IllegalStateException(
                    "A réplica não está autenticada ou ligada."
            );
        }

        if (payload == null || payload.isBlank()) {
            throw new IllegalArgumentException(
                    "Payload não pode ser vazio."
            );
        }

        send("PUB;tpf-lider;" + payload);
    }

    public boolean isAuthenticated() {
        return authenticated;
    }

    @Override
    public void onClose(
            int code,
            String reason,
            boolean remote
    ) {
        authenticated = false;

        System.out.println(
                "Ligação encerrada. Código: " + code
                        + "; motivo: " + reason
        );

        heartbeatPublisher.close();
        closed.countDown();
    }

    @Override
    public void onError(Exception ex) {
        System.err.println(
                "Erro WebSocket: " + ex.getMessage()
        );
    }

    public void awaitClose() throws InterruptedException {
        closed.await();
    }
}
