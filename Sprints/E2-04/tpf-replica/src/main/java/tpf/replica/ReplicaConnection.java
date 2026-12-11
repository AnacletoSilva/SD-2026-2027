package tpf.replica;

import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import tpf.WireProtocol;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;

public final class ReplicaConnection extends WebSocketClient {

    private final ReplicaIdentity identity;
    private final String token;
    private final Path registrationFile;
    private final CountDownLatch closed = new CountDownLatch(1);
    private final HeartbeatPublisher heartbeatPublisher;
    private final ReplicaStorage storage;
    private final ReplicaEventLogger eventLogger;

    private volatile boolean authenticated = false;

    public ReplicaConnection(
            URI serverUri,
            ReplicaIdentity identity,
            String token,
            Path dataDirectory,
            long quotaBytes,
            ReplicaEventLogger eventLogger
    ) {
        super(serverUri);
        this.eventLogger = eventLogger;

        this.identity = identity;
        this.token = token;
        this.registrationFile = dataDirectory.resolve("registered.flag");

        try {
            this.storage = new ReplicaStorage(dataDirectory, quotaBytes);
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
                quotaBytes,
                this::getVersaoManifesto
        );
    }

    public String getReplicaId() {
        return identity.getId();
    }

    public int getVersaoManifesto() {
        try {
            return storage.getVersaoManifesto();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void registarEvento(String evento) {
        try {
            eventLogger.registar(evento);
        } catch (IOException e) {
            System.err.println(
                    "Não foi possível registar o evento "
                            + evento + ": " + e.getMessage()
            );
        }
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

            registarEvento("LIGADO");

            System.out.println(
                    "Réplica autenticada: " + identity.getId()
            );

            send("SUB;tpf-r-" + identity.getId());
            send("SUB;tpf-ctl");

            publicarInventario();

            heartbeatPublisher.iniciar();

        } catch (IOException e) {
            System.err.println(
                    "Erro ao guardar estado de registo: " + e.getMessage()
            );
            close();
        }
    }

    private void publicarInventario() throws IOException {
        publicarInventarioComPedido("auto-" + UUID.randomUUID());
    }

    private void publicarInventarioComPedido(String pedido) throws IOException {
        var chunks = List.copyOf(storage.listarChunks());

        WireProtocol.Inventario inventario = new WireProtocol.Inventario(
                identity.getId(),
                pedido,
                chunks
        );

        publicarParaLider(inventario.encode());

        System.out.println(
                "Inventário enviado (" + pedido + "): " + chunks.size() + " chunks."
        );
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

        if (topic.equals("tpf-ctl")
                && (payload.equals("MANIFESTO?") || payload.startsWith("MANIFESTO?;"))) {
            processarManifestoQuestion(payload);
            return;
        }

        if (topic.equals("tpf-r-" + identity.getId())
                && (payload.equals("INVENTARIO?") || payload.startsWith("INVENTARIO?;"))) {
            processarInventarioQuestion(payload);
            return;
        }

        if (topic.equals("tpf-r-" + identity.getId())
                && (payload.equals("POSSE?") || payload.startsWith("POSSE?;"))) {
            processarPosseQuestion(payload);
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

        if (topic.equals("tpf-r-" + identity.getId())
                && (payload.equals("FETCH") || payload.startsWith("FETCH;"))) {
            processarFetch(payload);
            return;
        }

        if (topic.equals("tpf-r-" + identity.getId())
                && (payload.equals("DELETE") || payload.startsWith("DELETE;"))) {
            processarDelete(payload);
            return;
        }

        System.out.println(
                "Mensagem recebida no tópico " + topic + ": " + payload
        );
    }

    private void processarPosseQuestion(String payload) {
        String[] partes = payload.split(";", -1);
        if (!"POSSE?".equals(partes[0])) {
            return;
        }

        final String pedido;
        final String chunkId;
        final long inicio;
        final int comprimento;

        if (partes.length == 5) {
            pedido = partes[1];
            chunkId = partes[2];
            inicio = parseLongEstrito(partes[3]);
            comprimento = parseIntEstrito(partes[4]);
        } else if (partes.length == 6) {
            if (!identity.getId().equals(partes[1])) {
                System.err.println("POSSE? ignorado: replicaId divergente.");
                return;
            }
            pedido = partes[2];
            chunkId = partes[3];
            inicio = parseLongEstrito(partes[4]);
            comprimento = parseIntEstrito(partes[5]);
        } else {
            System.err.println("Formato POSSE? inválido.");
            return;
        }

        if (pedido.isBlank() || pedido.contains(";")) {
            System.err.println("Pedido POSSE? inválido.");
            return;
        }

        if (!chunkId.matches("[0-9a-f]{64}")) {
            System.err.println("chunkId POSSE? inválido.");
            return;
        }

        if (inicio < 0 || comprimento <= 0) {
            System.err.println(
                    "Intervalo POSSE? inválido (inicio=" + inicio
                            + ", comprimento=" + comprimento + ")."
            );
            return;
        }

        Path chunksDirectory = storage.getChunksDirectory();
        Path bin = chunksDirectory.resolve(chunkId + ".bin");
        Path hdr = chunksDirectory.resolve(chunkId + ".hdr");

        if (!Files.isRegularFile(bin) || !Files.isRegularFile(hdr)) {
            return;
        }

        try {
            long tamanhoFicheiro = Files.size(bin);
            if (inicio > tamanhoFicheiro || comprimento > tamanhoFicheiro - inicio) {
                System.err.println(
                        "POSSE? fora dos limites do chunk " + chunkId
                                + ": inicio=" + inicio
                                + ", comprimento=" + comprimento
                                + ", tamanho=" + tamanhoFicheiro
                );
                return;
            }

            String[] header = Files.readString(
                    hdr,
                    StandardCharsets.US_ASCII
            ).trim().split(";", -1);

            if (header.length != 3 || header[2].isBlank()) {
                System.err.println("Cabeçalho inválido no chunk " + chunkId);
                return;
            }

            byte[] nonceBytes = Base64.getDecoder().decode(header[2]);
            byte[] intervalo = lerIntervaloBin(bin, inicio, comprimento);
            String hashHex = WireProtocol.calcularSha256Hex(nonceBytes, intervalo);

            WireProtocol.Posse resposta = new WireProtocol.Posse(
                    identity.getId(),
                    pedido,
                    chunkId,
                    inicio,
                    comprimento,
                    hashHex
            );

            publicarParaLider(resposta.encode());
        } catch (IOException | IllegalArgumentException | IllegalStateException e) {
            System.err.println(
                    "Não foi possível responder a POSSE? ("
                            + pedido + "): " + e.getMessage()
            );
        }
    }

    private static byte[] lerIntervaloBin(
            Path bin,
            long inicio,
            int comprimento
    ) throws IOException {
        byte[] buffer = new byte[comprimento];
        ByteBuffer byteBuffer = ByteBuffer.wrap(buffer);

        try (SeekableByteChannel channel = Files.newByteChannel(
                bin,
                StandardOpenOption.READ
        )) {
            if (inicio > channel.size() || comprimento > channel.size() - inicio) {
                throw new IllegalArgumentException("Intervalo excede o tamanho do ficheiro.");
            }
            channel.position(inicio);
            while (byteBuffer.hasRemaining()) {
                int lidos = channel.read(byteBuffer);
                if (lidos < 0) {
                    throw new IOException("Fim inesperado do ficheiro ao ler intervalo.");
                }
            }
        }

        return buffer;
    }

    private static long parseLongEstrito(String valor) {
        if (valor == null || valor.isBlank()) {
            throw new IllegalArgumentException("Valor long vazio.");
        }
        return Long.parseLong(valor);
    }

    private static int parseIntEstrito(String valor) {
        if (valor == null || valor.isBlank()) {
            throw new IllegalArgumentException("Valor int vazio.");
        }
        return Integer.parseInt(valor);
    }

    private void processarInventarioQuestion(String payload) {
        final WireProtocol.InventarioQuestion question;
        try {
            question = WireProtocol.InventarioQuestion.decode(payload);
        } catch (IllegalArgumentException e) {
            System.err.println("Formato INVENTARIO? inválido: " + e.getMessage());
            return;
        }

        try {
            publicarInventarioComPedido(question.pedido());
        } catch (IOException | RuntimeException e) {
            System.err.println(
                    "Não foi possível responder a INVENTARIO? ("
                            + question.pedido() + "): " + e.getMessage()
            );
        }
    }

    private void processarManifestoQuestion(String payload) {
        final WireProtocol.ManifestoQuestion question;
        try {
            question = WireProtocol.ManifestoQuestion.decode(payload);
        } catch (IllegalArgumentException e) {
            System.err.println("Formato MANIFESTO? inválido: " + e.getMessage());
            return;
        }

        Path manifestoFile = storage.getManifestoFile();
        if (!Files.isRegularFile(manifestoFile)) {
            return;
        }

        try {
            String manifestoCodificado = Files.readString(
                    manifestoFile,
                    StandardCharsets.UTF_8
            ).trim();

            if (manifestoCodificado.isEmpty()) {
                return;
            }

            WireProtocol.Manifesto.decode(manifestoCodificado);
            publicarParaLider(manifestoCodificado);

            System.out.println(
                    "Manifesto enviado ao líder para o pedido " + question.pedido()
            );
        } catch (IOException | IllegalArgumentException e) {
            System.err.println(
                    "Não foi possível responder a MANIFESTO? ("
                            + question.pedido() + "): " + e.getMessage()
            );
        }
    }

    private void processarDelete(String payload) {
        try {
            WireProtocol.Delete msg = WireProtocol.Delete.decode(payload);
            boolean removido = storage.remover(msg.chunkId());

            if (removido) {
                registarEvento("REMOVIDO;" + msg.chunkId());
                System.out.println("Chunk removido: " + msg.chunkId());
            } else {
                System.err.println("DELETE ignorado: chunk inexistente " + msg.chunkId());
            }
        } catch (IllegalArgumentException | IOException e) {
            String mensagemErro = e.getMessage() == null
                    ? "Erro desconhecido"
                    : e.getMessage();
            registarEvento("ERRO " + mensagemErro);
            System.err.println("DELETE rejeitado: " + mensagemErro);
        }
    }

    private void processarFetch(String payload) {
        final WireProtocol.Fetch fetch;
        try {
            fetch = WireProtocol.Fetch.decode(payload);
        } catch (IllegalArgumentException e) {
            System.err.println("Formato FETCH inválido: " + e.getMessage());
            return;
        }

        String pedido = fetch.pedido();
        String chunkId = fetch.chunkId();
        Path chunksDirectory = storage.getChunksDirectory();
        Path bin = chunksDirectory.resolve(chunkId + ".bin");
        Path hdr = chunksDirectory.resolve(chunkId + ".hdr");

        if (!Files.isRegularFile(bin) || !Files.isRegularFile(hdr)) {
            return;
        }

        try {
            byte[] dados = Files.readAllBytes(bin);
            String[] header = Files.readString(
                    hdr,
                    StandardCharsets.US_ASCII
            ).trim().split(";", -1);

            if (header.length != 3) {
                System.err.println("Cabeçalho inválido no chunk " + chunkId);
                return;
            }

            int versaoChave = Integer.parseInt(header[0]);
            byte[] salt = Base64.getDecoder().decode(header[1]);
            byte[] nonce = Base64.getDecoder().decode(header[2]);

            WireProtocol.Data dataMsg = new WireProtocol.Data(
                    identity.getId(),
                    pedido,
                    chunkId,
                    versaoChave,
                    salt,
                    nonce,
                    dados
            );

            publicarParaLider(dataMsg.encode());
        } catch (IOException | RuntimeException e) {
            System.err.println(
                    "Não foi possível responder ao FETCH do chunk "
                            + chunkId + ": "
                            + e.getMessage()
            );
        }
    }

    private void processarStore(String payload) {

        try {
            String chunkId = storage.armazenar(payload);

            registarEvento("STORE " + chunkId);

            System.out.println(
                    "Chunk armazenado com sucesso: " + chunkId
            );

            publicarParaLider(
                    "ACK;" + identity.getId() + ";" + chunkId + ";" + chunkId
            );

            System.out.println(
                    "ACK enviado ao líder para o chunk " + chunkId
            );

        } catch (IllegalArgumentException | IOException e) {

            String mensagemErro = e.getMessage() == null
                    ? "Erro desconhecido"
                    : e.getMessage();

            if (mensagemErro.startsWith("QUOTA:")) {
                registarEvento("QUOTA");
            } else {
                registarEvento("ERRO " + mensagemErro);
            }

            System.err.println(
                    "STORE rejeitado: " + mensagemErro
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
        boolean estavaAutenticada = authenticated;
        authenticated = false;

        if (estavaAutenticada) {
            registarEvento("DESLIGADO");
        }

        System.out.println(
                "Ligação encerrada. Código: " + code
                        + "; motivo: " + reason
        );

        heartbeatPublisher.close();
        closed.countDown();
    }

    @Override
    public void onError(Exception ex) {
        registarEvento(
                "ERRO WebSocket: "
                        + (ex.getMessage() == null
                        ? "erro desconhecido"
                        : ex.getMessage())
        );

        System.err.println(
                "Erro WebSocket: " + ex.getMessage()
        );

        authenticated = false;
        heartbeatPublisher.close();
        closed.countDown();
    }

    public void awaitClose() throws InterruptedException {
        closed.await();
    }
}