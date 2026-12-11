package tpf;

import java.util.Objects;
import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.Set;
import java.util.function.BiConsumer;

public final class PubSubHub extends WebSocketServer {

    private final ArquivoLider arquivoLider;

    private static final long TOKEN_CLEANUP_INTERVAL_MS = 60_000;

    private final ScheduledExecutorService tokenCleaner =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread thread = new Thread(r, "pubsub-token-cleaner");
                thread.setDaemon(true);
                return thread;
            });

    // Tokens temporários de primeiro registo.
    private final ConcurrentMap<String, TokenEntry> tokens =
            new ConcurrentHashMap<>();

    // Ficheiro persistente de identidades das réplicas.
    private final Path replicasFile;

    // ID da réplica -> chave pública Base64.
    private final ConcurrentMap<String, String> replicas =
            new ConcurrentHashMap<>();

    // Coordena alterações ao registo de réplicas.
    private final Object registrationLock = new Object();

    // Indica se o ficheiro foi carregado com sucesso.
    private volatile boolean replicasLoaded = false;

    // Sessões associadas às ligações WebSocket.
    private final ConcurrentMap<WebSocket, ClientSession> sessions =
            new ConcurrentHashMap<>();

    // Tópico -> ligações WebSocket subscritas.
    private final ConcurrentMap<String, Set<WebSocket>> subscricoes =
            new ConcurrentHashMap<>();

    // Callback que entrega mensagens das réplicas ao líder.
    private volatile BiConsumer<String, String> leaderMessageHandler;

    private final SecureRandom secureRandom = new SecureRandom();

    public void setLeaderMessageHandler(
            BiConsumer<String, String> handler
    ) {
        this.leaderMessageHandler = Objects.requireNonNull(handler);
    }

    // Estados possíveis de uma ligação.
    private enum ConnectionState {
        NOVA,
        OLA_EM_CURSO,
        DESAFIADA,
        PROVA_EM_CURSO,
        AUTENTICADA,
        REVOGADA
    }

    // Estado individual de cada cliente ligado.
    private static class ClientSession {

        private final AtomicReference<ConnectionState> state =
                new AtomicReference<>(ConnectionState.NOVA);

        private volatile String replicaId;

        private String candidateReplicaId;
        private String candidatePublicKey;
        private PublicKey candidatePublicKeyObject;

        private String registeredPublicKeyB64;
        private PublicKey registeredPublicKey;

        private String pendingToken;
        private TokenEntry pendingTokenEntry;

        private String nonceB64;

        private boolean knownReplica;
    }

    private static class TokenEntry {

        private final long expiresAt;

        private TokenEntry(long expiresAt) {
            this.expiresAt = expiresAt;
        }

        private boolean isExpired() {
            return System.currentTimeMillis() >= expiresAt;
        }
    }

    public PubSubHub(int port, Path diretorioDados, ArquivoLider arquivoLider) {
        super(new InetSocketAddress(port));

        Path dataDirectory = diretorioDados
                .toAbsolutePath()
                .normalize();

        this.replicasFile = dataDirectory.resolve("replicas.txt");
        this.arquivoLider = java.util.Objects.requireNonNull(arquivoLider);

        tokenCleaner.scheduleAtFixedRate(
                this::limparTokensExpirados,
                TOKEN_CLEANUP_INTERVAL_MS,
                TOKEN_CLEANUP_INTERVAL_MS,
                TimeUnit.MILLISECONDS
        );
    }

    // ---------------------------------------------------------
    // Gestão de tokens
    // ---------------------------------------------------------

    public String gerarToken() {
        while (true) {
            byte[] randomBytes = new byte[32];
            secureRandom.nextBytes(randomBytes);

            String token = Base64.getUrlEncoder()
                    .withoutPadding()
                    .encodeToString(randomBytes);

            TokenEntry entry = new TokenEntry(
                    System.currentTimeMillis() + Wire.TOKEN_VALIDADE_MS
            );

            if (tokens.putIfAbsent(token, entry) == null) {
                return token;
            }
        }
    }

    private boolean consumirToken(String token, TokenEntry expectedEntry) {

        if (token == null || token.isBlank() || expectedEntry == null) {
            return false;
        }

        if (expectedEntry.isExpired()) {
            tokens.remove(token, expectedEntry);
            return false;
        }

        return tokens.remove(token, expectedEntry);
    }

    private void limparTokensExpirados() {
        long now = System.currentTimeMillis();

        tokens.entrySet().removeIf(
                entry -> entry.getValue().expiresAt <= now
        );
    }

    // ---------------------------------------------------------
    // Carregamento de réplicas
    // ---------------------------------------------------------

    public void carregarReplicas() throws IOException {

        synchronized (registrationLock) {


            if (replicasLoaded) {
                throw new IllegalStateException(
                        "As réplicas já foram carregadas."
                );
            }

            Path parent = replicasFile.getParent();

            if (parent != null) {
                Files.createDirectories(parent);
            }

            // Primeira execução: criar ficheiro vazio.
            if (Files.notExists(replicasFile)) {
                try {
                    Files.createFile(replicasFile);
                } catch (java.nio.file.FileAlreadyExistsException ignored) {
                    // O ficheiro poderá ter sido criado entretanto.
                }
            }

            Map<String, String> loaded = new TreeMap<>();

            List<String> lines = Files.readAllLines(
                    replicasFile,
                    StandardCharsets.UTF_8
            );

            int lineNumber = 0;

            for (String line : lines) {

                lineNumber++;

                String[] parts = line.split(";", -1);

                if (parts.length != 2) {
                    throw invalidReplicaFile(lineNumber);
                }

                String id = parts[0];
                String publicKeyB64 = parts[1];

                if (!id.matches("[A-Za-z0-9_-]{1,64}")) {
                    throw invalidReplicaFile(lineNumber);
                }

                try {
                    validarChavePublica(publicKeyB64);
                } catch (GeneralSecurityException
                         | IllegalArgumentException e) {
                    throw invalidReplicaFile(lineNumber);
                }

                if (loaded.putIfAbsent(id, publicKeyB64) != null) {
                    throw invalidReplicaFile(lineNumber);
                }
            }

            // Só atualizar o mapa depois de validar todas as linhas.
            replicas.clear();
            replicas.putAll(loaded);

            replicasLoaded = true;

            System.out.println(
                    "Réplicas carregadas: " + replicas.size()
            );
        }


    }

    private IOException invalidReplicaFile(int lineNumber) {
        return new IOException(
                "Ficheiro replicas.txt inválido na linha "
                        + lineNumber + "."
        );
    }

    private PublicKey validarChavePublica(String publicKeyB64)
            throws GeneralSecurityException {

        byte[] keyBytes = Base64.getDecoder().decode(publicKeyB64);

        X509EncodedKeySpec keySpec =
                new X509EncodedKeySpec(keyBytes);

        KeyFactory keyFactory =
                KeyFactory.getInstance("Ed25519");

        PublicKey publicKey =
                keyFactory.generatePublic(keySpec);

        String algorithm = publicKey.getAlgorithm();

        if (!"EdDSA".equalsIgnoreCase(algorithm)
                && !"Ed25519".equalsIgnoreCase(algorithm)) {
            throw new GeneralSecurityException(
                    "A chave não é Ed25519."
            );
        }

        return publicKey;
    }

    public int getReplicasRegistadas() {
        return replicas.size();
    }

    public boolean isReplicasLoaded() {
        return replicasLoaded;
    }

    // ---------------------------------------------------------
    // Persistência de réplicas
    // ---------------------------------------------------------

    private void persistReplica(
            String id,
            String publicKeyB64
    ) throws IOException {

        if (!Thread.holdsLock(registrationLock)) {
            throw new IllegalStateException(
                    "persistReplica deve ser chamada dentro de registrationLock."
            );
        }

        if (!replicasLoaded) {
            throw new IllegalStateException(
                    "As réplicas ainda não foram carregadas."
            );
        }

        if (id == null || !id.matches("[A-Za-z0-9_-]{1,64}")) {
            throw new IOException("ID de réplica inválido.");
        }

        try {
            validarChavePublica(publicKeyB64);
        } catch (GeneralSecurityException | IllegalArgumentException e) {
            throw new IOException("Chave pública inválida.", e);
        }

        Map<String, String> updated = new TreeMap<>(replicas);

        if (updated.containsKey(id)) {
            throw new IOException("Réplica já registada.");
        }

        updated.put(id, publicKeyB64);
        persistReplicas(updated);
    }

    /**
     * Persiste atomicamente o mapa completo de réplicas.
     * Deve ser chamado enquanto registrationLock está adquirido.
     */
    private void persistReplicas(Map<String, String> updated)
            throws IOException {

        if (!Thread.holdsLock(registrationLock)) {
            throw new IllegalStateException(
                    "persistReplicas deve ser chamada dentro de registrationLock."
            );
        }

        if (!replicasLoaded) {
            throw new IllegalStateException(
                    "As réplicas ainda não foram carregadas."
            );
        }

        Map<String, String> ordered = new TreeMap<>(updated);
        List<String> lines = new ArrayList<>();

        for (Map.Entry<String, String> entry : ordered.entrySet()) {
            String id = entry.getKey();
            String publicKeyB64 = entry.getValue();

            if (id == null || !id.matches("[A-Za-z0-9_-]{1,64}")) {
                throw new IOException("ID de réplica inválido no registo.");
            }

            try {
                validarChavePublica(publicKeyB64);
            } catch (GeneralSecurityException | IllegalArgumentException e) {
                throw new IOException("Chave pública inválida no registo.", e);
            }

            lines.add(id + ";" + publicKeyB64);
        }

        String content = String.join("\n", lines);

        if (!lines.isEmpty()) {
            content += "\n";
        }

        AtomicFileWriter.writeAtomically(
                replicasFile,
                content.getBytes(StandardCharsets.UTF_8)
        );
    }

    /**
     * Remove uma réplica do registo persistente e revoga todas as
     * ligações que já tenham a identidade dessa réplica associada.
     *
     * @return true se a réplica existia e foi removida; false se não existia.
     */
    public boolean removerReplica(String id) throws IOException {

        if (id == null || !id.matches("[A-Za-z0-9_-]{1,64}")) {
            throw new IllegalArgumentException("ID de réplica inválido.");
        }

        List<WebSocket> revokedConnections = new ArrayList<>();

        synchronized (registrationLock) {

            if (!replicasLoaded) {
                throw new IllegalStateException(
                        "As réplicas ainda não foram carregadas."
                );
            }

            String existingKey = replicas.get(id);
            if (existingKey == null) {
                return false;
            }

            // Preparar e persistir o novo registo antes de alterar a memória.
            Map<String, String> updated = new TreeMap<>(replicas);
            updated.remove(id);
            persistReplicas(updated);

            // A persistência teve sucesso: atualizar o mapa em memória.
            replicas.remove(id, existingKey);

            // Revogar todas as sessões associadas a esta identidade.
            sessions.forEach((conn, session) -> {
                if (!id.equals(session.replicaId)) {
                    return;
                }

                while (true) {
                    ConnectionState current = session.state.get();

                    if (current == ConnectionState.REVOGADA) {
                        revokedConnections.add(conn);
                        break;
                    }

                    if (current != ConnectionState.DESAFIADA
                            && current != ConnectionState.PROVA_EM_CURSO
                            && current != ConnectionState.AUTENTICADA) {
                        break;
                    }

                    if (session.state.compareAndSet(
                            current,
                            ConnectionState.REVOGADA)) {
                        revokedConnections.add(conn);
                        break;
                    }
                }
            });
        }

        // Limpar as subscrições fora de registrationLock.
        for (WebSocket conn : revokedConnections) {
            subscricoes.forEach((topic, subscribers) ->
                    subscricoes.computeIfPresent(topic, (key, current) -> {
                        current.remove(conn);
                        return current.isEmpty() ? null : current;
                    })
            );
        }

        // Fechar as ligações fora de registrationLock.
        for (WebSocket conn : revokedConnections) {
            try {
                conn.close();
            } catch (RuntimeException e) {
                System.err.println(
                        "Falha ao fechar ligação de réplica revogada."
                );
            }
        }

        return true;
    }

    // ---------------------------------------------------------
    // Receção de ligações WebSocket
    // ---------------------------------------------------------

    @Override
    public void onOpen(WebSocket conn, ClientHandshake handshake) {

        if (!replicasLoaded) {
            conn.close();
            return;
        }

        ClientSession session = new ClientSession();

        sessions.put(conn, session);

        System.out.println("Nova ligação WebSocket estabelecida.");
    }

    // ---------------------------------------------------------
    // Receção de mensagens
    // ---------------------------------------------------------

    @Override
    public void onMessage(WebSocket conn, String message) {

        ClientSession session = sessions.get(conn);

        if (session == null) {
            fail(conn, "Sessão inexistente.");
            return;
        }

        if (message == null) {
            fail(conn, "Mensagem vazia ou inválida.");
            return;
        }

        String[] parts = message.split(";", -1);

        if (parts.length == 0 || parts[0].isBlank()) {
            fail(conn, "Mensagem vazia ou inválida.");
            return;
        }

        switch (parts[0]) {
            case "OLA" -> handleOla(conn, session, parts);
            case "PROVA" -> handleProva(conn, session, parts);
            case "SUB" -> handleSub(conn, session, message);
            case "PUB" -> handlePub(conn, session, message);
            default -> fail(conn, "Mensagem desconhecida.");
        }
    }

    // ---------------------------------------------------------
    // Tratamento inicial do OLA
    // ---------------------------------------------------------

    private void handleOla(
            WebSocket conn,
            ClientSession session,
            String[] parts) {

        // Reservar a sessão para uma única operação OLA.
        if (!session.state.compareAndSet(
                ConnectionState.NOVA,
                ConnectionState.OLA_EM_CURSO)) {

            fail(conn, "OLA_FORA_DE_ORDEM");
            return;
        }

        if (parts.length != 2 && parts.length != 4) {
            fail(conn, "OLA_FORMATO_INVALIDO");
            return;
        }

        String id = parts[1];

        if (!id.matches("[A-Za-z0-9_-]{1,64}")) {
            fail(conn, "OLA_ID_INVALIDO");
            return;
        }

        String registeredKeyB64 = replicas.get(id);

        PublicKey registeredKey = null;
        PublicKey candidateKey = null;

        String candidatePublicKeyB64 = null;
        String token = null;
        TokenEntry tokenEntry = null;

        boolean knownReplica = registeredKeyB64 != null;

        try {
            if (knownReplica) {

                if (parts.length != 2) {
                    fail(conn, "AUTENTICACAO_INVALIDA");
                    return;
                }

                registeredKey = validarChavePublica(registeredKeyB64);

            } else {

                if (parts.length != 4) {
                    fail(conn, "AUTENTICACAO_INVALIDA");
                    return;
                }

                candidatePublicKeyB64 = parts[2];
                token = parts[3];

                candidateKey = validarChavePublica(candidatePublicKeyB64);

                tokenEntry = tokens.get(token);

                if (tokenEntry == null || tokenEntry.isExpired()) {
                    fail(conn, "AUTENTICACAO_INVALIDA");
                    return;
                }
            }

        } catch (GeneralSecurityException | IllegalArgumentException e) {
            fail(conn, "AUTENTICACAO_INVALIDA");
            return;
        }

        byte[] nonce = new byte[32];
        secureRandom.nextBytes(nonce);

        String nonceB64 = Base64.getEncoder()
                .encodeToString(nonce);

        // Confirmar a transição sem manter locks durante I/O.
        boolean identidadeValida = true;
        boolean estadoAtualizado = false;

        synchronized (registrationLock) {

            if (knownReplica) {
                String currentKey = replicas.get(id);

                identidadeValida = currentKey != null
                        && currentKey.equals(registeredKeyB64);
            }

            if (identidadeValida
                    && session.state.get() == ConnectionState.OLA_EM_CURSO) {

                session.replicaId = id;
                session.candidateReplicaId = id;

                session.registeredPublicKeyB64 = registeredKeyB64;
                session.registeredPublicKey = registeredKey;

                session.candidatePublicKey = candidatePublicKeyB64;
                session.candidatePublicKeyObject = candidateKey;

                session.pendingToken = token;
                session.pendingTokenEntry = tokenEntry;

                session.knownReplica = knownReplica;
                session.nonceB64 = nonceB64;

                estadoAtualizado = session.state.compareAndSet(
                        ConnectionState.OLA_EM_CURSO,
                        ConnectionState.DESAFIADA
                );
            }
        }

        if (!identidadeValida || !estadoAtualizado) {
            fail(conn, "AUTENTICACAO_INVALIDA");
            return;
        }

        try {
            if (conn.isOpen()) {
                conn.send("DESAFIO;" + nonceB64);
            }
        } catch (RuntimeException e) {
            System.err.println("Falha ao enviar desafio WebSocket.");
            conn.close();
        }
    }

    // ---------------------------------------------------------
    // Verificação Ed25519
    // ---------------------------------------------------------

    private boolean verificarProva(
            String id,
            PublicKey publicKey,
            String nonceB64,
            String assinaturaB64) {

        try {
            String mensagem = "tpf-registo|" + id + "|" + nonceB64;

            Signature verifier = Signature.getInstance("Ed25519");
            verifier.initVerify(publicKey);
            verifier.update(mensagem.getBytes(StandardCharsets.UTF_8));

            byte[] assinatura = Base64.getDecoder().decode(assinaturaB64);

            return verifier.verify(assinatura);

        } catch (GeneralSecurityException | IllegalArgumentException e) {
            return false;
        }
    }

    // ---------------------------------------------------------
    // Tratamento da PROVA
    // ---------------------------------------------------------

    private void handleProva(
            WebSocket conn,
            ClientSession session,
            String[] parts) {

        // Reservar a sessão para uma única tentativa de PROVA.
        if (!session.state.compareAndSet(
                ConnectionState.DESAFIADA,
                ConnectionState.PROVA_EM_CURSO)) {

            fail(conn, "PROVA_FORA_DE_ORDEM");
            return;
        }

        // Capturar os dados da sessão depois da reserva.
        String nonce = session.nonceB64;
        String candidateId = session.candidateReplicaId;
        String registeredKeyB64 = session.registeredPublicKeyB64;

        PublicKey publicKey = session.knownReplica
                ? session.registeredPublicKey
                : session.candidatePublicKeyObject;

        String pendingToken = session.pendingToken;
        TokenEntry pendingTokenEntry = session.pendingTokenEntry;
        String candidatePublicKeyB64 = session.candidatePublicKey;

        // O nonce só pode ser utilizado uma vez.
        session.nonceB64 = null;

        if (parts.length != 3 || nonce == null) {
            fail(conn, "PROVA_INVALIDA");
            return;
        }

        String id = parts[1];
        String assinaturaB64 = parts[2];

        if (!id.equals(candidateId) || publicKey == null) {
            fail(conn, "PROVA_INVALIDA");
            return;
        }

        // Verificação criptográfica fora de registrationLock.
        if (!verificarProva(id, publicKey, nonce, assinaturaB64)) {
            fail(conn, "PROVA_INVALIDA");
            return;
        }

        String erro = null;
        boolean falhaPersistencia = false;

        synchronized (registrationLock) {

            if (!replicasLoaded
                    || session.state.get() != ConnectionState.PROVA_EM_CURSO) {

                erro = "AUTENTICACAO_INVALIDA";

            } else if (session.knownReplica) {

                String currentKey = replicas.get(id);

                if (currentKey == null
                        || !currentKey.equals(registeredKeyB64)) {

                    erro = "AUTENTICACAO_INVALIDA";
                }

            } else {

                if (replicas.containsKey(id)) {

                    erro = "AUTENTICACAO_INVALIDA";

                } else if (!consumirToken(
                        pendingToken,
                        pendingTokenEntry)) {

                    erro = "AUTENTICACAO_INVALIDA";

                } else {

                    try {
                        persistReplica(id, candidatePublicKeyB64);

                        // registrationLock impede registos concorrentes
                        // e revogações durante esta operação.
                        replicas.put(id, candidatePublicKeyB64);

                    } catch (IOException e) {
                        erro = "AUTENTICACAO_INVALIDA";
                        falhaPersistencia = true;
                    }
                }
            }

            // A autenticação só é concluída se a sessão ainda
            // estiver em PROVA_EM_CURSO.
            if (erro == null) {

                if (!session.state.compareAndSet(
                        ConnectionState.PROVA_EM_CURSO,
                        ConnectionState.AUTENTICADA)) {

                    erro = "AUTENTICACAO_INVALIDA";

                } else {
                    session.pendingToken = null;
                    session.pendingTokenEntry = null;
                }
            }
        }

        // Registar erros fora de registrationLock.
        if (falhaPersistencia) {
            try {
                arquivoLider.registarEvento(
                        "ERRO",
                        "REGISTO_REPLICA",
                        id,
                        "FALHA_PERSISTENCIA"
                );
            } catch (IOException logError) {
                System.err.println(
                        "Não foi possível registar FALHA_PERSISTENCIA."
                );
            }
        }

        if (erro != null) {
            fail(conn, erro);
            return;
        }

        try {
            if (conn.isOpen()) {
                conn.send("PROVA_VALIDA;" + id);
            }
        } catch (RuntimeException e) {
            System.err.println("Falha ao enviar confirmação da PROVA.");
            conn.close();
        }
    }

    private void handleSub(
            WebSocket conn,
            ClientSession session,
            String message
    ) {
        String[] parts = message.split(";", -1);

        if (parts.length != 2 || !"SUB".equals(parts[0])) {
            fail(conn, "SUB_INVALIDO");
            return;
        }

        String topic = parts[1];

        String replicaId = null;
        boolean subscribed = false;

        synchronized (registrationLock) {

            if (session.state.get() == ConnectionState.AUTENTICADA) {

                replicaId = session.replicaId;

                if (replicaId != null) {

                    String replicaTopic = "tpf-r-" + replicaId;

                    if ("tpf-ctl".equals(topic)
                            || replicaTopic.equals(topic)) {

                        subscricoes.compute(topic, (key, subscribers) -> {
                            if (subscribers == null) {
                                subscribers = ConcurrentHashMap.newKeySet();
                            }

                            subscribers.add(conn);
                            return subscribers;
                        });

                        subscribed = true;
                    }
                }
            }
        }

        if (!subscribed) {
            fail(conn, "SUB_NAO_AUTORIZADO", session.replicaId);
            return;
        }

        try {
            if (conn.isOpen()) {
                conn.send("SUB_OK;" + topic);
            }
        } catch (RuntimeException e) {
            System.err.println("Falha ao confirmar subscrição WebSocket.");
            conn.close();
        }
    }

    private void handlePub(
            WebSocket conn,
            ClientSession session,
            String message
    ) {
        String[] parts = message.split(";", 3);

        if (parts.length != 3 || !"PUB".equals(parts[0])) {
            fail(conn, "PUB_INVALIDO");
            return;
        }

        String topic = parts[1];
        String payload = parts[2];

        if (!"tpf-lider".equals(topic) || payload.isBlank()) {
            fail(conn, "PUB_NAO_AUTORIZADO", session.replicaId);
            return;
        }

        String replicaId;
        BiConsumer<String, String> handler;
        boolean authorized;

        synchronized (registrationLock) {

            authorized = session.state.get() == ConnectionState.AUTENTICADA
                    && session.replicaId != null;

            replicaId = authorized ? session.replicaId : null;
            handler = authorized ? leaderMessageHandler : null;
        }

        if (!authorized) {
            fail(conn, "PUB_NAO_AUTORIZADO", session.replicaId);
            return;
        }

        if (handler == null) {
            fail(conn, "HANDLER_LIDER_INDISPONIVEL", replicaId);
            return;
        }

        try {
            handler.accept(replicaId, payload);
        } catch (RuntimeException e) {
            try {
                arquivoLider.registarEvento(
                        "ERRO",
                        "PUB_LIDER",
                        replicaId,
                        "FALHA_ENTREGA"
                );
            } catch (IOException logError) {
                System.err.println(
                        "Falha ao registar erro na entrega ao líder."
                );
            }

            System.err.println("Falha ao entregar mensagem ao líder.");
        }
    }

    public void publish(String topic, String message) {

        if (topic == null || message == null) {
            throw new IllegalArgumentException(
                    "Tópico e mensagem não podem ser null."
            );
        }

        if (!"tpf-ctl".equals(topic)
                && !topic.matches("tpf-r-[A-Za-z0-9_-]{1,64}")) {
            throw new IllegalArgumentException("Tópico de publicação inválido.");
        }

        Set<WebSocket> subscribers = subscricoes.get(topic);

        if (subscribers == null || subscribers.isEmpty()) {
            return;
        }

        String frame = "MSG;" + topic + ";" + message;

        for (WebSocket conn : subscribers) {

            ClientSession session = sessions.get(conn);

            if (session == null
                    || session.state.get() != ConnectionState.AUTENTICADA) {
                continue;
            }

            try {
                if (conn.isOpen()) {
                    conn.send(frame);
                }
            } catch (RuntimeException e) {
                System.err.println("Falha ao publicar mensagem WebSocket.");
            }
        }
    }

    // ---------------------------------------------------------
    // Tratamento de erros
    // ---------------------------------------------------------

    private void fail(WebSocket conn, String reason) {
        fail(conn, reason, null);
    }

    private void fail(WebSocket conn, String reason, String replicaId) {

        try {
            arquivoLider.registarEvento(
                    "ERRO",
                    "WEBSOCKET",
                    replicaId != null ? replicaId : "-",
                    reason
            );
        } catch (IOException e) {
            System.err.println("Não foi possível registar erro WebSocket.");
        }

        try {
            if (conn.isOpen()) {
                conn.send("ERRO;Pedido de autenticação inválido");
                conn.close();
            }
        } catch (Exception e) {
            System.err.println("Falha ao encerrar ligação WebSocket.");
        }
    }

    // ---------------------------------------------------------
    // Encerramento de ligações
    // ---------------------------------------------------------

    @Override
    public void onClose(
            WebSocket conn,
            int code,
            String reason,
            boolean remote
    ) {
        synchronized (registrationLock) {

            sessions.remove(conn);

            subscricoes.forEach((topic, subscribers) ->
                    subscricoes.computeIfPresent(topic, (key, current) -> {
                        current.remove(conn);

                        return current.isEmpty() ? null : current;
                    })
            );
        }

        System.out.println("Ligação WebSocket encerrada.");
    }

    @Override
    public void onError(WebSocket conn, Exception ex) {

        System.err.println(
                "Erro no servidor WebSocket: " + ex.getMessage()
        );
    }

    @Override
    public void onStart() {

        System.out.println(
                "PubSubHub iniciado na porta " + getPort()
        );
    }

    @Override
    public void stop() throws InterruptedException {
        tokenCleaner.shutdownNow();
        super.stop();
    }
}