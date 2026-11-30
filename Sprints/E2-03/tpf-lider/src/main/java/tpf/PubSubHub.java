
package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.net.InetSocketAddress;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;


public final class PubSubHub extends WebSocketServer {

    private final ConcurrentMap<String, TokenEntry> tokens =
            new ConcurrentHashMap<>();


    public String gerarToken() {

        byte[] randomBytes = new byte[32];
        String token;

        TokenEntry entry = new TokenEntry(
                System.currentTimeMillis() + Wire.TOKEN_VALIDADE_MS
        );

        do {
            secureRandom.nextBytes(randomBytes);

            token = Base64.getUrlEncoder()
                    .withoutPadding()
                    .encodeToString(randomBytes);

        } while (tokens.putIfAbsent(token, entry) != null);

        return token;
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

    private boolean consumirToken(String token) {

        if (token == null || token.isBlank()) {
            return false;
        }

        TokenEntry entry = tokens.get(token);

        if (entry == null) {
            return false;
        }

        // Token expirado: removê-lo e rejeitar.
        if (entry.isExpired()) {
            tokens.remove(token, entry);
            return false;
        }

        // Remoção atómica: apenas uma ligação consegue consumi-lo.
        return tokens.remove(token, entry);
    }


    // Estados possíveis de uma ligação
    private enum ConnectionState {
        NOVA,
        DESAFIADA,
        AUTENTICADA
    }

    // Estado individual de cada cliente ligado
    private static class ClientSession {

        private ConnectionState state = ConnectionState.NOVA;

        // Identidade confirmada apenas depois da autenticação
        private String replicaId;

        // Dados temporários durante o registo
        private String candidateReplicaId;
        private String candidatePublicKey;
        private String pendingToken;

        // Nonce do desafio
        private String nonceB64;

        // Indica se a réplica já estava registada
        private boolean knownReplica;
    }

    // Sessões associadas às ligações WebSocket
    private final Map<WebSocket, ClientSession> sessions =
            new ConcurrentHashMap<>();

    private final SecureRandom secureRandom = new SecureRandom();

    public PubSubHub(int port) {
        super(new InetSocketAddress(port));
    }

    // Executado quando uma ligação é estabelecida
    @Override
    public void onOpen(WebSocket conn, ClientHandshake handshake) {

        ClientSession session = new ClientSession();

        sessions.put(conn, session);

        System.out.println("Nova ligação WebSocket estabelecida.");
    }

    // Receção de mensagens
    @Override
    public void onMessage(WebSocket conn, String message) {

        ClientSession session = sessions.get(conn);

        if (session == null) {
            fail(conn, "Sessão inexistente.");
            return;
        }

        synchronized (session) {

            String[] parts = message.split(";", -1);

            if (parts.length == 0 || parts[0].isBlank()) {
                fail(conn, "Mensagem vazia ou inválida.");
                return;
            }

            switch (parts[0]) {
                case "OLA" -> handleOla(conn, session, parts);
                case "PROVA" -> handleProva(conn, session, parts);
                case "SUB", "PUB" -> fail(conn, "Mensagem fora de ordem.");
                default -> fail(conn, "Mensagem desconhecida.");
            }
        }
    }

    // Tratamento inicial do OLA
    private void handleOla(
            WebSocket conn,
            ClientSession session,
            String[] parts) {

        if (session.state != ConnectionState.NOVA) {
            fail(conn, "OLA fora de ordem.");
            return;
        }

        // Nesta primeira fase apenas validamos a estrutura da mensagem.
        // A verificação do registo e do token será implementada depois.

        if (parts.length != 2 && parts.length != 4) {
            fail(conn, "Formato OLA inválido.");
            return;
        }

        String id = parts[1];

        // Validar identificador da réplica
        if (!id.matches("[A-Za-z0-9_-]{1,64}")) {
            fail(conn, "ID de réplica inválido.");
            return;
        }

        session.candidateReplicaId = id;

        // Primeiro registo: OLA;<id>;<chavePublicaB64>;<token>
        if (parts.length == 4) {

            session.candidatePublicKey = parts[2];
            session.pendingToken = parts[3];
            session.knownReplica = false;

        } else {

            // Réplica conhecida: OLA;<id>
            session.knownReplica = true;
        }

        // Gerar nonce criptograficamente aleatório de 32 bytes
        byte[] nonce = new byte[32];

        secureRandom.nextBytes(nonce);

        session.nonceB64 = Base64.getEncoder()
                .encodeToString(nonce);

        // Alterar estado da sessão
        session.state = ConnectionState.DESAFIADA;

        // Enviar desafio à réplica
        conn.send("DESAFIO;" + session.nonceB64);
    }

    // Tratar mensagens inválidas
    private void fail(WebSocket conn, String reason) {

        System.err.println("ERRO WebSocket: " + reason);

        conn.close();
    }

    // Executado quando uma ligação termina
    @Override
    public void onClose(
            WebSocket conn,
            int code,
            String reason,
            boolean remote) {

        ClientSession removed = sessions.remove(conn);

        System.out.println("Ligação WebSocket encerrada.");
    }

    // Erros do servidor WebSocket
    @Override
    public void onError(WebSocket conn, Exception ex) {

        System.err.println(
                "Erro no servidor WebSocket: " + ex.getMessage()
        );
    }

    // Servidor iniciado
    @Override
    public void onStart() {

        System.out.println(
                "PubSubHub iniciado na porta " + getPort()
        );
    }

    private boolean verificarProva(
            String id,
            String publicKeyB64,
            String nonceB64,
            String assinaturaB64) {

        try {
            // Descodificar a chave pública Base64
            byte[] publicKeyBytes =
                    Base64.getDecoder().decode(publicKeyB64);

            // Reconstruir a chave pública Ed25519
            X509EncodedKeySpec keySpec =
                    new X509EncodedKeySpec(publicKeyBytes);

            KeyFactory keyFactory =
                    KeyFactory.getInstance("Ed25519");

            PublicKey publicKey =
                    keyFactory.generatePublic(keySpec);

            // Construir exatamente a mensagem definida no protocolo
            String mensagem =
                    "tpf-registo|" + id + "|" + nonceB64;

            byte[] mensagemBytes =
                    mensagem.getBytes(StandardCharsets.UTF_8);

            // Descodificar a assinatura
            byte[] assinaturaBytes =
                    Base64.getDecoder().decode(assinaturaB64);

            // Verificar assinatura Ed25519
            Signature verifier =
                    Signature.getInstance("Ed25519");

            verifier.initVerify(publicKey);
            verifier.update(mensagemBytes);

            return verifier.verify(assinaturaBytes);

        } catch (GeneralSecurityException | IllegalArgumentException e) {
            return false;
        }
    }


    private void handleProva(
            WebSocket conn,
            ClientSession session,
            String[] parts) {

        if (session.state != ConnectionState.DESAFIADA) {
            fail(conn, "PROVA fora de ordem.");
            return;
        }

        // Formato: PROVA;<id>;<assinaturaB64>
        if (parts.length != 3) {
            session.nonceB64 = null;
            fail(conn, "Formato PROVA inválido.");
            return;
        }

        String id = parts[1];
        String assinaturaB64 = parts[2];

        // Guardar o nonce localmente e descartá-lo da sessão
        String nonce = session.nonceB64;
        session.nonceB64 = null;

        if (nonce == null ||
                !id.equals(session.candidateReplicaId)) {
            fail(conn, "Desafio inexistente ou ID incorreto.");
            return;
        }

        System.out.println("Recebida PROVA para: " + id);
        System.out.println("Chave pública presente: "
                + (session.candidatePublicKey != null));
        System.out.println("Nonce presente: " + (nonce != null));
        System.out.println("Assinatura recebida: "
                + !assinaturaB64.isBlank());

        boolean valida = verificarProva(
                id,
                session.candidatePublicKey,
                nonce,
                assinaturaB64
        );

        System.out.println("Assinatura válida: " + valida);

        if (!valida) {
            fail(conn, "Assinatura Ed25519 inválida.");
            return;
        }

        // Apenas confirmação criptográfica nesta fase.
        // A autenticação completa depende do token e da persistência.
        conn.send("PROVA_VALIDA;" + id);
    }

}
