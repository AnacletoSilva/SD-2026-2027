package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;

public final class Wire {

    // Configuração dos chunks
    public static final int CHUNK_MAX_BYTES = property("tpf.chunkMaxBytes", 65536);
    public static final int PAD_BYTES = property("tpf.padBytes", 4096);
    public static final int SELAGEM_MS = property("tpf.selagemMs", 5000);

    // Configuração da comunicação
    public static final int PORTO = property("tpf.porto", 8765);
    public static final int PERIODO_HB_MS = property("tpf.periodoHbMs", 2000);
    public static final int SUSPEITA_MS = property("tpf.suspeitaMs", 6000);
    public static final int MORTA_MS = property("tpf.mortaMs", 10000);

    // Configuração da autenticação
    public static final int TOKEN_VALIDADE_MS = property("tpf.tokenValidadeMs", 600000);

    // Configuração da replicação
    // NOTA: R deixou de ser constante; o valor de arranque é injetado num
    // ReplicationConfig mutável. Ver ReplicationConfig.java.
    public static final int R_INICIAL = property("tpf.r", 3);
    public static final int W_MIN = property("tpf.wMin", 2);
    public static final int ACK_TIMEOUT_MS = property("tpf.ackTimeoutMs", 4000);
    public static final int MAX_RONDAS = property("tpf.maxRondas", 3);
    public static final int RECONCILIACAO_MS = property("tpf.reconciliacao", 5000);
    public static final int MANIFESTO_MS = property("tpf.manifesto", 10000);
    public static final int ESPERA_MANIFESTO_MS = property("tpf.esperaManifesto", 10000);
    public static final int REPARACOES_POR_RONDA = property("tpf.reparacoes", 20);
    public static final int DESAFIOS_POR_CHUNK = 8;
    public static final int DESAFIO_BYTES = 1024;

    // Configuração da colocação
    public static final int MARGEM_BYTES = property("tpf.margemBytes", 65536);
    public static final double ALFA = doubleProperty("tpf.alfa", 1.0);

    // Configuração da reconexão
    public static final int BACKOFF_MIN_MS = property("tpf.backoffMinMs", 1000);
    public static final int BACKOFF_MAX_MS = property("tpf.backoffMaxMs", 30000);

    private Wire() {}

    public record Fetch(String pedido, String chunkId) {
        public String encode() {
            if (pedido == null || pedido.isBlank()) {
                throw new IllegalArgumentException("pedido não pode ser nulo ou vazio.");
            }
            if (chunkId == null || chunkId.isBlank()) {
                throw new IllegalArgumentException("chunkId não pode ser nulo ou vazio.");
            }
            return String.join(";", "FETCH", pedido, chunkId);
        }

        public static Fetch decode(String raw) {
            if (raw == null || raw.isBlank()) {
                throw new IllegalArgumentException("Mensagem FETCH não pode ser nula ou vazia.");
            }
            String[] parts = raw.split(";", -1);
            if (parts.length != 3 || !"FETCH".equals(parts[0])) {
                throw new IllegalArgumentException("Formato inválido para FETCH: " + raw);
            }
            if (parts[1].isBlank() || parts[2].isBlank()) {
                throw new IllegalArgumentException("FETCH contém pedido ou chunkId vazio.");
            }
            return new Fetch(parts[1], parts[2]);
        }
    }

    public record Delete(String chunkId) {
        public Delete {
            if (chunkId == null || chunkId.isBlank()) {
                throw new IllegalArgumentException("chunkId não pode ser nulo ou vazio.");
            }
        }

        public String encode() {
            return String.join(";", "DELETE", chunkId);
        }

        public static Delete decode(String raw) {
            if (raw == null || raw.isBlank()) {
                throw new IllegalArgumentException("Mensagem DELETE não pode ser nula ou vazia.");
            }
            String[] parts = raw.split(";", -1);
            if (!"DELETE".equals(parts[0]) || parts.length != 2) {
                throw new IllegalArgumentException("Formato inválido para DELETE: " + raw);
            }
            return new Delete(parts[1]);
        }
    }

    public record InventarioQuestion(String pedido) {
        public InventarioQuestion {
            if (pedido == null || pedido.isBlank()) {
                throw new IllegalArgumentException("pedido não pode ser nulo ou vazio.");
            }
        }

        public String encode() {
            return String.join(";", "INVENTARIO?", pedido);
        }

        public static InventarioQuestion decode(String raw) {
            if (raw == null || raw.isBlank()) {
                throw new IllegalArgumentException("Mensagem INVENTARIO? não pode ser nula ou vazia.");
            }
            String[] parts = raw.split(";", -1);
            if (!"INVENTARIO?".equals(parts[0]) || parts.length != 2) {
                throw new IllegalArgumentException("Formato inválido para INVENTARIO?: " + raw);
            }
            return new InventarioQuestion(parts[1]);
        }
    }

    public record Inventario(
            String replica,
            String pedido,
            java.util.List<String> chunkIds
    ) {
        public Inventario {
            if (replica == null || replica.isBlank()) {
                throw new IllegalArgumentException("replica não pode ser nula ou vazia.");
            }
            if (pedido == null || pedido.isBlank()) {
                throw new IllegalArgumentException("pedido não pode ser nulo ou vazio.");
            }
            if (chunkIds == null) {
                throw new IllegalArgumentException("chunkIds não pode ser nulo.");
            }
            if (chunkIds.stream().anyMatch(id -> id == null || id.isBlank())) {
                throw new IllegalArgumentException("INVENTARIO contém um chunkId vazio.");
            }
            chunkIds = java.util.List.copyOf(chunkIds);
        }

        public String encode() {
            String lista = String.join(",", chunkIds);
            return String.join(
                    ";",
                    "INVENTARIO",
                    replica,
                    pedido,
                    Integer.toString(chunkIds.size()),
                    lista
            );
        }

        public static Inventario decode(String raw) {
            if (raw == null || raw.isBlank()) {
                throw new IllegalArgumentException("Mensagem INVENTARIO não pode ser nula ou vazia.");
            }
            String[] parts = raw.split(";", -1);
            if (parts.length != 5 || !"INVENTARIO".equals(parts[0])) {
                throw new IllegalArgumentException("Formato inválido para INVENTARIO: " + raw);
            }

            int n;
            try {
                n = Integer.parseInt(parts[3]);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("n inválido em INVENTARIO.", e);
            }
            if (n < 0) {
                throw new IllegalArgumentException("n não pode ser negativo em INVENTARIO.");
            }

            java.util.List<String> ids;
            if (n == 0) {
                if (!parts[4].isEmpty()) {
                    throw new IllegalArgumentException("INVENTARIO com n=0 não pode conter chunkIds.");
                }
                ids = java.util.List.of();
            } else {
                String[] values = parts[4].split(",", -1);
                if (values.length != n) {
                    throw new IllegalArgumentException("n diverge da lista em INVENTARIO.");
                }
                ids = java.util.List.of(values);
            }
            return new Inventario(parts[1], parts[2], ids);
        }
    }

    public record Data(
            String replica,
            String pedido,
            String chunkId,
            int versaoChave,
            byte[] salt,
            byte[] nonce,
            byte[] dados
    ) {
        public Data {
            if (replica == null || replica.isBlank()) {
                throw new IllegalArgumentException("replica não pode ser nula ou vazia.");
            }
            if (pedido == null || pedido.isBlank()) {
                throw new IllegalArgumentException("pedido não pode ser nulo ou vazio.");
            }
            if (chunkId == null || chunkId.isBlank()) {
                throw new IllegalArgumentException("chunkId não pode ser nulo ou vazio.");
            }
            if (versaoChave < 1) {
                throw new IllegalArgumentException("versaoChave deve ser positiva.");
            }
            if (salt == null || nonce == null || dados == null) {
                throw new IllegalArgumentException("salt, nonce e dados não podem ser nulos.");
            }
            if (salt.length == 0 || nonce.length == 0 || dados.length == 0) {
                throw new IllegalArgumentException("salt, nonce e dados não podem ser vazios.");
            }
            salt = salt.clone();
            nonce = nonce.clone();
            dados = dados.clone();
        }

        public String encode() {
            return String.join(
                    ";",
                    "DATA",
                    replica,
                    pedido,
                    chunkId,
                    Integer.toString(versaoChave),
                    encodeBytes(salt),
                    encodeBytes(nonce),
                    encodeBytes(dados)
            );
        }

        public static Data decode(String raw) {
            if (raw == null || raw.isBlank()) {
                throw new IllegalArgumentException("Mensagem DATA não pode ser nula ou vazia.");
            }
            String[] parts = raw.split(";", -1);
            if (parts.length != 8 || !"DATA".equals(parts[0])) {
                throw new IllegalArgumentException("Formato inválido para DATA: " + raw);
            }
            if (parts[1].isBlank() || parts[2].isBlank() || parts[3].isBlank()) {
                throw new IllegalArgumentException("DATA contém replica, pedido ou chunkId vazio.");
            }

            int versao;
            try {
                versao = Integer.parseInt(parts[4]);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("versaoChave inválida em DATA.", e);
            }
            return new Data(
                    parts[1],
                    parts[2],
                    parts[3],
                    versao,
                    decodeBytes(parts[5]),
                    decodeBytes(parts[6]),
                    decodeBytes(parts[7])
            );
        }
    }

    public record PosseQuestion(
            String pedido,
            String chunkId,
            long inicio,
            int comprimento,
            byte[] nonce
    ) {
        public PosseQuestion {
            if (pedido == null || pedido.isBlank()) {
                throw new IllegalArgumentException("pedido não pode ser nulo ou vazio.");
            }
            if (chunkId == null || chunkId.isBlank()) {
                throw new IllegalArgumentException("chunkId não pode ser nulo ou vazio.");
            }
            if (inicio < 0L) {
                throw new IllegalArgumentException("inicio não pode ser negativo.");
            }
            if (comprimento <= 0) {
                throw new IllegalArgumentException("comprimento deve ser positivo.");
            }
            if (nonce == null || nonce.length == 0) {
                throw new IllegalArgumentException("nonce não pode ser nulo ou vazio.");
            }
            nonce = nonce.clone();
        }

        public byte[] computeDigest(byte[] bytes) {
            if (bytes == null) {
                throw new IllegalArgumentException("bytes não podem ser nulos.");
            }
            try {
                MessageDigest md = MessageDigest.getInstance("SHA-256");
                md.update(nonce);
                md.update(bytes);
                return md.digest();
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("SHA-256 indisponível.", e);
            }
        }

        public String encode() {
            return String.join(
                    ";",
                    "POSSE?",
                    pedido,
                    chunkId,
                    Long.toString(inicio),
                    Integer.toString(comprimento),
                    encodeBytes(nonce)
            );
        }

        public static PosseQuestion decode(String raw) {
            if (raw == null || raw.isBlank()) {
                throw new IllegalArgumentException("Mensagem POSSE? não pode ser nula ou vazia.");
            }
            String[] parts = raw.split(";", -1);
            if (parts.length != 6 || !"POSSE?".equals(parts[0])) {
                throw new IllegalArgumentException("Formato inválido para POSSE?: " + raw);
            }
            if (parts[1].isBlank() || parts[2].isBlank()) {
                throw new IllegalArgumentException("POSSE? contém pedido ou chunkId vazio.");
            }

            long inicio;
            int comprimento;
            try {
                inicio = Long.parseLong(parts[3]);
                comprimento = Integer.parseInt(parts[4]);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("inicio ou comprimento inválido em POSSE?.", e);
            }

            return new PosseQuestion(
                    parts[1],
                    parts[2],
                    inicio,
                    comprimento,
                    decodeBytes(parts[5])
            );
        }
    }

    public record Posse(
            String replica,
            String pedido,
            byte[] sha256Digest
    ) {
        public Posse {
            if (replica == null || replica.isBlank()) {
                throw new IllegalArgumentException("replica não pode ser nula ou vazia.");
            }
            if (pedido == null || pedido.isBlank()) {
                throw new IllegalArgumentException("pedido não pode ser nulo ou vazio.");
            }
            if (sha256Digest == null || sha256Digest.length != 32) {
                throw new IllegalArgumentException("sha256Digest deve ter exatamente 32 bytes.");
            }
            sha256Digest = sha256Digest.clone();
        }

        public byte[] sha256Digest() {
            return sha256Digest.clone();
        }

        public String encode() {
            return String.join(
                    ";",
                    "POSSE",
                    replica,
                    pedido,
                    encodeBytes(sha256Digest)
            );
        }

        public static Posse decode(String raw) {
            if (raw == null || raw.isBlank()) {
                throw new IllegalArgumentException("Mensagem POSSE não pode ser nula ou vazia.");
            }
            String[] parts = raw.split(";", -1);
            if (parts.length != 4 || !"POSSE".equals(parts[0])) {
                throw new IllegalArgumentException("Formato inválido para POSSE: " + raw);
            }
            if (parts[1].isBlank() || parts[2].isBlank()) {
                throw new IllegalArgumentException("POSSE contém replica ou pedido vazio.");
            }
            return new Posse(
                    parts[1],
                    parts[2],
                    decodeBytes(parts[3])
            );
        }
    }

    public record ManifestoQuestion(String pedido) {
        public ManifestoQuestion {
            if (pedido == null || pedido.isBlank()) {
                throw new IllegalArgumentException("pedido não pode ser nulo ou vazio.");
            }
        }

        public String encode() {
            return String.join(";", "MANIFESTO?", pedido);
        }

        public static ManifestoQuestion decode(String raw) {
            if (raw == null || raw.isBlank()) {
                throw new IllegalArgumentException("Mensagem MANIFESTO? não pode ser nula ou vazia.");
            }
            String[] parts = raw.split(";", -1);
            if (!"MANIFESTO?".equals(parts[0]) || parts.length != 2) {
                throw new IllegalArgumentException("Formato inválido para MANIFESTO?: " + raw);
            }
            return new ManifestoQuestion(parts[1]);
        }
    }

    public record Manifesto(
            int versao,
            String chunkId,
            int versaoChave,
            byte[] salt,
            byte[] nonce,
            byte[] dados
    ) {
        public Manifesto {
            if (versao < 0) {
                throw new IllegalArgumentException("versao não pode ser negativa.");
            }
            if (chunkId == null || chunkId.isBlank()) {
                throw new IllegalArgumentException("chunkId não pode ser nulo ou vazio.");
            }
            if (versaoChave < 1) {
                throw new IllegalArgumentException("versaoChave deve ser positiva.");
            }
            if (salt == null || nonce == null || dados == null) {
                throw new IllegalArgumentException("salt, nonce e dados não podem ser nulos.");
            }
            if (salt.length == 0 || nonce.length == 0 || dados.length == 0) {
                throw new IllegalArgumentException("salt, nonce e dados não podem ser vazios.");
            }
            salt = salt.clone();
            nonce = nonce.clone();
            dados = dados.clone();
        }

        public String encode() {
            return String.join(
                    ";",
                    "MANIFESTO",
                    Integer.toString(versao),
                    chunkId,
                    Integer.toString(versaoChave),
                    encodeBytes(salt),
                    encodeBytes(nonce),
                    encodeBytes(dados)
            );
        }

        public static Manifesto decode(String raw) {
            if (raw == null || raw.isBlank()) {
                throw new IllegalArgumentException("Mensagem MANIFESTO não pode ser nula ou vazia.");
            }
            String[] parts = raw.split(";", -1);
            if (parts.length != 7 || !"MANIFESTO".equals(parts[0])) {
                throw new IllegalArgumentException("Formato inválido para MANIFESTO: " + raw);
            }
            if (parts[2].isBlank()) {
                throw new IllegalArgumentException("MANIFESTO contém chunkId vazio.");
            }

            int versao;
            int versaoChave;
            try {
                versao = Integer.parseInt(parts[1]);
                versaoChave = Integer.parseInt(parts[3]);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Versão inválida em MANIFESTO.", e);
            }

            return new Manifesto(
                    versao,
                    parts[2],
                    versaoChave,
                    decodeBytes(parts[4]),
                    decodeBytes(parts[5]),
                    decodeBytes(parts[6])
            );
        }
    }

    private static String encodeBytes(byte[] data) {
        if (data == null) {
            throw new IllegalArgumentException("data não pode ser nulo.");
        }
        return Base64.getEncoder().encodeToString(data);
    }

    private static byte[] decodeBytes(String base64) {
        if (base64 == null || base64.isBlank()) {
            throw new IllegalArgumentException("base64 não pode ser nulo ou vazio.");
        }
        try {
            return Base64.getDecoder().decode(base64);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("base64 inválido.", e);
        }
    }

    private static int property(String name, int defaultValue) {
        String value = System.getProperty(name);
        int parsed = value == null ? defaultValue : Integer.parseInt(value);

        if (parsed <= 0) {
            throw new IllegalArgumentException(name + " deve ser positivo.");
        }

        return parsed;
    }

    private static double doubleProperty(String name, double defaultValue) {
        String value = System.getProperty(name);
        double parsed = value == null ? defaultValue : Double.parseDouble(value);

        if (!Double.isFinite(parsed) || parsed < 0) {
            throw new IllegalArgumentException(name + " deve ser um valor finito maior ou igual a zero.");
        }

        return parsed;
    }

    static {
        if (W_MIN > R_INICIAL) {
            throw new IllegalArgumentException(
                    "W_MIN não pode ser superior a R."
            );
        }

        if (SUSPEITA_MS >= MORTA_MS) {
            throw new IllegalArgumentException(
                    "SUSPEITA_MS deve ser inferior a MORTA_MS."
            );
        }

        if (BACKOFF_MIN_MS > BACKOFF_MAX_MS) {
            throw new IllegalArgumentException(
                    "BACKOFF_MIN_MS não pode ser superior a BACKOFF_MAX_MS."
            );
        }
    }

    static byte[] loadOrCreateMasterKey(Path path) throws IOException {
        if (Files.exists(path)) {
            byte[] key = Files.readAllBytes(path);

            if (key.length != 32) {
                throw new IllegalArgumentException(
                        "master.key deve ter exatamente 32 bytes."
                );
            }

            return key;
        }

        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);

        Files.createDirectories(path.toAbsolutePath().getParent());

        try (FileChannel channel = FileChannel.open(
                path,
                StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE)) {

            channel.write(ByteBuffer.wrap(key));
            channel.force(true);
        }

        try {
            Files.setPosixFilePermissions(
                    path,
                    PosixFilePermissions.fromString("rw-------")
            );
        } catch (UnsupportedOperationException ignored) {
            // Sistemas sem POSIX não suportam estas permissões.
        }

        return key;
    }

    static byte[] loadOrCreateMasterKey() throws IOException {
        return loadOrCreateMasterKey(Path.of("master.key"));
    }
}