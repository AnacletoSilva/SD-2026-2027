package tpf;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;

public final class WireProtocol {

    private static final String SHA256_HEX_PATTERN = "[0-9a-f]{64}";

    private WireProtocol() {
    }

    public static String calcularSha256Hex(byte[] nonce, byte[] dados) {
        if (nonce == null) {
            throw new IllegalArgumentException("nonce não pode ser nulo.");
        }
        if (dados == null) {
            throw new IllegalArgumentException("dados não podem ser nulos.");
        }

        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(nonce);
            digest.update(dados);
            byte[] rawDigest = digest.digest();

            if (rawDigest.length != 32) {
                throw new IllegalStateException(
                        "Digest SHA-256 inesperado com " + rawDigest.length + " bytes."
                );
            }

            return HexFormat.of().formatHex(rawDigest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Algoritmo SHA-256 indisponível.", e);
        }
    }

    public record ManifestoQuestion(String pedido) {
        public ManifestoQuestion {
            validarCampoTexto(pedido, "pedido");
        }

        public String encode() {
            return "MANIFESTO?;" + pedido;
        }

        public static ManifestoQuestion decode(String payload) {
            if (payload == null || payload.isBlank()) {
                throw new IllegalArgumentException("Mensagem MANIFESTO? vazia.");
            }
            String[] parts = payload.split(";", -1);
            if (parts.length != 2 || !"MANIFESTO?".equals(parts[0])) {
                throw new IllegalArgumentException("Formato MANIFESTO? inválido.");
            }
            return new ManifestoQuestion(parts[1]);
        }
    }

    public record Manifesto(int versao, String conteudoBase64) {
        public Manifesto {
            if (versao < 0) {
                throw new IllegalArgumentException("versao do manifesto não pode ser negativa.");
            }
            validarCampoTexto(conteudoBase64, "conteudoBase64");
            Base64.getDecoder().decode(conteudoBase64);
        }

        public String encode() {
            return "MANIFESTO;" + versao + ";" + conteudoBase64;
        }

        public static Manifesto decode(String payload) {
            if (payload == null || payload.isBlank()) {
                throw new IllegalArgumentException("Mensagem MANIFESTO vazia.");
            }
            String[] parts = payload.split(";", -1);
            if (parts.length != 3 || !"MANIFESTO".equals(parts[0])) {
                throw new IllegalArgumentException("Formato MANIFESTO inválido.");
            }
            int versao = parseIntEstrito(parts[1], "versao");
            return new Manifesto(versao, parts[2]);
        }
    }

    public record InventarioQuestion(String pedido) {
        public InventarioQuestion {
            validarCampoTexto(pedido, "pedido");
        }

        public String encode() {
            return "INVENTARIO?;" + pedido;
        }

        public static InventarioQuestion decode(String payload) {
            if (payload == null || payload.isBlank()) {
                throw new IllegalArgumentException("Mensagem INVENTARIO? vazia.");
            }
            String[] parts = payload.split(";", -1);
            if (parts.length != 2 || !"INVENTARIO?".equals(parts[0])) {
                throw new IllegalArgumentException("Formato INVENTARIO? inválido.");
            }
            return new InventarioQuestion(parts[1]);
        }
    }

    public record Inventario(String replicaId, String pedido, List<String> chunks) {
        public Inventario {
            validarCampoTexto(replicaId, "replicaId");
            validarCampoTexto(pedido, "pedido");
            if (chunks == null) {
                throw new IllegalArgumentException("Lista de chunks não pode ser nula.");
            }
            List<String> copia = new ArrayList<>(chunks.size());
            for (String chunkId : chunks) {
                validarChunkId(chunkId);
                copia.add(chunkId);
            }
            chunks = List.copyOf(copia);
        }

        public String encode() {
            String lista = String.join(",", chunks);
            return "INVENTARIO;" + replicaId + ";" + pedido + ";" + chunks.size() + ";" + lista;
        }

        public static Inventario decode(String payload) {
            if (payload == null || payload.isBlank()) {
                throw new IllegalArgumentException("Mensagem INVENTARIO vazia.");
            }
            String[] parts = payload.split(";", -1);
            if (parts.length != 5 || !"INVENTARIO".equals(parts[0])) {
                throw new IllegalArgumentException("Formato INVENTARIO inválido.");
            }
            int n = parseIntEstrito(parts[3], "n");
            if (n < 0) {
                throw new IllegalArgumentException("Quantidade n inválida.");
            }

            List<String> listaChunks = new ArrayList<>();
            if (!parts[4].isEmpty()) {
                String[] rawIds = parts[4].split(",", -1);
                for (String rawId : rawIds) {
                    validarChunkId(rawId);
                    listaChunks.add(rawId);
                }
            }

            if (listaChunks.size() != n) {
                throw new IllegalArgumentException(
                        "Quantidade de chunks (" + listaChunks.size() + ") difere de n (" + n + ")."
                );
            }

            return new Inventario(parts[1], parts[2], listaChunks);
        }
    }

    public record Posse(
            String replicaId,
            String pedido,
            String chunkId,
            long inicio,
            int comprimento,
            String hashHex
    ) {
        public Posse {
            validarCampoTexto(replicaId, "replicaId");
            validarCampoTexto(pedido, "pedido");
            validarChunkId(chunkId);

            if (inicio < 0) {
                throw new IllegalArgumentException("inicio não pode ser negativo.");
            }
            if (comprimento <= 0) {
                throw new IllegalArgumentException("comprimento deve ser positivo.");
            }
            if (hashHex == null || !hashHex.matches(SHA256_HEX_PATTERN)) {
                throw new IllegalArgumentException("hashHex SHA-256 inválido.");
            }
        }

        public String encode() {
            return "POSSE;"
                    + replicaId + ";"
                    + pedido + ";"
                    + chunkId + ";"
                    + inicio + ";"
                    + comprimento + ";"
                    + hashHex;
        }

        public static Posse decode(String payload) {
            if (payload == null || payload.isBlank()) {
                throw new IllegalArgumentException("Mensagem POSSE vazia.");
            }

            String[] parts = payload.split(";", -1);
            if (parts.length != 7 || !"POSSE".equals(parts[0])) {
                throw new IllegalArgumentException("Formato POSSE inválido.");
            }

            long inicio = parseLongEstrito(parts[4], "inicio");
            int comprimento = parseIntEstrito(parts[5], "comprimento");

            return new Posse(
                    parts[1],
                    parts[2],
                    parts[3],
                    inicio,
                    comprimento,
                    parts[6]
            );
        }
    }

    public record Fetch(String pedido, String chunkId) {
        public Fetch {
            validarCampoTexto(pedido, "pedido");
            validarChunkId(chunkId);
        }

        public String encode() {
            return "FETCH;" + pedido + ";" + chunkId;
        }

        public static Fetch decode(String payload) {
            if (payload == null || payload.isBlank()) {
                throw new IllegalArgumentException("Mensagem FETCH vazia.");
            }
            String[] parts = payload.split(";", -1);
            if (parts.length != 3 || !"FETCH".equals(parts[0])) {
                throw new IllegalArgumentException("Formato FETCH inválido.");
            }
            return new Fetch(parts[1], parts[2]);
        }
    }

    public record Data(
            String replicaId,
            String pedido,
            String chunkId,
            int versaoChave,
            byte[] salt,
            byte[] nonce,
            byte[] dados
    ) {
        public Data {
            validarCampoTexto(replicaId, "replicaId");
            validarCampoTexto(pedido, "pedido");
            validarChunkId(chunkId);
            if (versaoChave < 0) {
                throw new IllegalArgumentException("versaoChave não pode ser negativa.");
            }
            if (salt == null || nonce == null || dados == null) {
                throw new IllegalArgumentException("Campos binários de DATA não podem ser nulos.");
            }
            salt = salt.clone();
            nonce = nonce.clone();
            dados = dados.clone();
        }

        public String encode() {
            Base64.Encoder encoder = Base64.getEncoder();
            return "DATA;"
                    + replicaId + ";"
                    + pedido + ";"
                    + chunkId + ";"
                    + versaoChave + ";"
                    + encoder.encodeToString(salt) + ";"
                    + encoder.encodeToString(nonce) + ";"
                    + encoder.encodeToString(dados);
        }

        public static Data decode(String payload) {
            if (payload == null || payload.isBlank()) {
                throw new IllegalArgumentException("Mensagem DATA vazia.");
            }
            String[] parts = payload.split(";", -1);
            if (parts.length != 8 || !"DATA".equals(parts[0])) {
                throw new IllegalArgumentException("Formato DATA inválido.");
            }
            int versaoChave = parseIntEstrito(parts[4], "versaoChave");
            Base64.Decoder decoder = Base64.getDecoder();
            return new Data(
                    parts[1],
                    parts[2],
                    parts[3],
                    versaoChave,
                    decoder.decode(parts[5]),
                    decoder.decode(parts[6]),
                    decoder.decode(parts[7])
            );
        }
    }

    public record Delete(String chunkId) {
        public Delete {
            validarChunkId(chunkId);
        }

        public String encode() {
            return "DELETE;" + chunkId;
        }

        public static Delete decode(String payload) {
            if (payload == null || payload.isBlank()) {
                throw new IllegalArgumentException("Mensagem DELETE vazia.");
            }
            String[] parts = payload.split(";", -1);
            if (parts.length != 2 || !"DELETE".equals(parts[0])) {
                throw new IllegalArgumentException("Formato DELETE inválido.");
            }
            return new Delete(parts[1]);
        }
    }

    private static void validarCampoTexto(String valor, String nomeCampo) {
        if (valor == null || valor.isBlank() || valor.contains(";")) {
            throw new IllegalArgumentException("Campo " + nomeCampo + " inválido.");
        }
    }

    private static void validarChunkId(String chunkId) {
        if (chunkId == null || !chunkId.matches(SHA256_HEX_PATTERN)) {
            throw new IllegalArgumentException("chunkId inválido.");
        }
    }

    private static long parseLongEstrito(String raw, String campo) {
        if (raw == null || raw.isBlank() || !raw.equals(raw.trim())) {
            throw new IllegalArgumentException("Campo " + campo + " inválido.");
        }
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Campo " + campo + " inválido.", e);
        }
    }

    private static int parseIntEstrito(String raw, String campo) {
        if (raw == null || raw.isBlank() || !raw.equals(raw.trim())) {
            throw new IllegalArgumentException("Campo " + campo + " inválido.");
        }
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Campo " + campo + " inválido.", e);
        }
    }

    public static byte[] utf8Bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}