
package tpf.replica;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.HexFormat;

public final class ReplicaStorage {

    private final Path chunksDirectory;

    public ReplicaStorage(Path dataDirectory) throws IOException {
        this.chunksDirectory = dataDirectory.resolve("chunks");
        Files.createDirectories(chunksDirectory);
    }

    /**
     * Processa STORE;chunkId;tamanho;keyVersion;salt;nonce;ciphertextBase64
     *
     * Devolve o chunkId apenas depois de persistir os ficheiros.
     */
    public synchronized String armazenar(String mensagem)
            throws IOException {

        if (mensagem == null) {
            throw new IllegalArgumentException("STORE nulo.");
        }

        String[] partes = mensagem.split(";", -1);

        if (partes.length != 7 || !"STORE".equals(partes[0])) {
            throw new IllegalArgumentException("Formato STORE inválido.");
        }

        String chunkId = partes[1];
        long tamanhoDeclarado;
        int keyVersion;

        try {
            tamanhoDeclarado = Long.parseLong(partes[2]);
            keyVersion = Integer.parseInt(partes[3]);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Tamanho ou keyVersion inválido.", e);
        }

        String salt = partes[4];
        String nonce = partes[5];

        if (!chunkId.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("chunkId inválido.");
        }

        if (tamanhoDeclarado <= 0 || keyVersion <= 0) {
            throw new IllegalArgumentException("Metadados STORE inválidos.");
        }

        if (salt.isBlank() || nonce.isBlank()
                || salt.contains(";") || nonce.contains(";")) {
            throw new IllegalArgumentException("Salt ou nonce inválido.");
        }

        final byte[] ciphertext;

        try {
            ciphertext = Base64.getDecoder().decode(partes[6]);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Ciphertext Base64 inválido.", e);
        }

        if (ciphertext.length != tamanhoDeclarado) {
            throw new IllegalArgumentException("Tamanho do ciphertext incorreto.");
        }

        String hash = sha256(ciphertext);

        if (!chunkId.equals(hash)) {
            throw new IllegalArgumentException("Hash do ciphertext não corresponde ao chunkId.");
        }

        Path bin = chunksDirectory.resolve(chunkId + ".bin");
        Path hdr = chunksDirectory.resolve(chunkId + ".hdr");

        String header = keyVersion + ";" + salt + ";" + nonce;

        // Um chunk já existente só é aceite se os dois ficheiros coincidirem.
        if (Files.exists(bin) || Files.exists(hdr)) {
            if (Files.exists(bin)
                    && Files.exists(hdr)
                    && MessageDigest.isEqual(
                    Files.readAllBytes(bin),
                    ciphertext
            )
                    && Files.readString(hdr, StandardCharsets.US_ASCII)
                    .equals(header)) {
                return chunkId;
            }

            throw new IOException("Já existe um chunk com conteúdo diferente: " + chunkId);
        }

        Path temporaryBin = Files.createTempFile(chunksDirectory, "chunk-", ".tmp");
        Path temporaryHdr = Files.createTempFile(chunksDirectory, "header-", ".tmp");

        try {
            Files.write(temporaryBin, ciphertext);
            Files.writeString(
                    temporaryHdr,
                    header,
                    StandardCharsets.US_ASCII
            );

            moverAtomico(temporaryBin, bin);
            moverAtomico(temporaryHdr, hdr);

        } finally {
            Files.deleteIfExists(temporaryBin);
            Files.deleteIfExists(temporaryHdr);
        }

        return chunkId;
    }

    private static void moverAtomico(Path origem, Path destino)
            throws IOException {
        try {
            Files.move(
                    origem,
                    destino,
                    java.nio.file.StandardCopyOption.ATOMIC_MOVE
            );
        } catch (java.nio.file.AtomicMoveNotSupportedException e) {
            throw new IOException(
                    "O sistema de ficheiros não suporta persistência atómica.",
                    e
            );
        }
    }

    private static String sha256(byte[] dados) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(dados)
            );
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 não disponível.", e);
        }
    }

    public Path getChunksDirectory() {
        return chunksDirectory;
    }


    public synchronized long getEspacoUsadoBytes() throws IOException {
        long total = 0;

        try (var ficheiros = Files.list(chunksDirectory)) {
            for (Path ficheiro : ficheiros.toList()) {
                String nome = ficheiro.getFileName().toString();

                if (Files.isRegularFile(ficheiro)
                        && (nome.endsWith(".bin") || nome.endsWith(".hdr"))) {
                    total = Math.addExact(total, Files.size(ficheiro));
                }
            }
        }

        return total;
    }

}
