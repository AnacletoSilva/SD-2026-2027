
package tpf.replica;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Set;
import java.util.TreeSet;

public final class ReplicaStorage {

    private final Path chunksDirectory;
    private final long quotaBytes;

    public long getQuotaBytes() {
        return quotaBytes;
    }

    public ReplicaStorage(Path dataDirectory, long quotaBytes)
            throws IOException {

        if (dataDirectory == null) {
            throw new IllegalArgumentException("Diretório inválido.");
        }

        if (quotaBytes <= 0) {
            throw new IllegalArgumentException("A quota tem de ser positiva.");
        }

        this.chunksDirectory = dataDirectory.resolve("chunks");
        this.quotaBytes = quotaBytes;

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

        // Verificar a quota antes de persistir o chunk.
        long usados = getEspacoUsadoBytes();
        long tamanhoHeader = header.getBytes(StandardCharsets.US_ASCII).length;
        long tamanhoNecessario;

        try {
            tamanhoNecessario = Math.addExact(ciphertext.length, tamanhoHeader);
            long total = Math.addExact(usados, tamanhoNecessario);

            if (total > quotaBytes) {
                throw new IllegalArgumentException(
                        "QUOTA: armazenamento insuficiente. Usados="
                                + usados + ", necessário=" + tamanhoNecessario
                                + ", quota=" + quotaBytes
                );
            }
        } catch (ArithmeticException e) {
            throw new IOException("Overflow ao calcular espaço de armazenamento.", e);
        }

        Path temporaryBin = Files.createTempFile(
                chunksDirectory, "chunk-", ".tmp"
        );

        Path temporaryHdr = Files.createTempFile(
                chunksDirectory, "header-", ".tmp"
        );

        boolean binPersistido = false;

        try {
            Files.write(temporaryBin, ciphertext);

            Files.writeString(
                    temporaryHdr,
                    header,
                    StandardCharsets.US_ASCII
            );

            moverAtomico(temporaryBin, bin);
            binPersistido = true;

            moverAtomico(temporaryHdr, hdr);

        } catch (IOException | RuntimeException e) {

            // Evitar deixar um .bin órfão se a escrita do .hdr falhar.
            if (binPersistido) {
                try {
                    Files.deleteIfExists(bin);
                } catch (IOException cleanupError) {
                    e.addSuppressed(cleanupError);
                }
            }

            throw e;

        } finally {
            Files.deleteIfExists(temporaryBin);
            Files.deleteIfExists(temporaryHdr);
        }

        return chunkId;
    }

    /**
     * Lista chunks que possuem os dois ficheiros persistidos.
     */
    public synchronized Set<String> listarChunks() throws IOException {
        Set<String> chunks = new TreeSet<>();

        try (var ficheiros = Files.list(chunksDirectory)) {
            for (Path ficheiro : ficheiros.toList()) {

                String nome = ficheiro.getFileName().toString();

                if (!nome.endsWith(".bin") || !Files.isRegularFile(ficheiro)) {
                    continue;
                }

                String chunkId = nome.substring(0, nome.length() - 4);

                if (!chunkId.matches("[0-9a-f]{64}")) {
                    continue;
                }

                Path header = chunksDirectory.resolve(chunkId + ".hdr");

                if (Files.isRegularFile(header)) {
                    chunks.add(chunkId);
                }
            }
        }

        return Set.copyOf(chunks);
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
