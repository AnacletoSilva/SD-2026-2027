
package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;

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
    public static final int R = property("tpf.r", 3);
    public static final int W_MIN = property("tpf.wMin", 2);
    public static final int ACK_TIMEOUT_MS = property("tpf.ackTimeoutMs", 4000);
    public static final int MAX_RONDAS = property("tpf.maxRondas", 3);

    // Configuração da colocação
    public static final int MARGEM_BYTES = property("tpf.margemBytes", 65536);
    public static final double ALFA = doubleProperty("tpf.alfa", 1.0);

    // Configuração da reconexão
    public static final int BACKOFF_MIN_MS = property("tpf.backoffMinMs", 1000);
    public static final int BACKOFF_MAX_MS = property("tpf.backoffMaxMs", 30000);

    private Wire() {}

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

    // Maioria necessária para considerar a replicação confirmada
    public static int maioria() {
        return R / 2 + 1;
    }

    static {
        if (W_MIN > R) {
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

    // Número mínimo de ACKs necessários
    public static int acksNecessarios() {
        return Math.max(W_MIN, maioria());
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
