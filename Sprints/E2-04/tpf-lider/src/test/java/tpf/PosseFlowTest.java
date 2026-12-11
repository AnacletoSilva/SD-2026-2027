package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PosseFlowTest {

    private static String chunkValido(int seed) throws Exception {
        byte[] input = ("chunk-" + seed).getBytes(StandardCharsets.UTF_8);
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(input);
        return HexFormat.of().formatHex(digest);
    }

    private static byte[] calcularDigestPosse(byte[] nonce, byte[] fatia) {
        return new Wire.PosseQuestion(
                "posse-digest",
                "0".repeat(64),
                0L,
                fatia.length,
                nonce
        ).computeDigest(fatia);
    }

    private static void registarDesafioEmArquivoLider(
            String chunkId,
            long inicio,
            int comprimento,
            byte[] nonce,
            byte[] digestEsperado
    ) throws Exception {
        Path desafiosPath = Path.of("dados-lider", "desafios.txt");
        Files.createDirectories(desafiosPath.getParent());
        String linha = chunkId + ";"
                + inicio + ";"
                + comprimento + ";"
                + Base64.getEncoder().encodeToString(nonce) + ";"
                + Base64.getEncoder().encodeToString(digestEsperado)
                + System.lineSeparator();
        Files.writeString(
                desafiosPath,
                linha,
                StandardCharsets.UTF_8,
                Files.exists(desafiosPath)
                        ? java.nio.file.StandardOpenOption.APPEND
                        : java.nio.file.StandardOpenOption.CREATE
        );
    }

    @Test
    void deveValidarProvaPosseValidaEConsumirDesafio(@TempDir Path tempDir) throws Exception {
        LeaderBot bot = new LeaderBot("123456789012345678");
        bot.setTtlDesafioMillis(10_000L);

        String chunkId = chunkValido(1);
        byte[] nonce = new byte[12];
        Arrays.fill(nonce, (byte) 0x42);

        byte[] bytesChunk = new byte[2048];
        for (int i = 0; i < bytesChunk.length; i++) {
            bytesChunk[i] = (byte) (i & 0xFF);
        }

        Path chunksDir = tempDir.resolve("chunks");
        Files.createDirectories(chunksDir);
        Files.write(chunksDir.resolve(chunkId + ".bin"), bytesChunk);
        String header = "1;"
                + Base64.getEncoder().encodeToString("salt-teste".getBytes(StandardCharsets.UTF_8)) + ";"
                + Base64.getEncoder().encodeToString(nonce);
        Files.writeString(chunksDir.resolve(chunkId + ".hdr"), header, StandardCharsets.US_ASCII);

        bot.setFornecedorChunkPosse(id -> {
            if (!chunkId.equals(id)) {
                return null;
            }
            byte[] raw = Files.readAllBytes(chunksDir.resolve(id + ".bin"));
            return new LeaderBot.DadosChunkPosse(
                    raw.length == 0 ? new byte[0] : nonce,
                    raw
            );
        });

        long inicio = 128L;
        int comprimento = 1024;
        byte[] fatia = Arrays.copyOfRange(bytesChunk, (int) inicio, (int) inicio + comprimento);
        assertTrue(comprimento <= Wire.DESAFIO_BYTES);
        byte[] digestCorreto = calcularDigestPosse(nonce, fatia);

        registarDesafioEmArquivoLider(chunkId, inicio, comprimento, nonce, digestCorreto);

        int enviados = bot.executarVerificacaoPossePeriodica(
                Map.of("replica-1", Set.of(chunkId))
        );
        assertEquals(1, enviados);
        assertEquals(1, bot.contarDesafiosPendentes());

        String pedido = "posse-teste-1";
        bot.registarDesafioPosse(new LeaderBot.DesafioPossePendente(
                "replica-1",
                pedido,
                chunkId,
                inicio,
                comprimento,
                nonce,
                digestCorreto
        ));

        String respostaPosse = new Wire.Posse(
                "replica-1",
                pedido,
                digestCorreto
        ).encode();

        assertTrue(bot.processarPosse("replica-1", respostaPosse));
        // Segunda submissão do mesmo desafio deve falhar (desafio já consumido)
        assertFalse(bot.processarPosse("replica-1", respostaPosse));
    }

    @Test
    void deveRejeitarDigestInvalidoEDesafiosExpirados() throws Exception {
        LeaderBot bot = new LeaderBot("123456789012345678");
        AtomicLong agora = new AtomicLong(1_700_000_000_000L);
        bot.setClock(Clock.fixed(Instant.ofEpochMilli(agora.get()), ZoneOffset.UTC));
        bot.setTtlDesafioMillis(5_000L);

        String chunkId = chunkValido(2);
        byte[] nonce = "0123456789ab".getBytes(StandardCharsets.US_ASCII);
        byte[] fatia = "dados-de-teste".getBytes(StandardCharsets.UTF_8);
        byte[] digestCorreto = calcularDigestPosse(nonce, fatia);

        byte[] digestErrado = digestCorreto.clone();
        digestErrado[0] ^= 0xFF;

        bot.registarDesafioPosse(new LeaderBot.DesafioPossePendente(
                "replica-1",
                "posse-hash-errado",
                chunkId,
                0L,
                fatia.length,
                nonce,
                digestCorreto,
                agora.get(),
                agora.get() + 5_000L
        ));

        String msgHashErrado = new Wire.Posse(
                "replica-1",
                "posse-hash-errado",
                digestErrado
        ).encode();

        assertFalse(bot.processarPosse("replica-1", msgHashErrado));

        bot.registarDesafioPosse(new LeaderBot.DesafioPossePendente(
                "replica-1",
                "posse-expirado",
                chunkId,
                0L,
                fatia.length,
                nonce,
                digestCorreto,
                agora.get(),
                agora.get() + 5_000L
        ));

        String msgExpirada = new Wire.Posse(
                "replica-1",
                "posse-expirado",
                digestCorreto
        ).encode();

        bot.setClock(Clock.fixed(Instant.ofEpochMilli(agora.get() + 6_000L), ZoneOffset.UTC));
        assertFalse(bot.processarPosse("replica-1", msgExpirada));
        assertEquals(0, bot.contarDesafiosPendentes());
    }
}