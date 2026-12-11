package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecoveryForaDeOrdemTest {

    @TempDir
    Path tempDir;

    private static String sha256Hex(byte[] dados) throws Exception {
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        return HexFormat.of().formatHex(md.digest(dados));
    }

    @Test
    void deveOrdenarGlobalmentePorLsnQuandoChunksERegistosVemForaDeOrdem() throws Exception {
        Catalog catalog = new Catalog(tempDir.resolve("catalogo.txt"));
        ReplicaRegistry registry = new ReplicaRegistry();

        long agora = 1_700_000_000_000L;
        Clock clock = Clock.fixed(Instant.ofEpochMilli(agora), ZoneOffset.UTC);

        byte[] payloadChunkAlto = "chunk-20-30".getBytes(StandardCharsets.UTF_8);
        byte[] payloadChunkBaixo = "chunk-10-15".getBytes(StandardCharsets.UTF_8);

        String chunkIdAlto = sha256Hex(payloadChunkAlto);
        String chunkIdBaixo = sha256Hex(payloadChunkBaixo);

        // Chunks adicionados fora de ordem ao catálogo (20..30 antes de 10..15)
        catalog.adicionar(chunkIdAlto, 20L, 30L, payloadChunkAlto.length);
        catalog.adicionar(chunkIdBaixo, 10L, 15L, payloadChunkBaixo.length);

        registry.registarReplica("r1");
        registry.onHeartbeat("r1", 100L, 10_000L, agora);
        catalog.confirmar(chunkIdAlto, "r1");
        catalog.confirmar(chunkIdBaixo, "r1");

        AtomicReference<Recovery> recoveryRef = new AtomicReference<>();

        Recovery recovery = new Recovery(
                catalog,
                registry,
                (destino, msg) -> {
                    Wire.Fetch fetch = Wire.Fetch.decode(msg);
                    byte[] dados = fetch.chunkId().equals(chunkIdAlto)
                            ? payloadChunkAlto
                            : payloadChunkBaixo;
                    String dataMsg = new Wire.Data(
                            "r1",
                            fetch.pedido(),
                            fetch.chunkId(),
                            1,
                            new byte[]{1, 2, 3, 4},
                            new byte[]{5, 6, 7, 8},
                            dados
                    ).encode();
                    boolean aceite = recoveryRef.get().processarMensagemData("r1", dataMsg);
                    assertTrue(aceite, "Resposta DATA deve ser correlacionada com o pedido FETCH");
                },
                null,
                clock,
                1_000L
        );
        recoveryRef.set(recovery);

        // Registos dentro de cada chunk devolvidos propositadamente fora de ordem
        Recovery.DecifradorChunk<String> decifradorForaDeOrdem = (entrada, data, de, ate) -> {
            if (entrada.chunkId().equals(chunkIdAlto)) {
                return List.of("22;t;u;c;m22", "20;t;u;c;m20", "21;t;u;c;m21");
            }
            return List.of("15;t;u;c;m15", "11;t;u;c;m11", "10;t;u;c;m10");
        };

        Recovery.ResultadoRecuperacao<String> res = recovery.recuperar(
                10L,
                22L,
                decifradorForaDeOrdem,
                null
        );

        assertNotNull(res);
        assertEquals(
                List.of(
                        "10;t;u;c;m10",
                        "11;t;u;c;m11",
                        "15;t;u;c;m15",
                        "20;t;u;c;m20",
                        "21;t;u;c;m21",
                        "22;t;u;c;m22"
                ),
                res.registos()
        );
        assertEquals(List.of(new Recovery.LacunaLsn(12L, 14L), new Recovery.LacunaLsn(16L, 19L)), res.lacunas());
        assertEquals(Set.of(), Set.copyOf(res.chunksSemReplicaDisponivel()));
    }
}