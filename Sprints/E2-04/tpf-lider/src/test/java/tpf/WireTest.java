package tpf;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class WireTest {
    @TempDir Path temp;

    @Test void createsAndReloadsMasterKey() throws Exception {
        Path key = temp.resolve("master.key");
        byte[] created = Wire.loadOrCreateMasterKey(key);
        byte[] reloaded = Wire.loadOrCreateMasterKey(key);

        assertEquals(32, created.length);
        assertArrayEquals(created, reloaded);
    }

    @Test void rejectsWrongSizedMasterKey() throws Exception {
        Path key = temp.resolve("master.key");
        Files.write(key, new byte[31]);
        assertThrows(IllegalArgumentException.class, () -> Wire.loadOrCreateMasterKey(key));
    }

    @Test void fetchRoundTrip() {
        Wire.Fetch original = new Wire.Fetch("pedido-1", "chunk-1");
        Wire.Fetch decoded = Wire.Fetch.decode(original.encode());

        assertEquals(original, decoded);
    }

    @Test void deleteRoundTrip() {
        Wire.Delete original = new Wire.Delete("chunk-1");
        Wire.Delete decoded = Wire.Delete.decode(original.encode());

        assertEquals(original, decoded);
    }

    @Test void inventoryRoundTripAndCountValidation() {
        Wire.Inventario original =
                new Wire.Inventario("A", "pedido-1", List.of("chunk-1", "chunk-2"));
        Wire.Inventario decoded = Wire.Inventario.decode(original.encode());

        assertEquals(original, decoded);
        assertThrows(
                IllegalArgumentException.class,
                () -> Wire.Inventario.decode("INVENTARIO;A;pedido-1;2;chunk-1")
        );
    }

    @Test void dataRoundTrip() {
        Wire.Data original = new Wire.Data(
                "A",
                "pedido-1",
                "chunk-1",
                1,
                new byte[]{1, 2},
                new byte[]{3, 4},
                new byte[]{5, 6}
        );
        Wire.Data decoded = Wire.Data.decode(original.encode());

        assertEquals(original.replica(), decoded.replica());
        assertEquals(original.pedido(), decoded.pedido());
        assertEquals(original.chunkId(), decoded.chunkId());
        assertEquals(original.versaoChave(), decoded.versaoChave());
        assertArrayEquals(original.salt(), decoded.salt());
        assertArrayEquals(original.nonce(), decoded.nonce());
        assertArrayEquals(original.dados(), decoded.dados());
    }

    @Test void possessionMessagesRoundTrip() {
        Wire.PosseQuestion question = new Wire.PosseQuestion(
                "pedido-1",
                "chunk-1",
                10,
                1024,
                new byte[]{7, 8}
        );
        Wire.PosseQuestion decodedQuestion =
                Wire.PosseQuestion.decode(question.encode());

        assertEquals(question.pedido(), decodedQuestion.pedido());
        assertEquals(question.chunkId(), decodedQuestion.chunkId());
        assertEquals(question.inicio(), decodedQuestion.inicio());
        assertEquals(question.comprimento(), decodedQuestion.comprimento());
        assertArrayEquals(question.nonce(), decodedQuestion.nonce());

        Wire.Posse possession = new Wire.Posse(
                "A",
                "pedido-1",
                new byte[32]
        );
        Wire.Posse decodedPossession = Wire.Posse.decode(possession.encode());

        assertEquals(possession.replica(), decodedPossession.replica());
        assertEquals(possession.pedido(), decodedPossession.pedido());
        assertArrayEquals(possession.sha256Digest(), decodedPossession.sha256Digest());
    }

    @Test void manifestMessagesRoundTrip() {
        Wire.ManifestoQuestion question =
                new Wire.ManifestoQuestion("pedido-1");
        assertEquals(
                question,
                Wire.ManifestoQuestion.decode(question.encode())
        );

        Wire.Manifesto original = new Wire.Manifesto(
                3,
                "manifesto-chunk",
                1,
                new byte[]{1},
                new byte[]{2},
                new byte[]{3}
        );
        Wire.Manifesto decoded = Wire.Manifesto.decode(original.encode());

        assertEquals(original.versao(), decoded.versao());
        assertEquals(original.chunkId(), decoded.chunkId());
        assertEquals(original.versaoChave(), decoded.versaoChave());
        assertArrayEquals(original.salt(), decoded.salt());
        assertArrayEquals(original.nonce(), decoded.nonce());
        assertArrayEquals(original.dados(), decoded.dados());
    }

    @Test void rejectsInvalidFieldCountsAndBase64() {
        assertThrows(
                IllegalArgumentException.class,
                () -> Wire.Fetch.decode("FETCH;pedido")
        );
        assertThrows(
                IllegalArgumentException.class,
                () -> Wire.Data.decode(
                        "DATA;A;pedido;chunk;1;AA;!;AA"
                )
        );
    }
}
