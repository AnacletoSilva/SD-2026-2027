
package tpf.replica;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.*;

class ReplicaIdentityTest {

    @TempDir
    Path tempDir;

    @Test
    void deveCriarEGuardarIdentidade() throws Exception {
        ReplicaIdentity identity = ReplicaIdentity.loadOrCreate(
                "replica-01",
                tempDir
        );

        assertEquals("replica-01", identity.getId());
        assertTrue(tempDir.resolve("public.key").toFile().exists());
        assertTrue(tempDir.resolve("private.key").toFile().exists());
        assertFalse(identity.getPublicKeyBase64().isBlank());
    }

    @Test
    void deveManterAsChavesAposReiniciar() throws Exception {
        ReplicaIdentity first = ReplicaIdentity.loadOrCreate(
                "replica-01",
                tempDir
        );

        ReplicaIdentity second = ReplicaIdentity.loadOrCreate(
                "replica-01",
                tempDir
        );

        assertEquals(
                first.getPublicKeyBase64(),
                second.getPublicKeyBase64()
        );
    }

    @Test
    void deveAssinarDesafioComEd25519() throws Exception {
        ReplicaIdentity identity = ReplicaIdentity.loadOrCreate(
                "replica-01",
                tempDir
        );

        String nonce = Base64.getEncoder().encodeToString(
                new byte[32]
        );

        String signatureBase64 = identity.assinarDesafio(nonce);

        byte[] publicBytes = Base64.getDecoder().decode(
                identity.getPublicKeyBase64()
        );

        var publicKey = KeyFactory.getInstance("Ed25519")
                .generatePublic(new X509EncodedKeySpec(publicBytes));

        String message = "tpf-registo|replica-01|" + nonce;

        Signature verifier = Signature.getInstance("Ed25519");
        verifier.initVerify(publicKey);
        verifier.update(message.getBytes(java.nio.charset.StandardCharsets.UTF_8));

        assertTrue(
                verifier.verify(Base64.getDecoder().decode(signatureBase64))
        );
    }

    @Test
    void deveRejeitarIdInvalido() {
        assertThrows(
                IllegalArgumentException.class,
                () -> ReplicaIdentity.loadOrCreate("../replica", tempDir)
        );
    }
}
