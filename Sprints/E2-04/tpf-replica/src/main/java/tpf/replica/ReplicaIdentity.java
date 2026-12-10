
package tpf.replica;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.*;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Objects;
import java.util.regex.Pattern;
import java.nio.file.AtomicMoveNotSupportedException;

public final class ReplicaIdentity {

    private static final String ALGORITHM = "Ed25519";
    private static final String SIGNATURE_PREFIX = "tpf-registo|";

    private static final Pattern ID_PATTERN =
            Pattern.compile("[a-zA-Z0-9_-]{1,64}");

    private final String id;
    private final KeyPair keyPair;

    private ReplicaIdentity(String id, KeyPair keyPair) {
        this.id = id;
        this.keyPair = keyPair;
    }

    public static ReplicaIdentity loadOrCreate(
            String id,
            Path directory
    ) throws GeneralSecurityException, IOException {

        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(directory, "directory");

        if (!ID_PATTERN.matcher(id).matches()) {
            throw new IllegalArgumentException("ID de réplica inválido");
        }

        Files.createDirectories(directory);

        Path publicFile = directory.resolve("public.key");
        Path privateFile = directory.resolve("private.key");

        boolean hasPublic = Files.exists(publicFile);
        boolean hasPrivate = Files.exists(privateFile);

        if (hasPublic != hasPrivate) {
            throw new IOException(
                    "Armazenamento de identidade incompleto. "
                            + "As duas chaves devem existir."
            );
        }

        if (hasPublic) {
            return load(id, publicFile, privateFile);
        }

        KeyPairGenerator generator =
                KeyPairGenerator.getInstance(ALGORITHM);

        KeyPair pair = generator.generateKeyPair();

        writeAtomically(privateFile, pair.getPrivate().getEncoded());
        writeAtomically(publicFile, pair.getPublic().getEncoded());

        return new ReplicaIdentity(id, pair);
    }

    private static ReplicaIdentity load(
            String id,
            Path publicFile,
            Path privateFile
    ) throws GeneralSecurityException, IOException {

        KeyFactory factory = KeyFactory.getInstance(ALGORITHM);

        byte[] publicBytes = Files.readAllBytes(publicFile);
        byte[] privateBytes = Files.readAllBytes(privateFile);

        PublicKey publicKey = factory.generatePublic(
                new X509EncodedKeySpec(publicBytes)
        );

        PrivateKey privateKey = factory.generatePrivate(
                new PKCS8EncodedKeySpec(privateBytes)
        );

        KeyPair pair = new KeyPair(publicKey, privateKey);

        // Verifica que a chave privada corresponde à chave pública.
        byte[] challenge = "identity-check".getBytes(StandardCharsets.UTF_8);

        Signature signer = Signature.getInstance(ALGORITHM);
        signer.initSign(privateKey);
        signer.update(challenge);

        byte[] signed = signer.sign();

        Signature verifier = Signature.getInstance(ALGORITHM);
        verifier.initVerify(publicKey);
        verifier.update(challenge);

        if (!verifier.verify(signed)) {
            throw new GeneralSecurityException(
                    "As chaves pública e privada não correspondem"
            );
        }

        return new ReplicaIdentity(id, pair);
    }

    private static void writeAtomically(
            Path destination,
            byte[] content
    ) throws IOException {

        Path temporary = Files.createTempFile(
                destination.getParent(),
                "identity-",
                ".tmp"
        );

        try {
            Files.write(temporary, content);

            try {
                Files.move(
                        temporary,
                        destination,
                        StandardCopyOption.ATOMIC_MOVE
                );
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(
                        temporary,
                        destination,
                        StandardCopyOption.REPLACE_EXISTING
                );
            }
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    public String getId() {
        return id;
    }

    public String getPublicKeyBase64() {
        return Base64.getEncoder().encodeToString(
                keyPair.getPublic().getEncoded()
        );
    }

    public String assinarDesafio(String nonceBase64)
            throws GeneralSecurityException {

        Objects.requireNonNull(nonceBase64, "nonceBase64");

        String message = SIGNATURE_PREFIX + id + "|" + nonceBase64;

        Signature signature = Signature.getInstance(ALGORITHM);
        signature.initSign(keyPair.getPrivate());
        signature.update(message.getBytes(StandardCharsets.UTF_8));

        return Base64.getEncoder().encodeToString(signature.sign());
    }
}
