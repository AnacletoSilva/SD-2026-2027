
package tpf;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

public final class Placement {

    private Placement() {}

    public static List<ReplicaRegistry.ReplicaSnapshot> choose(
            String chunkId,
            long tamanho,
            int count,
            List<ReplicaRegistry.ReplicaSnapshot> vivas,
            Set<String> exclude
    ) {
        if (chunkId == null || chunkId.isBlank()) {
            throw new IllegalArgumentException("chunkId inválido.");
        }

        if (tamanho <= 0 || count <= 0) {
            throw new IllegalArgumentException(
                    "Tamanho e count devem ser positivos."
            );
        }

        if (vivas == null || exclude == null) {
            throw new IllegalArgumentException(
                    "Lista de réplicas ou exclusões nula."
            );
        }

        List<Candidato> candidatos = new ArrayList<>();

        for (ReplicaRegistry.ReplicaSnapshot replica : vivas) {
            if (replica.estado() == HeartbeatMonitor.Estado.MORTA) {
                continue;
            }

            if (exclude.contains(replica.id())) {
                continue;
            }

            long livre = replica.livre();

            if (livre < tamanho + (long) Wire.MARGEM_BYTES) {
                continue;
            }

            double u = calcularU(chunkId, replica.id());
            double score = Math.pow(livre, Wire.ALFA) / -Math.log(u);

            candidatos.add(new Candidato(replica, score));
        }

        candidatos.sort(
                Comparator.comparingDouble(Candidato::score)
                        .reversed()
                        .thenComparing(c -> c.replica().id())
        );

        return candidatos.stream()
                .limit(count)
                .map(Candidato::replica)
                .toList();
    }

    private static double calcularU(
            String chunkId,
            String replicaId
    ) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");

            byte[] hash = digest.digest(
                    (chunkId + "|" + replicaId)
                            .getBytes(StandardCharsets.UTF_8)
            );

            long primeiros53Bits =
                    ByteBuffer.wrap(hash).getLong() >>> 11;

            return (primeiros53Bits + 0.5) / 9007199254740992.0;

        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(
                    "SHA-256 não disponível.",
                    e
            );
        }
    }

    private record Candidato(
            ReplicaRegistry.ReplicaSnapshot replica,
            double score
    ) {}
}
