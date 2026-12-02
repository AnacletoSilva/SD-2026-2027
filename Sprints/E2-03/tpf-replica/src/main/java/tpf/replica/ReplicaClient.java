
package tpf.replica;

import java.net.URI;
import java.nio.file.Path;

public class ReplicaClient {

    public static void main(String[] args) throws Exception {

        if (args.length < 1) {
            System.err.println(
                    "Utilização: ReplicaClient <id> [token] [endereco]"
            );
            return;
        }

        String id = args[0];

        String token = args.length >= 2 ? args[1] : null;

        String address = args.length >= 3
                ? args[2]
                : "ws://localhost:8765";

        Path dataDirectory = Path.of("dados-replica", id);

        ReplicaIdentity identity = ReplicaIdentity.loadOrCreate(
                id,
                dataDirectory
        );

        ReplicaConnection connection = new ReplicaConnection(
                URI.create(address),
                identity,
                token,
                dataDirectory
        );

        System.out.println("A iniciar réplica: " + id);
        System.out.println("Servidor: " + address);

        boolean connected = connection.connectBlocking();

        if (!connected) {
            System.err.println("Não foi possível estabelecer ligação.");
            return;
        }

        connection.awaitClose();
    }
}
