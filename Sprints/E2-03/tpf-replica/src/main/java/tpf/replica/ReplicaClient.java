
package tpf.replica;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public class ReplicaClient {

    private static final long BACKOFF_INICIAL_MS = 1_000;
    private static final long BACKOFF_MAXIMO_MS = 30_000;

    public static void main(String[] args) throws Exception {

        if (args.length < 3 || args.length > 4) {
            System.err.println(
                    "Utilização: ReplicaClient <id> <url> <quotaBytes> [token]"
            );
            return;
        }

        String id = args[0];
        String address = args[1];

        long quotaBytes;

        try {
            quotaBytes = Long.parseLong(args[2]);

            if (quotaBytes <= 0) {
                throw new NumberFormatException();
            }

        } catch (NumberFormatException e) {
            System.err.println("A quota tem de ser um número positivo.");
            return;
        }

        String token = args.length == 4 ? args[3] : null;

        Path dataDirectory = Path.of("dados-replica", id);
        ReplicaEventLogger eventLogger =
                new ReplicaEventLogger(dataDirectory, id);

        ReplicaIdentity identity = ReplicaIdentity.loadOrCreate(
                id,
                dataDirectory
        );

        URI serverUri = URI.create(address);

        System.out.println("A iniciar réplica: " + id);
        System.out.println("Servidor: " + address);
        System.out.println("Quota: " + quotaBytes + " bytes");

        AtomicReference<ReplicaConnection> ligacaoAtiva =
                new AtomicReference<>();

        AtomicBoolean aEncerrar = new AtomicBoolean(false);

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    aEncerrar.set(true);

                    ReplicaConnection connection = ligacaoAtiva.getAndSet(null);

                    if (connection != null && connection.isOpen()) {
                        System.out.println(
                                "A encerrar ligação da réplica..."
                        );

                        connection.close();

                        try {
                            connection.awaitClose();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }, "replica-shutdown")
        );

        long backoffMs = BACKOFF_INICIAL_MS;

        while (!Thread.currentThread().isInterrupted()
                && !aEncerrar.get()) {

            ReplicaConnection connection = new ReplicaConnection(
                    serverUri,
                    identity,
                    token,
                    dataDirectory,
                    quotaBytes,
                    eventLogger
            );

            try {
                System.out.println("A tentar estabelecer ligação ao líder...");

                ligacaoAtiva.set(connection);
                boolean connected = connection.connectBlocking();

                if (!connected) {
                    System.err.println("Não foi possível estabelecer ligação.");
                } else {
                    System.out.println("Ligação estabelecida.");

                    // O token só é necessário no primeiro registo.
                    if (Files.exists(dataDirectory.resolve("registered.flag"))) {
                        token = null;
                    }

                    connection.awaitClose();

                    System.out.println("Ligação perdida. Será tentada novamente.");
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;

            } catch (Exception e) {
                System.err.println(
                        "Erro na ligação: " + e.getMessage()
                );

            } finally {
                ligacaoAtiva.compareAndSet(connection, null);

                if (connection.isOpen()) {
                    connection.close();
                }
            }

            if (Thread.currentThread().isInterrupted()
                    || aEncerrar.get()) {
                break;
            }

            System.out.println(
                    "Nova tentativa em " + backoffMs + " ms."
            );

            try {
                eventLogger.registar("RELIGAR " + backoffMs);
            } catch (IOException e) {
                System.err.println(
                        "Não foi possível registar a reconexão: " + e.getMessage()
                );
            }

            try {
                Thread.sleep(backoffMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }

            backoffMs = Math.min(
                    backoffMs * 2,
                    BACKOFF_MAXIMO_MS
            );
        }

        System.out.println("Cliente da réplica terminado.");
    }
}
