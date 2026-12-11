package tpf.replica;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;

public final class HeartbeatPublisher implements AutoCloseable {

    private static final long PERIODO_MS = 2_000;

    private final ReplicaConnection connection;
    private final LongSupplier usadosSupplier;
    private final IntSupplier versaoManifestoSupplier;
    private final long quotaBytes;

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread thread = new Thread(r, "replica-heartbeat");
                thread.setDaemon(true);
                return thread;
            });

    private volatile boolean iniciado = false;

    public HeartbeatPublisher(
            ReplicaConnection connection,
            LongSupplier usadosSupplier,
            long quotaBytes
    ) {
        this(
                connection,
                usadosSupplier,
                quotaBytes,
                connection == null ? () -> 0 : connection::getVersaoManifesto
        );
    }

    public HeartbeatPublisher(
            ReplicaConnection connection,
            LongSupplier usadosSupplier,
            long quotaBytes,
            IntSupplier versaoManifestoSupplier
    ) {
        if (connection == null || usadosSupplier == null || versaoManifestoSupplier == null) {
            throw new IllegalArgumentException("Os argumentos não podem ser null.");
        }
        if (quotaBytes <= 0) {
            throw new IllegalArgumentException("A quota tem de ser positiva.");
        }

        this.connection = connection;
        this.usadosSupplier = usadosSupplier;
        this.quotaBytes = quotaBytes;
        this.versaoManifestoSupplier = versaoManifestoSupplier;
    }

    public synchronized void iniciar() {
        if (iniciado) {
            return;
        }

        iniciado = true;
        scheduler.scheduleAtFixedRate(
                this::enviarHeartbeat,
                0,
                PERIODO_MS,
                TimeUnit.MILLISECONDS
        );
    }

    private void enviarHeartbeat() {
        try {
            long usados = usadosSupplier.getAsLong();
            int versaoManifesto = versaoManifestoSupplier.getAsInt();

            if (usados < 0 || usados > quotaBytes || versaoManifesto < 0) {
                System.err.println("Valores inválidos no heartbeat.");
                return;
            }

            String mensagem = "HB;"
                    + connection.getReplicaId() + ";"
                    + usados + ";"
                    + quotaBytes + ";"
                    + versaoManifesto;
            connection.publicarParaLider(mensagem);

            System.out.println(
                    "Heartbeat enviado: usados=" + usados +
                            " bytes, quota=" + quotaBytes +
                            " bytes, manifesto=" + versaoManifesto
            );

        } catch (RuntimeException e) {
            // Uma falha num heartbeat não deve cancelar os envios seguintes.
            System.err.println("Falha ao enviar heartbeat: " + e.getMessage());
        }
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}