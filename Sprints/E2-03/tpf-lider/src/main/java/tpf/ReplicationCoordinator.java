
package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

public final class ReplicationCoordinator implements AutoCloseable {

    private static final class ChunkReplication {
        private final Set<String> tentadas = new HashSet<>();
        private final Map<String, Long> pendentes = new ConcurrentHashMap<>();
        private int rondas;
        private ScheduledFuture<?> timeout;
    }

    private final ReplicaRegistry registry;
    private final Catalog catalog;
    private final PubSubHub hub;
    private final Path sealedDirectory;
    private final long ackTimeoutMs;

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread thread = new Thread(r, "replication-timeouts");
                thread.setDaemon(true);
                return thread;
            });

    private final Map<String, ChunkReplication> replicacoes =
            new ConcurrentHashMap<>();

    public ReplicationCoordinator(
            ReplicaRegistry registry,
            Catalog catalog,
            PubSubHub hub,
            Path sealedDirectory
    ) {
        this(registry, catalog, hub, sealedDirectory, Wire.ACK_TIMEOUT_MS);
    }

    // Construtor configurável para testes.
    public ReplicationCoordinator(
            ReplicaRegistry registry,
            Catalog catalog,
            PubSubHub hub,
            Path sealedDirectory,
            long ackTimeoutMs
    ) {
        if (ackTimeoutMs <= 0) {
            throw new IllegalArgumentException("Timeout inválido.");
        }

        this.registry = registry;
        this.catalog = catalog;
        this.hub = hub;
        this.sealedDirectory = sealedDirectory;
        this.ackTimeoutMs = ackTimeoutMs;
    }

    /**
     * Inicia o processo de replicação de um chunk.
     */

    public List<String> iniciarReplicacao(String chunkId)
            throws IOException {

        Catalog.Entrada entrada = catalog.obter(chunkId);

        if (entrada == null) {
            throw new IllegalArgumentException(
                    "Chunk inexistente no catálogo: " + chunkId
            );
        }

        synchronized (replicacoes) {
            if (replicacoes.containsKey(chunkId)
                    || contarCopiasDisponiveis(entrada) >= Wire.R) {
                return List.of();
            }

            ChunkReplication estado = new ChunkReplication();
            estado.tentadas.addAll(entrada.replicas());
            replicacoes.put(chunkId, estado);

            synchronized (estado) {
                try {
                    return iniciarRonda(chunkId, estado);
                } catch (IOException | RuntimeException e) {
                    terminar(chunkId, estado);
                    throw e;
                }
            }
        }
    }

    /**
     * Inicia rondas até conseguir enviar STORE ou esgotar as tentativas.
     * Não utiliza recursividade.
     */
    private List<String> iniciarRonda(
            String chunkId,
            ChunkReplication estado
    ) throws IOException {

        while (true) {

            Catalog.Entrada entrada = catalog.obter(chunkId);

            if (entrada == null
                    || contarCopiasDisponiveis(entrada) >= Wire.R
                    || estado.rondas >= Wire.MAX_RONDAS) {
                terminar(chunkId, estado);
                return List.of();
            }

            int necessarias = Wire.R - contarCopiasDisponiveis(entrada);

            List<ReplicaRegistry.ReplicaSnapshot> escolhidas =
                    registry.reserveAndChoose(
                            chunkId,
                            entrada.tamanho(),
                            necessarias,
                            estado.tentadas
                    );

            estado.rondas++;

            if (escolhidas.isEmpty()) {
                terminar(chunkId, estado);
                return List.of();
            }

            String mensagem;

            try {
                Path bin = sealedDirectory.resolve(chunkId + ".bin");
                Path hdr = sealedDirectory.resolve(chunkId + ".hdr");

                if (!Files.exists(bin) || !Files.exists(hdr)) {
                    throw new IOException(
                            "Ficheiros do chunk não encontrados: " + chunkId
                    );
                }

                byte[] ciphertext = Files.readAllBytes(bin);

                String[] header = Files.readString(
                        hdr,
                        StandardCharsets.US_ASCII
                ).trim().split(";", -1);

                if (header.length != 3) {
                    throw new IOException("Cabeçalho do chunk inválido.");
                }

                mensagem = "STORE;"
                        + chunkId + ";"
                        + ciphertext.length + ";"
                        + header[0] + ";"
                        + header[1] + ";"
                        + header[2] + ";"
                        + Base64.getEncoder().encodeToString(ciphertext);

            } catch (IOException | RuntimeException e) {
                escolhidas.forEach(r ->
                        registry.libertar(r.id(), entrada.tamanho())
                );
                throw e;
            }

            List<String> enviadas = new ArrayList<>();

            for (ReplicaRegistry.ReplicaSnapshot replica : escolhidas) {

                String replicaId = replica.id();

                estado.tentadas.add(replicaId);
                estado.pendentes.put(replicaId, entrada.tamanho());

                try {
                    hub.publish("tpf-r-" + replicaId, mensagem);
                    enviadas.add(replicaId);

                } catch (RuntimeException e) {
                    estado.pendentes.remove(replicaId);
                    registry.libertar(replicaId, entrada.tamanho());
                }
            }

            if (estado.pendentes.isEmpty()) {
                // Todos os envios falharam. Tentar outra ronda.
                continue;
            }

            estado.timeout = scheduler.schedule(
                    () -> processarTimeout(chunkId, estado),
                    ackTimeoutMs,
                    TimeUnit.MILLISECONDS
            );

            return List.copyOf(enviadas);
        }
    }


    /**
     * Processa um ACK de uma réplica autenticada.
     */
    public boolean processarMensagem(
            String replicaId,
            String mensagem
    ) throws IOException {

        if (replicaId == null || mensagem == null) {
            return false;
        }

        String[] partes = mensagem.split(";", -1);

        if (partes.length != 4 || !"ACK".equals(partes[0])) {
            return false;
        }

        String idDeclarado = partes[1];
        String chunkId = partes[2];
        String hash = partes[3];

        // O ID declarado tem de corresponder à ligação autenticada.
        if (!replicaId.equals(idDeclarado)) {
            return false;
        }

        // O hash recebido tem de corresponder ao identificador do chunk.
        if (!chunkId.equals(hash)) {
            return false;
        }

        ChunkReplication estado = replicacoes.get(chunkId);

        if (estado == null) {
            return false;
        }

        synchronized (estado) {

            Long tamanho = estado.pendentes.get(replicaId);

            if (tamanho == null) {
                return false;
            }

            registry.confirmarReserva(replicaId, tamanho);

            boolean inventarioAtualizado = false;

            try {
                registry.adicionarChunkInventario(replicaId, chunkId);
                inventarioAtualizado = true;

                catalog.confirmar(chunkId, replicaId);

            } catch (IOException | RuntimeException e) {

                if (inventarioAtualizado) {
                    registry.removerChunkInventario(replicaId, chunkId);
                }

                registry.reverterConfirmacao(replicaId, tamanho);
                throw e;
            }

            estado.pendentes.remove(replicaId);

            Catalog.Entrada entrada = catalog.obter(chunkId);

            if (entrada != null
                    && contarCopiasDisponiveis(entrada) >= Wire.R) {
                terminar(chunkId, estado);
                return true;
            }

            if (estado.pendentes.isEmpty()) {
                cancelarTimeout(estado);

                // Todas as réplicas desta ronda responderam.
                // Se ainda faltarem cópias, tentar outra ronda.
                iniciarRonda(chunkId, estado);
            }

            return true;
        }
    }

    /**
     * Executado quando termina o prazo de espera pelos ACKs.
     */
    private void processarTimeout(
            String chunkId,
            ChunkReplication estado
    ) {

        synchronized (estado) {

            if (replicacoes.get(chunkId) != estado) {
                return;
            }

            for (Map.Entry<String, Long> pendente :
                    estado.pendentes.entrySet()) {

                String replicaId = pendente.getKey();
                long tamanho = pendente.getValue();

                registry.libertar(replicaId, tamanho);
            }

            estado.pendentes.clear();
            estado.timeout = null;

            try {
                iniciarRonda(chunkId, estado);

            } catch (IOException | RuntimeException e) {
                terminar(chunkId, estado);
                System.err.println(
                        "Erro ao iniciar nova ronda para "
                                + chunkId + ": " + e.getMessage()
                );
            }
        }
    }

    private void cancelarTimeout(ChunkReplication estado) {
        if (estado.timeout != null) {
            estado.timeout.cancel(false);
            estado.timeout = null;
        }
    }

    private void terminar(
            String chunkId,
            ChunkReplication estado
    ) {
        cancelarTimeout(estado);
        replicacoes.remove(chunkId, estado);
    }


    /**
     * Procura chunks com menos de R cópias e tenta completar
     * a respetiva replicação.
     *
     * @return número de chunks para os quais foi iniciado um envio
     */
    public int reconciliarSubreplicados() {
        int iniciados = 0;

        for (Catalog.Entrada entrada : catalog.listar()) {
            if (contarCopiasDisponiveis(entrada) >= Wire.R) {
                continue;
            }

            try {
                List<String> enviadas = iniciarReplicacao(entrada.chunkId());

                if (!enviadas.isEmpty()) {
                    iniciados++;
                }
            } catch (IOException | RuntimeException e) {
                System.err.println(
                        "Falha na reconciliação do chunk "
                                + entrada.chunkId() + ": " + e.getMessage()
                );
            }
        }

        return iniciados;
    }


    public int numeroDeEnviosPendentes(String chunkId) {
        ChunkReplication estado = replicacoes.get(chunkId);

        if (estado == null) {
            return 0;
        }

        synchronized (estado) {
            return estado.pendentes.size();
        }
    }

    private int contarCopiasDisponiveis(Catalog.Entrada entrada) {
        int disponiveis = 0;

        for (String replicaId : entrada.replicas()) {
            ReplicaRegistry.ReplicaSnapshot replica =
                    registry.obterReplica(replicaId);

            if (replica != null
                    && replica.estado() == HeartbeatMonitor.Estado.VIVA) {
                disponiveis++;
            }
        }

        return disponiveis;
    }

    @Override
    public void close() {
        scheduler.shutdownNow();

        for (Map.Entry<String, ChunkReplication> entry :
                replicacoes.entrySet()) {

            ChunkReplication estado = entry.getValue();

            synchronized (estado) {
                cancelarTimeout(estado);

                for (Map.Entry<String, Long> pendente :
                        estado.pendentes.entrySet()) {

                    try {
                        registry.libertar(
                                pendente.getKey(),
                                pendente.getValue()
                        );
                    } catch (RuntimeException ignored) {
                        // O processo está a encerrar.
                    }
                }

                estado.pendentes.clear();
            }
        }

        replicacoes.clear();
    }
}
