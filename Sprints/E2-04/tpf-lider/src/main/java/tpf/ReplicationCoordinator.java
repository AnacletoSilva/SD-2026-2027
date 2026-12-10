package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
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
    private final ReplicationConfig config;
    private final ArquivoLider arquivo;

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
            Path sealedDirectory,
            long ackTimeoutMs,
            ReplicationConfig config,
            ArquivoLider arquivo
    ) {
        if (ackTimeoutMs <= 0) throw new IllegalArgumentException("Timeout inválido.");
        if (config == null) throw new IllegalArgumentException("config não pode ser nula.");
        this.registry = registry;
        this.catalog = catalog;
        this.hub = hub;
        this.sealedDirectory = sealedDirectory;
        this.ackTimeoutMs = ackTimeoutMs;
        this.config = config;
        this.arquivo = arquivo;
    }

    public List<String> iniciarReplicacao(String chunkId) throws IOException {
        Catalog.Entrada entrada = catalog.obter(chunkId);
        if (entrada == null) throw new IllegalArgumentException("Chunk inexistente no catálogo: " + chunkId);

        synchronized (replicacoes) {
            if (replicacoes.containsKey(chunkId) || contarCopiasDisponiveis(entrada) >= config.r()) {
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

    private List<String> iniciarRonda(String chunkId, ChunkReplication estado) throws IOException {
        while (true) {
            Catalog.Entrada entrada = catalog.obter(chunkId);
            ReplicationConfig.Snapshot snap = config.snapshot();
            int rAlvo = snap.r();

            if (entrada == null || contarCopiasDisponiveis(entrada) >= rAlvo || estado.rondas >= Wire.MAX_RONDAS) {
                terminar(chunkId, estado);
                return List.of();
            }

            int necessarias = rAlvo - contarCopiasDisponiveis(entrada);

            List<ReplicaRegistry.ReplicaSnapshot> escolhidas =
                    registry.reserveAndChoose(chunkId, entrada.tamanho(), necessarias, estado.tentadas);

            estado.rondas++;

            if (escolhidas.isEmpty()) {
                terminar(chunkId, estado);
                return List.of();
            }

            String mensagem;
            try {
                Path bin = sealedDirectory.resolve(chunkId + ".bin");
                Path hdr = sealedDirectory.resolve(chunkId + ".hdr");
                if (!Files.exists(bin) || !Files.exists(hdr)) throw new IOException("Ficheiros do chunk não encontrados: " + chunkId);

                byte[] ciphertext = Files.readAllBytes(bin);
                String[] header = Files.readString(hdr, StandardCharsets.US_ASCII).trim().split(";", -1);
                if (header.length != 3) throw new IOException("Cabeçalho do chunk inválido.");

                mensagem = "STORE;" + chunkId + ";" + ciphertext.length + ";" + header[0] + ";" + header[1] + ";" + header[2] + ";" + Base64.getEncoder().encodeToString(ciphertext);
            } catch (IOException | RuntimeException e) {
                escolhidas.forEach(r -> registry.libertar(r.id(), entrada.tamanho()));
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

            if (estado.pendentes.isEmpty()) continue;

            estado.timeout = scheduler.schedule(() -> processarTimeout(chunkId, estado), ackTimeoutMs, TimeUnit.MILLISECONDS);
            return List.copyOf(enviadas);
        }
    }

    public boolean processarMensagem(String replicaId, String mensagem) throws IOException {
        if (replicaId == null || mensagem == null) return false;

        String[] partes = mensagem.split(";", -1);
        if (partes.length != 4 || !"ACK".equals(partes[0])) return false;

        String idDeclarado = partes[1];
        String chunkId = partes[2];
        String hash = partes[3];

        if (!replicaId.equals(idDeclarado) || !chunkId.equals(hash)) return false;

        ChunkReplication estado = replicacoes.get(chunkId);
        if (estado == null) return false;

        synchronized (estado) {
            Long tamanho = estado.pendentes.get(replicaId);
            if (tamanho == null) return false;

            registry.confirmarReserva(replicaId, tamanho);
            boolean inventarioAtualizado = false;

            try {
                registry.adicionarChunkInventario(replicaId, chunkId);
                inventarioAtualizado = true;
                catalog.confirmar(chunkId, replicaId);

                // Registo de telemetria do ACK
                if (arquivo != null) {
                    try {
                        arquivo.registarEvento("ACK", "ACK", replicaId, "chunkId=" + chunkId);
                    } catch (IOException ignored) {}
                }

            } catch (IOException | RuntimeException e) {
                if (inventarioAtualizado) registry.removerChunkInventario(replicaId, chunkId);
                registry.reverterConfirmacao(replicaId, tamanho);
                throw e;
            }

            estado.pendentes.remove(replicaId);

            Catalog.Entrada entrada = catalog.obter(chunkId);
            int rAlvo = config.r();

            if (entrada != null && contarCopiasDisponiveis(entrada) >= rAlvo) {
                terminar(chunkId, estado);
                return true;
            }

            if (estado.pendentes.isEmpty()) {
                cancelarTimeout(estado);
                iniciarRonda(chunkId, estado);
            }
            return true;
        }
    }

    private void processarTimeout(String chunkId, ChunkReplication estado) {
        synchronized (estado) {
            if (replicacoes.get(chunkId) != estado) return;

            for (Map.Entry<String, Long> pendente : estado.pendentes.entrySet()) {
                registry.libertar(pendente.getKey(), pendente.getValue());
            }
            estado.pendentes.clear();
            estado.timeout = null;

            try {
                iniciarRonda(chunkId, estado);
            } catch (IOException | RuntimeException e) {
                terminar(chunkId, estado);
                System.err.println("Erro ao iniciar nova ronda para " + chunkId + ": " + e.getMessage());
            }
        }
    }

    private void cancelarTimeout(ChunkReplication estado) {
        if (estado.timeout != null) {
            estado.timeout.cancel(false);
            estado.timeout = null;
        }
    }

    private void terminar(String chunkId, ChunkReplication estado) {
        cancelarTimeout(estado);
        replicacoes.remove(chunkId, estado);
    }

    public int reconciliarSubreplicados() {
        int rAtual = config.r();
        List<Catalog.Entrada> candidatas = catalog.listar().stream()
                .filter(entrada -> contarCopiasDisponiveis(entrada) < rAtual)
                .sorted(Comparator.comparingInt(this::contarCopiasDisponiveis).thenComparing(Catalog.Entrada::chunkId))
                .toList();

        int iniciados = 0;
        for (Catalog.Entrada entrada : candidatas) {
            if (iniciados >= Wire.REPARACOES_POR_RONDA) break;
            if (contarCopiasDisponiveis(entrada) >= config.r()) continue;

            try {
                List<String> enviadas = iniciarReplicacao(entrada.chunkId());
                if (!enviadas.isEmpty()) {
                    // Registo de telemetria: INICIO DA REPARACAO
                    if (arquivo != null) {
                        for (String rep : enviadas) {
                            try {
                                arquivo.registarEvento("INICIO_REPARACAO", "INICIO_REPARACAO", entrada.chunkId(), "replica=" + rep);
                            } catch (IOException ignored) {}
                        }
                    }
                    iniciados++;
                }
            } catch (IOException | RuntimeException e) {
                System.err.println("Falha na reconciliação do chunk " + entrada.chunkId() + ": " + e.getMessage());
            }
        }
        return iniciados;
    }

    public int removerExcesso() {
        int removidas = 0;
        for (Catalog.Entrada entrada : catalog.listar()) {
            String chunkId = entrada.chunkId();
            if (replicacoes.containsKey(chunkId)) continue;

            int rAlvo = config.r();
            int disponiveis = contarCopiasDisponiveis(entrada);
            if (disponiveis <= rAlvo) continue;

            int aRemover = disponiveis - rAlvo;
            List<ReplicaRegistry.ReplicaSnapshot> candidatas = entrada.replicas().stream()
                    .map(registry::obterReplica)
                    .filter(replica -> replica != null && (replica.estado() == HeartbeatMonitor.Estado.VIVA || replica.estado() == HeartbeatMonitor.Estado.SUSPEITA))
                    .sorted(Comparator.comparingLong(ReplicaRegistry.ReplicaSnapshot::livre).thenComparing(ReplicaRegistry.ReplicaSnapshot::id))
                    .limit(aRemover)
                    .toList();

            for (ReplicaRegistry.ReplicaSnapshot replica : candidatas) {
                String replicaId = replica.id();
                boolean inventarioRemovido = false;
                try {
                    hub.publish("tpf-r-" + replicaId, new Wire.Delete(chunkId).encode());
                    registry.removerChunkInventario(replicaId, chunkId);
                    inventarioRemovido = true;
                    catalog.removerReplica(chunkId, replicaId);
                    removidas++;
                } catch (IOException | RuntimeException e) {
                    if (inventarioRemovido) {
                        try { registry.adicionarChunkInventario(replicaId, chunkId); } catch (RuntimeException ignored) {}
                    }
                }
            }
        }
        return removidas;
    }

    public int numeroDeEnviosPendentes(String chunkId) {
        ChunkReplication estado = replicacoes.get(chunkId);
        if (estado == null) return 0;
        synchronized (estado) { return estado.pendentes.size(); }
    }

    private int contarCopiasDisponiveis(Catalog.Entrada entrada) {
        int disponiveis = 0;
        for (String replicaId : entrada.replicas()) {
            ReplicaRegistry.ReplicaSnapshot replica = registry.obterReplica(replicaId);
            if (replica != null && (replica.estado() == HeartbeatMonitor.Estado.VIVA || replica.estado() == HeartbeatMonitor.Estado.SUSPEITA)) {
                disponiveis++;
            }
        }
        return disponiveis;
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
        for (Map.Entry<String, ChunkReplication> entry : replicacoes.entrySet()) {
            ChunkReplication estado = entry.getValue();
            synchronized (estado) {
                cancelarTimeout(estado);
                for (Map.Entry<String, Long> pendente : estado.pendentes.entrySet()) {
                    try { registry.libertar(pendente.getKey(), pendente.getValue()); } catch (RuntimeException ignored) {}
                }
                estado.pendentes.clear();
            }
        }
        replicacoes.clear();
    }
}