
package tpf;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class ReplicaRegistry {

    public record ReplicaSnapshot(
            String id,
            HeartbeatMonitor.Estado estado,
            long quota,
            long usados,
            long reservados,
            long confirmadosPendentes,
            long ultimoHeartbeat
    ) {
        public long livre() {
            return Math.max(
                    0,
                    quota - usados - reservados - confirmadosPendentes
            );
        }
    }

    public record EstadoReplica(
            String id,
            HeartbeatMonitor.Estado anterior,
            HeartbeatMonitor.Estado atual
    ) {}

    private static final class ReplicaInfo {
        private final String id;
        private final HeartbeatMonitor heartbeat;

        private long quota;
        private long usados;
        private long reservados;
        private long confirmadosPendentes;
        private boolean recebeuHeartbeat = false;

        private final Set<String> chunks = new HashSet<>();

        private ReplicaInfo(String id) {
            this.id = id;
            this.heartbeat = new HeartbeatMonitor();


        }

        private ReplicaSnapshot snapshot() {
            return new ReplicaSnapshot(
                    id,
                    heartbeat.getEstado(),
                    quota,
                    usados,
                    reservados,
                    confirmadosPendentes,
                    heartbeat.getUltimoHeartbeat()
            );
        }
    }

    public synchronized void registarReplica(String id) {
        validarId(id);
        replicas.computeIfAbsent(id, ReplicaInfo::new);
    }

    /**
     * Atualiza o inventário de chunks de uma réplica autenticada.
     */
    public synchronized void atualizarInventario(
            String id,
            Set<String> chunks
    ) {
        validarId(id);

        if (chunks == null) {
            throw new IllegalArgumentException("Inventário inválido.");
        }

        ReplicaInfo replica = replicas.get(id);

        if (replica == null) {
            throw new IllegalArgumentException(
                    "Réplica desconhecida: " + id
            );
        }

        for (String chunkId : chunks) {
            if (chunkId == null || !chunkId.matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException(
                        "Identificador de chunk inválido."
                );
            }
        }

        replica.chunks.clear();
        replica.chunks.addAll(chunks);
    }

    /**
     * Devolve uma cópia do inventário de uma réplica.
     */
    public synchronized Set<String> obterInventario(String id) {
        ReplicaInfo replica = replicas.get(id);

        if (replica == null) {
            return Set.of();
        }

        return Set.copyOf(replica.chunks);
    }

    /**
     * Adiciona um chunk ao inventário de uma réplica.
     */
    public synchronized void adicionarChunkInventario(
            String id,
            String chunkId
    ) {
        validarId(id);
        validarChunkId(chunkId);

        ReplicaInfo replica = replicas.get(id);

        if (replica == null) {
            throw new IllegalArgumentException(
                    "Réplica desconhecida: " + id
            );
        }

        replica.chunks.add(chunkId);
    }

    /**
     * Remove um chunk do inventário de uma réplica.
     * Utilizado para reverter uma atualização.
     */
    public synchronized void removerChunkInventario(
            String id,
            String chunkId
    ) {
        validarId(id);
        validarChunkId(chunkId);

        ReplicaInfo replica = replicas.get(id);

        if (replica == null) {
            throw new IllegalArgumentException(
                    "Réplica desconhecida: " + id
            );
        }

        replica.chunks.remove(chunkId);
    }

    private static void validarChunkId(String chunkId) {
        if (chunkId == null || !chunkId.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException(
                    "Identificador de chunk inválido."
            );
        }
    }

    private final Map<String, ReplicaInfo> replicas = new HashMap<>();

    /**
     * Recebe um heartbeat de uma réplica autenticada.
     * Atualiza quota, utilização e estado.
     */
    public synchronized EstadoReplica onHeartbeat(
            String id,
            long usados,
            long quota
    ) {
        return onHeartbeat(id, usados, quota, System.currentTimeMillis());
    }

    public synchronized EstadoReplica onHeartbeat(
            String id,
            long usados,
            long quota,
            long agora
    ) {
        validarId(id);

        if (usados < 0 || quota <= 0 || usados > quota) {
            throw new IllegalArgumentException(
                    "Valores de capacidade inválidos."
            );
        }

        ReplicaInfo replica = replicas.computeIfAbsent(
                id,
                ReplicaInfo::new
        );

        replica.usados = usados;
        replica.quota = quota;

        // O primeiro heartbeat inicializa a réplica.
        // Não deve ser interpretado como recuperação.
        boolean primeiroHeartbeat = !replica.recebeuHeartbeat;

        replica.confirmadosPendentes = 0;

        HeartbeatMonitor.Transicao transicao =
                replica.heartbeat.onHeartbeat(agora);

        replica.recebeuHeartbeat = true;

        if (primeiroHeartbeat || transicao == null) {
            return null;
        }

        return new EstadoReplica(
                id,
                transicao.anterior(),
                transicao.atual()
        );
    }

    /**
     * Atualiza os estados de todas as réplicas.
     * Devolve apenas as transições ocorridas.
     */
    public synchronized List<EstadoReplica> atualizarEstados() {
        return atualizarEstados(System.currentTimeMillis());
    }

    public synchronized List<EstadoReplica> atualizarEstados(long agora) {
        List<EstadoReplica> transicoes = new ArrayList<>();

        for (ReplicaInfo replica : replicas.values()) {
            HeartbeatMonitor.Transicao transicao =
                    replica.heartbeat.atualizarEstado(agora);

            if (transicao != null) {
                transicoes.add(
                        new EstadoReplica(
                                replica.id,
                                transicao.anterior(),
                                transicao.atual()
                        )
                );
            }
        }

        return List.copyOf(transicoes);
    }

    /**
     * Escolhe réplicas e reserva capacidade numa única operação atómica.
     */
    public synchronized List<ReplicaSnapshot> reserveAndChoose(
            String chunkId,
            long tamanho,
            int count,
            Set<String> exclude
    ) {
        if (tamanho <= 0 || count <= 0) {
            throw new IllegalArgumentException(
                    "Tamanho e count devem ser positivos."
            );
        }

        Set<String> excluidas = exclude == null
                ? Set.of()
                : Set.copyOf(exclude);

        List<ReplicaSnapshot> candidatos = replicas.values()
                .stream()
                .map(ReplicaInfo::snapshot)
                .toList();

        List<ReplicaSnapshot> escolhidas = Placement.choose(
                chunkId,
                tamanho,
                count,
                candidatos,
                excluidas
        );

        // A reserva ocorre antes de libertar o monitor do registry.
        for (ReplicaSnapshot escolhida : escolhidas) {
            ReplicaInfo replica = replicas.get(escolhida.id());
            replica.reservados += tamanho;
        }

        return List.copyOf(escolhidas);
    }

    /**
     * Confirma uma reserva após um ACK válido.
     * O espaço passa de reservado para utilizado.
     */
    public synchronized void confirmarReserva(
            String id,
            long tamanho
    ) {
        ReplicaInfo replica = obterInfo(id);
        validarTamanho(tamanho);

        if (replica.reservados < tamanho) {
            throw new IllegalStateException(
                    "Não existe reserva suficiente para a réplica " + id
            );
        }

        replica.reservados -= tamanho;
        replica.confirmadosPendentes = Math.addExact(
                replica.confirmadosPendentes,
                tamanho
        );
    }

    /**
     * Liberta espaço reservado após falha ou timeout.
     */
    public synchronized void libertar(
            String id,
            long tamanho
    ) {
        ReplicaInfo replica = obterInfo(id);
        validarTamanho(tamanho);

        if (replica.reservados < tamanho) {
            throw new IllegalStateException(
                    "Não existe reserva suficiente para libertar em " + id
            );
        }

        replica.reservados -= tamanho;
    }


    /**
     * Reverte uma confirmação quando a persistência no catálogo falha.
     * O espaço volta a ficar reservado.
     */
    public synchronized void reverterConfirmacao(
            String id,
            long tamanho
    ) {
        ReplicaInfo replica = obterInfo(id);
        validarTamanho(tamanho);

        if (replica.confirmadosPendentes < tamanho) {
            throw new IllegalStateException(
                    "Não existe confirmação pendente suficiente para reverter."
            );
        }

        replica.confirmadosPendentes -= tamanho;
        replica.reservados = Math.addExact(
                replica.reservados,
                tamanho
        );
    }


    public synchronized ReplicaSnapshot obterReplica(String id) {
        ReplicaInfo replica = replicas.get(id);

        return replica == null
                ? null
                : replica.snapshot();
    }

    public synchronized List<ReplicaSnapshot> listarReplicas() {
        return replicas.values()
                .stream()
                .map(ReplicaInfo::snapshot)
                .sorted((a, b) -> a.id().compareTo(b.id()))
                .toList();
    }

    public synchronized int numeroReplicas() {
        return replicas.size();
    }

    private ReplicaInfo obterInfo(String id) {
        validarId(id);

        ReplicaInfo replica = replicas.get(id);

        if (replica == null) {
            throw new IllegalArgumentException(
                    "Réplica desconhecida: " + id
            );
        }

        return replica;
    }

    private static void validarId(String id) {
        if (id == null || id.isBlank() || id.contains(";")) {
            throw new IllegalArgumentException("ID de réplica inválido.");
        }
    }

    private static void validarTamanho(long tamanho) {
        if (tamanho <= 0) {
            throw new IllegalArgumentException(
                    "Tamanho deve ser positivo."
            );
        }
    }
}
