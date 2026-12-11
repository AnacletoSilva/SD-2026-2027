package tpf;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class ReplicaRegistry {

    public record ReplicaSnapshot(
            String id,
            long usados,
            long quota,
            long reservados,
            long confirmadosPendentes,
            long versaoManifesto,
            HeartbeatMonitor.Estado estado,
            long ultimoHeartbeatMillis
    ) {
        /**
         * Capacidade disponível para novas reservas.
         * Desconta o que está usado, o que está reservado e o que já foi
         * confirmado por ACK mas ainda não reconciliado pelo heartbeat.
         */
        public long livre() {
            return quota - usados - reservados - confirmadosPendentes;
        }
    }

    /**
     * Único tipo de transição de estado. Usado pelo HeartbeatService e
     * pelos testes. Substitui o antigo EstadoReplica.
     */
    public record TransicaoEstado(
            String id,
            HeartbeatMonitor.Estado anterior,
            HeartbeatMonitor.Estado atual
    ) {
    }

    private static final class EstadoInterno {
        long usados;
        long quota;
        long reservados;
        long confirmadosPendentes;
        long versaoManifesto = -1L;
        HeartbeatMonitor.Estado estado = HeartbeatMonitor.Estado.VIVA;
        long ultimoHeartbeatMillis;
        final Set<String> inventario = new LinkedHashSet<>();
    }

    private final Map<String, EstadoInterno> replicas = new LinkedHashMap<>();

    // ---------- Heartbeat ----------

    /**
     * Overload de 3 argumentos usado pelos testes de CommandHandler e
     * ReplicationCoordinator: sem versão de manifesto, com instante atual.
     */
    public synchronized TransicaoEstado onHeartbeat(
            String replicaId,
            long usados,
            long quota
    ) {
        return onHeartbeat(
                replicaId,
                usados,
                quota,
                -1L,
                System.currentTimeMillis()
        );
    }

    /**
     * Overload de 4 argumentos usado pelos testes de ReplicaRegistry:
     * sem versão de manifesto, com instante explícito.
     */
    public synchronized TransicaoEstado onHeartbeat(
            String replicaId,
            long usados,
            long quota,
            long agoraMillis
    ) {
        return onHeartbeat(replicaId, usados, quota, -1L, agoraMillis);
    }

    /**
     * Overload de 5 argumentos usado pelo HeartbeatService e pelos
     * testes de /estado: com versão de manifesto e instante explícito.
     */
    public synchronized TransicaoEstado onHeartbeat(
            String replicaId,
            long usados,
            long quota,
            long versaoManifesto,
            long agoraMillis
    ) {
        if (replicaId == null || replicaId.isBlank()) {
            return null;
        }
        if (usados < 0 || quota < 0 || usados > quota) {
            throw new IllegalArgumentException(
                    "Capacidade inválida: usados=" + usados + ", quota=" + quota);
        }

        EstadoInterno r = replicas.computeIfAbsent(
                replicaId, k -> new EstadoInterno());
        HeartbeatMonitor.Estado anterior = r.estado;

        r.usados = usados;
        r.quota = quota;
        r.versaoManifesto = versaoManifesto;
        r.ultimoHeartbeatMillis = agoraMillis;
        r.estado = HeartbeatMonitor.Estado.VIVA;

        // O heartbeat é a fonte de verdade do espaço ocupado:
        // os bytes confirmados passam a "usados" e o pendente é zerado.
        r.confirmadosPendentes = 0;

        if (anterior != r.estado) {
            return new TransicaoEstado(replicaId, anterior, r.estado);
        }
        return null;
    }

    // ---------- Verificação periódica ----------

    /** Usado pelo HeartbeatService (sem argumento). */
    public synchronized List<TransicaoEstado> atualizarEstados() {
        return atualizarEstados(System.currentTimeMillis());
    }

    /** Usado pelos testes (instante explícito). */
    public synchronized List<TransicaoEstado> atualizarEstados(long agoraMillis) {
        List<TransicaoEstado> out = new ArrayList<>();
        for (var e : replicas.entrySet()) {
            EstadoInterno r = e.getValue();
            HeartbeatMonitor.Estado anterior = r.estado;
            HeartbeatMonitor.Estado novo;

            long desde = agoraMillis - r.ultimoHeartbeatMillis;
            if (desde >= Wire.MORTA_MS) {
                novo = HeartbeatMonitor.Estado.MORTA;
            } else if (desde >= Wire.SUSPEITA_MS) {
                novo = HeartbeatMonitor.Estado.SUSPEITA;
            } else {
                novo = HeartbeatMonitor.Estado.VIVA;
            }

            if (novo != anterior) {
                r.estado = novo;
                out.add(new TransicaoEstado(e.getKey(), anterior, novo));
            }
        }
        return out;
    }

    // ---------- Versão do manifesto ----------

    public synchronized long maiorVersaoManifestoConhecida() {
        long maior = -1L;
        for (EstadoInterno r : replicas.values()) {
            if (r.versaoManifesto > maior) {
                maior = r.versaoManifesto;
            }
        }
        return maior;
    }

    // ---------- Inventário ----------

    public synchronized void registarReplica(String replicaId) {
        if (replicaId == null || replicaId.isBlank()) {
            return;
        }
        replicas.computeIfAbsent(replicaId, k -> new EstadoInterno());
    }

    public synchronized void atualizarInventario(String replicaId, Set<String> chunks) {
        EstadoInterno r = replicas.get(replicaId);
        if (r == null) {
            return;
        }
        r.inventario.clear();
        if (chunks != null) {
            for (String c : chunks) {
                if (c != null && !c.isBlank()) {
                    r.inventario.add(c);
                }
            }
        }
    }

    public synchronized Set<String> obterInventario(String replicaId) {
        EstadoInterno r = replicas.get(replicaId);
        return r == null ? Set.of() : Set.copyOf(r.inventario);
    }

    public synchronized void adicionarChunkInventario(String replicaId, String chunkId) {
        EstadoInterno r = replicas.get(replicaId);
        if (r != null && chunkId != null && !chunkId.isBlank()) {
            r.inventario.add(chunkId);
        }
    }

    public synchronized void removerChunkInventario(String replicaId, String chunkId) {
        EstadoInterno r = replicas.get(replicaId);
        if (r != null) {
            r.inventario.remove(chunkId);
        }
    }

    // ---------- Reservas ----------

    public synchronized void reservar(String replicaId, long tamanho) {
        EstadoInterno r = replicas.get(replicaId);
        if (r != null) {
            r.reservados += tamanho;
        }
    }

    public synchronized void libertar(String replicaId, long tamanho) {
        EstadoInterno r = replicas.get(replicaId);
        if (r != null) {
            r.reservados -= tamanho;
            if (r.reservados < 0) r.reservados = 0;
        }
    }

    /**
     * ACK: move bytes de reservados para confirmadosPendentes.
     * NÃO toca em usados — só o heartbeat atualiza usados e reconcilia
     * os pendentes.
     */
    public synchronized void confirmarReserva(String replicaId, long tamanho) {
        EstadoInterno r = replicas.get(replicaId);
        if (r == null) {
            throw new IllegalStateException(
                    "Réplica desconhecida: " + replicaId);
        }
        if (r.reservados < tamanho) {
            throw new IllegalStateException(
                    "Sem reserva suficiente para " + replicaId
                            + ": reservados=" + r.reservados
                            + ", pedido=" + tamanho);
        }
        r.reservados -= tamanho;
        r.confirmadosPendentes += tamanho;
        // usados só é atualizado pelo heartbeat.
    }

    /**
     * Reverte um ACK que falhou a persistência: devolve os bytes ao
     * estado de reserva e remove-os dos pendentes. Não toca em usados.
     */
    public synchronized void reverterConfirmacao(String replicaId, long tamanho) {
        EstadoInterno r = replicas.get(replicaId);
        if (r != null) {
            r.confirmadosPendentes -= tamanho;
            if (r.confirmadosPendentes < 0) r.confirmadosPendentes = 0;
            r.reservados += tamanho;
        }
    }

    // ---------- Consulta ----------

    public synchronized ReplicaSnapshot obterReplica(String id) {
        EstadoInterno r = replicas.get(id);
        return r == null ? null : snapshot(id, r);
    }

    public synchronized List<ReplicaSnapshot> listarReplicas() {
        List<ReplicaSnapshot> out = new ArrayList<>(replicas.size());
        for (var e : replicas.entrySet()) {
            out.add(snapshot(e.getKey(), e.getValue()));
        }
        out.sort(Comparator.comparing(ReplicaSnapshot::id));
        return out;
    }

    public synchronized List<ReplicaSnapshot> reserveAndChoose(
            String chunkId,
            long tamanho,
            int necessarias,
            Set<String> tentadas
    ) {
        List<ReplicaSnapshot> candidatas = new ArrayList<>();
        for (var e : replicas.entrySet()) {
            EstadoInterno r = e.getValue();
            if (tentadas != null && tentadas.contains(e.getKey())) continue;
            if (r.estado != HeartbeatMonitor.Estado.VIVA) continue;
            if (r.quota - r.usados - r.reservados - r.confirmadosPendentes < tamanho) {
                continue;
            }
            candidatas.add(snapshot(e.getKey(), r));
        }
        candidatas.sort(
                Comparator.comparingLong(ReplicaSnapshot::livre).reversed()
                        .thenComparing(ReplicaSnapshot::id)
        );
        if (candidatas.size() > necessarias) {
            candidatas = new ArrayList<>(candidatas.subList(0, necessarias));
        }
        for (ReplicaSnapshot c : candidatas) {
            reservar(c.id(), tamanho);
        }
        return candidatas;
    }

    private static ReplicaSnapshot snapshot(String id, EstadoInterno r) {
        return new ReplicaSnapshot(
                id,
                r.usados,
                r.quota,
                r.reservados,
                r.confirmadosPendentes,
                r.versaoManifesto,
                r.estado,
                r.ultimoHeartbeatMillis
        );
    }
}