
package tpf;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public final class HeartbeatService {

    private final ReplicaRegistry registry;
    private final ArquivoLider arquivo;
    private volatile Consumer<String> replicaRecuperadaHandler = id -> {};

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread thread = new Thread(r, "heartbeat-monitor");
                thread.setDaemon(true);
                return thread;
            });

    public HeartbeatService(
            ReplicaRegistry registry,
            ArquivoLider arquivo
    ) {
        this.registry = registry;
        this.arquivo = arquivo;
    }

    public void setReplicaRecuperadaHandler(Consumer<String> handler) {
        this.replicaRecuperadaHandler = handler != null
                ? handler
                : id -> {};
    }

    /**
     * Processa mensagens recebidas de uma réplica autenticada.
     * Formato: HB;<usados>;<quota>
     */

    public void processarMensagem(String replicaId, String mensagem) {

        String[] partes = mensagem.split(";", -1);

        if (partes.length != 4 || !"HB".equals(partes[0])) {
            registarErro(replicaId, "MENSAGEM_INVALIDA");
            return;
        }

        // O ID declarado na mensagem tem de corresponder
        // à identidade autenticada pelo PubSubHub.
        if (!replicaId.equals(partes[1])) {
            registarErro(replicaId, "ID_HEARTBEAT_DIVERGENTE");
            return;
        }

        try {
            long usados = Long.parseLong(partes[2]);
            long quota = Long.parseLong(partes[3]);

            ReplicaRegistry.EstadoReplica transicao =
                    registry.onHeartbeat(replicaId, usados, quota);

            registarEvento(
                    "HEARTBEAT",
                    replicaId,
                    "usados=" + usados + ";quota=" + quota
            );

            if (transicao != null) {
                String detalhe =
                        transicao.anterior() + " -> " + transicao.atual();

                registarEvento("ESTADO", replicaId, detalhe);

                System.out.println(
                        "Réplica " + replicaId + ": " + detalhe
                );

                if (transicao.atual() == HeartbeatMonitor.Estado.VIVA
                        && transicao.anterior() != HeartbeatMonitor.Estado.VIVA) {
                    notificarRecuperacao(replicaId);
                }
            }

        } catch (NumberFormatException e) {
            registarErro(replicaId, "VALORES_HEARTBEAT_INVALIDOS");

        } catch (IllegalArgumentException e) {
            registarErro(replicaId, "HEARTBEAT_REJEITADO");
        }
    }

    private void notificarRecuperacao(String replicaId) {
        try {
            replicaRecuperadaHandler.accept(replicaId);
        } catch (RuntimeException e) {
            System.err.println(
                    "Falha na reconciliação após recuperação da réplica "
                            + replicaId + ": " + e.getMessage()
            );
        }
    }


    /**
     * Inicia a verificação periódica dos estados das réplicas.
     */
    public void iniciar() {

        scheduler.scheduleAtFixedRate(
                this::verificarEstados,
                Wire.PERIODO_HB_MS,
                Wire.PERIODO_HB_MS,
                TimeUnit.MILLISECONDS
        );
    }

    private void verificarEstados() {

        try {
            List<ReplicaRegistry.EstadoReplica> transicoes =
                    registry.atualizarEstados();

            for (ReplicaRegistry.EstadoReplica transicao : transicoes) {

                String detalhe =
                        transicao.anterior() + " -> " + transicao.atual();

                registarEvento(
                        "ESTADO",
                        transicao.id(),
                        detalhe
                );

                System.out.println(
                        "Réplica " + transicao.id() + ": " + detalhe
                );
            }

        } catch (RuntimeException e) {
            registarErro("-", "FALHA_VERIFICACAO_ESTADOS");
        }
    }

    private void registarEvento(
            String operacao,
            String replicaId,
            String detalhe
    ) {
        try {
            arquivo.registarEvento(
                    "REPLICA",
                    operacao,
                    replicaId,
                    detalhe
            );
        } catch (IOException e) {
            System.err.println(
                    "Não foi possível registar evento: " + operacao
            );
        }
    }

    private void registarErro(String replicaId, String detalhe) {
        registarEvento("ERRO", replicaId, detalhe);
    }

    public void encerrar() {
        scheduler.shutdownNow();
    }
}
