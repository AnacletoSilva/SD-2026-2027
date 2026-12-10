package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Processa comandos administrativos e operações sobre o arquivo. */
public final class CommandHandler {
    private final ArquivoLider arquivo;
    private final PubSubHub hub;
    private final ReplicaRegistry registry;
    private final Recovery recovery;
    private final ReplicationConfig config;
    private final ReplicationCoordinator coordinator;

    /**
     * Limite do texto devolvido no campo principal da resposta.
     * Abaixo do limite do Discord (2000) para deixar margem ao prefixo.
     */
    private static final int LIMITE_TEXTO = 1800;

    public CommandHandler(
            ArquivoLider arquivo,
            PubSubHub hub,
            ReplicaRegistry registry
    ) {
        this(arquivo, hub, registry, null,
                new ReplicationConfig(Wire.R_INICIAL), null);
    }

    public CommandHandler(
            ArquivoLider arquivo,
            PubSubHub hub,
            ReplicaRegistry registry,
            Recovery recovery
    ) {
        this(arquivo, hub, registry, recovery,
                new ReplicationConfig(Wire.R_INICIAL), null);
    }

    public CommandHandler(
            ArquivoLider arquivo,
            PubSubHub hub,
            ReplicaRegistry registry,
            Recovery recovery,
            ReplicationConfig config,
            ReplicationCoordinator coordinator
    ) {
        if (config == null) {
            throw new IllegalArgumentException("config não pode ser nula.");
        }
        this.arquivo = arquivo;
        this.hub = hub;
        this.registry = registry;
        this.recovery = recovery;
        this.config = config;
        this.coordinator = coordinator;
    }

    private static final Set<String> ADMIN =
            Set.of("config", "replica-token", "replica-remover", "rajada");

    /**
     * Resposta do handler.
     * - text: o que vai no campo principal da mensagem Discord.
     * - error: se é uma resposta de erro.
     * - anexoNome/anexoConteudo: se não forem nulos, o LeaderBot envia
     *   este conteúdo como ficheiro em vez de o incluir no texto.
     */
    public record Reply(
            String text,
            boolean error,
            String anexoNome,
            String anexoConteudo
    ) {
        public Reply(String text, boolean error) {
            this(text, error, null, null);
        }

        public boolean temAnexo() {
            return anexoConteudo != null && !anexoConteudo.isEmpty();
        }
    }

    public Reply handle(String command, String subcommand, Map<String, String> args, boolean admin) {
        if (ADMIN.contains(command) && !admin)
            return new Reply("Acesso recusado: é necessário o papel admin-arquivo.", true);
        try {
            String details = switch (command) {
                case "registar" -> {
                    try {
                        long lsn = arquivo.registar("slash", "comando", required(args, "texto"));
                        yield "LSN=" + lsn;
                    } catch (java.io.IOException e) {
                        throw new IllegalStateException("Falha ao persistir o registo.", e);
                    }
                }
                case "estado" -> obterEstado();

                case "replica-token" -> {
                    String token = hub.gerarToken();
                    yield "Token de registo (válido por "
                            + (Wire.TOKEN_VALIDADE_MS / 1000)
                            + " segundos):\n`" + token + "`";
                }
                case "config" -> {
                    if (!"r".equals(subcommand))
                        throw new IllegalArgumentException("Subcomando esperado: /config r.");
                    long n = positive(args, "n");
                    if (n > Integer.MAX_VALUE)
                        throw new IllegalArgumentException("n fora do intervalo suportado.");
                    int novoR = (int) n;
                    if (novoR < Wire.W_MIN)
                        throw new IllegalArgumentException(
                                "n deve ser maior ou igual a W_MIN (" + Wire.W_MIN + ").");
                    boolean mudou = config.alterar(novoR);
                    if (mudou && coordinator != null) {
                        try {
                            coordinator.reconciliarSubreplicados();
                            coordinator.removerExcesso();
                        } catch (RuntimeException e) {
                            System.err.println(
                                    "Falha ao despoletar reconciliação após /config r: "
                                            + e.getMessage());
                        }
                    }
                    yield mudou
                            ? "r=" + novoR + " (versão " + config.versao() + ")"
                            : "r=" + novoR + " (já era o valor atual)";
                }
                case "recuperar" -> {
                    long de = positive(args, "de"), ate = positive(args, "ate");
                    if (de > ate)
                        throw new IllegalArgumentException("de deve ser menor ou igual a ate.");
                    if (recovery == null) {
                        yield "de=" + de + ", ate=" + ate;
                    }
                    byte[] masterKey = carregarMasterKey();
                    Recovery.ResultadoRecuperacao<String> res = recovery.recuperar(
                            de, ate,
                            Recovery.decifradorPadraoComChaveMestre(masterKey),
                            (entrada, replicaId, dados) -> System.out.println(
                                    "Recuperação chunk " + entrada.chunkId()
                                            + " via réplica " + replicaId
                                            + " (" + dados.dados().length + " bytes)"),
                            null
                    );
                    String conteudo = formatarResultadoRecuperacao(res);
                    if (conteudo.length() <= LIMITE_TEXTO) {
                        // Cabe no texto: devolve como resposta normal.
                        yield conteudo;
                    }
                    // Não cabe: devolve resumo curto + anexo com tudo.
                    String resumo = "de=" + res.lsnDe()
                            + ", ate=" + res.lsnAte()
                            + ", registos=" + res.registos().size()
                            + " (resposta completa em anexo)";
                    return new Reply(
                            "/recuperar recebido: " + resumo,
                            false,
                            "recuperacao-" + res.lsnDe() + "-" + res.lsnAte() + ".txt",
                            conteudo
                    );
                }
                case "replica-remover" -> {
                    String id = required(args, "id");
                    try {
                        boolean removed = hub.removerReplica(id);
                        if (!removed) {
                            yield "Não existe nenhuma réplica registada com o ID `" + id + "`.";
                        }
                        yield "Réplica `" + id + "` removida e sessões associadas revogadas.";
                    } catch (IOException e) {
                        throw new IllegalStateException(
                                "Falha ao persistir a remoção da réplica.", e);
                    }
                }
                case "rajada" -> {
                    int n = (int) positive(args, "n");
                    int intervalo = (int) positive(args, "intervaloms");
                    try {
                        yield "n=" + arquivo.rajada(n, intervalo, "sintetico");
                    } catch (java.io.IOException e) {
                        throw new IllegalStateException("Falha na rajada.", e);
                    }
                }
                default -> throw new IllegalArgumentException("Comando desconhecido.");
            };
            String text = "/" + command + " recebido: " + details;
            if (text.length() > LIMITE_TEXTO) {
                text = text.substring(0, LIMITE_TEXTO) + "… [texto abreviado]";
            }
            return new Reply(text, false);
        } catch (IllegalArgumentException e) {
            return new Reply("Erro: " + e.getMessage(), true);
        }
    }

    private static byte[] carregarMasterKey() {
        try {
            Path keyPath = Path.of("dados-lider", "master.key");
            if (Files.exists(keyPath)) {
                return Files.readAllBytes(keyPath);
            }
            return Wire.loadOrCreateMasterKey();
        } catch (IOException e) {
            throw new IllegalStateException("Falha ao carregar master.key para recuperação.", e);
        }
    }

    private static String formatarIntervalo(long de, long ate) {
        return de == ate ? Long.toString(de) : de + ".." + ate;
    }

    private static String formatarResultadoRecuperacao(Recovery.ResultadoRecuperacao<String> res) {
        StringBuilder sb = new StringBuilder();
        sb.append("de=").append(res.lsnDe())
                .append(", ate=").append(res.lsnAte())
                .append(", registos=").append(res.registos().size());

        if (!res.replicasUsadas().isEmpty()) {
            List<String> descReplicas = res.replicasUsadas().stream()
                    .map(r -> r.replicaId() + "(" + formatarIntervalo(r.lsnDe(), r.lsnAte()) + ")")
                    .toList();
            sb.append(", replicasUsadas=[").append(String.join(",", descReplicas)).append("]");
        }
        if (!res.falhasIntegridade().isEmpty()) {
            List<String> descFalhas = res.falhasIntegridade().stream()
                    .map(f -> f.replicaId() + ":" + f.motivo())
                    .toList();
            sb.append(", falhasIntegridade=[").append(String.join(",", descFalhas)).append("]");
        }
        if (!res.lacunas().isEmpty()) {
            List<String> descLacunas = res.lacunas().stream()
                    .map(l -> formatarIntervalo(l.de(), l.ate()))
                    .toList();
            sb.append(", lacunasCatalogo=[").append(String.join(",", descLacunas)).append("]");
        }
        if (!res.intervalosSemReplica().isEmpty()) {
            List<String> descSemReplica = res.intervalosSemReplica().stream()
                    .map(c -> formatarIntervalo(c.lsnDe(), c.lsnAte()))
                    .toList();
            sb.append(", lsnsSemReplica=[").append(String.join(",", descSemReplica)).append("]")
                    .append(", chunksIndisponiveis=").append(res.chunksSemReplicaDisponivel().size());
        } else if (!res.chunksSemReplicaDisponivel().isEmpty()) {
            sb.append(", chunksIndisponiveis=").append(res.chunksSemReplicaDisponivel().size());
        }
        if (!res.registos().isEmpty()) {
            sb.append("\n").append(String.join("\n", res.registos()));
        }
        return sb.toString();
    }

    private static String required(Map<String, String> args, String key) {
        String value = args.get(key);
        if (value == null || value.isBlank())
            throw new IllegalArgumentException(key + " é obrigatório e não pode estar vazio.");
        return value;
    }

    private static long positive(Map<String, String> args, String key) {
        try {
            long value = Long.parseLong(required(args, key));
            if (value < 1 || value > 9007199254740991L) throw new NumberFormatException();
            return value;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " deve ser um inteiro positivo válido.");
        }
    }

    private String obterEstado() {
        if (!hub.isReplicasLoaded()) {
            return "PubSubHub ainda não carregou as réplicas.";
        }

        var replicas = registry.listarReplicas();
        var catalog = arquivo.getCatalog();

        long vivas = replicas.stream()
                .filter(r -> r.estado() == HeartbeatMonitor.Estado.VIVA).count();
        long suspeitas = replicas.stream()
                .filter(r -> r.estado() == HeartbeatMonitor.Estado.SUSPEITA).count();
        long mortas = replicas.stream()
                .filter(r -> r.estado() == HeartbeatMonitor.Estado.MORTA).count();

        StringBuilder resultado = new StringBuilder();
        resultado.append("**ESTADO DO LÍDER**\n\n");

        resultado.append("**Réplicas**\n");
        resultado.append("Registadas: ").append(hub.getReplicasRegistadas()).append("\n");
        resultado.append("Conhecidas pelo registry: ").append(replicas.size()).append("\n");
        resultado.append("Vivas: ").append(vivas).append("\n");
        resultado.append("Suspeitas: ").append(suspeitas).append("\n");
        resultado.append("Mortas: ").append(mortas).append("\n\n");

        resultado.append("**Detalhes das réplicas**\n");
        if (replicas.isEmpty()) {
            resultado.append("Nenhuma réplica operacional conhecida.\n");
        } else {
            for (var replica : replicas) {
                resultado.append("\n`").append(replica.id())
                        .append("` — **").append(replica.estado()).append("**\n");
                resultado.append("Espaço: ")
                        .append(formatarBytes(replica.usados()))
                        .append(" / ")
                        .append(formatarBytes(replica.quota())).append("\n");
                resultado.append("Reservado: ")
                        .append(formatarBytes(replica.reservados())).append("\n");
                resultado.append("Chunks: ")
                        .append(registry.obterInventario(replica.id()).size()).append("\n");
                resultado.append("Versão do manifesto: ")
                        .append(replica.versaoManifesto() < 0
                                ? "(desconhecida)"
                                : Long.toString(replica.versaoManifesto()))
                        .append("\n");
            }
        }

        resultado.append("\n**Catálogo de chunks**\n");
        resultado.append("Selados: ")
                .append(catalog.contar(Catalog.Estado.SELADO)).append("\n");
        resultado.append("Duráveis: ")
                .append(catalog.contar(Catalog.Estado.DURAVEL)).append("\n");
        resultado.append("Sub-replicados: ")
                .append(catalog.contarSubreplicados()).append("\n");

        int rAtual = config.r();
        long menosQueR = 0, exatamenteR = 0, maisQueR = 0;
        for (var entrada : catalog.listar()) {
            int copias = entrada.replicas().size();
            if (copias < rAtual) menosQueR++;
            else if (copias == rAtual) exatamenteR++;
            else maisQueR++;
        }

        resultado.append("\n**Replicação**\n");
        resultado.append("R atual: ").append(rAtual)
                .append(" (versão das alterações de R: ")
                .append(config.versao()).append(")\n");

        long versaoManifesto = registry.maiorVersaoManifestoConhecida();
        if (versaoManifesto < 0) {
            resultado.append("Versão do manifesto: (sem versão de manifesto conhecida)\n");
        } else {
            resultado.append("Versão do manifesto (maior conhecida): ")
                    .append(versaoManifesto).append("\n");
        }

        resultado.append("Chunks com menos de R cópias: ").append(menosQueR).append("\n");
        resultado.append("Chunks com exatamente R cópias: ").append(exatamenteR).append("\n");
        resultado.append("Chunks com mais de R cópias: ").append(maisQueR).append("\n");

        if (coordinator != null) {
            long emCurso = catalog.listar().stream()
                    .filter(e -> coordinator.numeroDeEnviosPendentes(e.chunkId()) > 0)
                    .count();
            resultado.append("Reparações em curso: ").append(emCurso).append("\n");
        }

        return resultado.toString();
    }

    private static String formatarBytes(long bytes) {
        return String.format(
                java.util.Locale.ROOT,
                "%.2f MiB",
                bytes / (1024.0 * 1024.0)
        );
    }
}