package tpf;

import java.io.IOException;
import java.util.Map;
import java.util.Set;

/** Processa comandos administrativos e operações sobre o arquivo. */
public final class CommandHandler {
    private final ArquivoLider arquivo;
    private final PubSubHub hub;
    private final ReplicaRegistry registry;

    public CommandHandler(
            ArquivoLider arquivo,
            PubSubHub hub,
            ReplicaRegistry registry
    ) {
        this.arquivo = arquivo;
        this.hub = hub;
        this.registry = registry;
    }

    private static final Set<String> ADMIN = Set.of("config", "replica-token", "replica-remover", "rajada");
    public record Reply(String text, boolean error) {}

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
                    if (!"r".equals(subcommand)) throw new IllegalArgumentException("Subcomando esperado: /config r.");
                    yield "r=" + positive(args, "n");
                }
                case "recuperar" -> {
                    long de = positive(args, "de"), ate = positive(args, "ate");
                    if (de > ate) throw new IllegalArgumentException("de deve ser menor ou igual a ate.");
                    yield "de=" + de + ", ate=" + ate;
                }case "replica-remover" -> {
                    String id = required(args, "id");

                    try {
                        boolean removed = hub.removerReplica(id);

                        if (!removed) {
                            yield "Não existe nenhuma réplica registada com o ID `"
                                    + id + "`.";
                        }

                        yield "Réplica `" + id
                                + "` removida e sessões associadas revogadas.";

                    } catch (IOException e) {
                        throw new IllegalStateException(
                                "Falha ao persistir a remoção da réplica.", e
                        );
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
            if (text.length() > 1800) text = text.substring(0, 1800) + "… [texto abreviado]";
            return new Reply(text, false);
        } catch (IllegalArgumentException e) {
            return new Reply("Erro: " + e.getMessage(), true);
        }
    }

    private static String required(Map<String, String> args, String key) {
        String value = args.get(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException(key + " é obrigatório e não pode estar vazio.");
        return value;
    }

    private static long positive(
            Map<String, String> args,
            String key
    ) {
        try {
            long value = Long.parseLong(required(args, key));

            if (value < 1 || value > 9007199254740991L) {
                throw new NumberFormatException();
            }

            return value;

        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    key + " deve ser um inteiro positivo válido."
            );
        }
    }

    private String obterEstado() {
        if (!hub.isReplicasLoaded()) {
            return "PubSubHub ainda não carregou as réplicas.";
        }

        var replicas = registry.listarReplicas();
        var catalog = arquivo.getCatalog();

        long vivas = replicas.stream()
                .filter(r -> r.estado() == HeartbeatMonitor.Estado.VIVA)
                .count();

        long suspeitas = replicas.stream()
                .filter(r -> r.estado() == HeartbeatMonitor.Estado.SUSPEITA)
                .count();

        long mortas = replicas.stream()
                .filter(r -> r.estado() == HeartbeatMonitor.Estado.MORTA)
                .count();

        StringBuilder resultado = new StringBuilder();

        resultado.append("**ESTADO DO LÍDER**\n\n");

        resultado.append("**Réplicas**\n");
        resultado.append("Registadas: ")
                .append(hub.getReplicasRegistadas()).append("\n");

        resultado.append("Conhecidas pelo registry: ")
                .append(replicas.size()).append("\n");

        resultado.append("Vivas: ").append(vivas).append("\n");
        resultado.append("Suspeitas: ").append(suspeitas).append("\n");
        resultado.append("Mortas: ").append(mortas).append("\n\n");

        resultado.append("**Detalhes das réplicas**\n");

        if (replicas.isEmpty()) {
            resultado.append("Nenhuma réplica operacional conhecida.\n");
        } else {
            for (var replica : replicas) {
                resultado.append("\n`")
                        .append(replica.id())
                        .append("` — **")
                        .append(replica.estado())
                        .append("**\n");

                resultado.append("Espaço: ")
                        .append(formatarBytes(replica.usados()))
                        .append(" / ")
                        .append(formatarBytes(replica.quota()))
                        .append("\n");

                resultado.append("Reservado: ")
                        .append(formatarBytes(replica.reservados()))
                        .append("\n");

                resultado.append("Chunks: ")
                        .append(registry.obterInventario(replica.id()).size())
                        .append("\n");
            }
        }

        resultado.append("\n**Catálogo de chunks**\n");

        resultado.append("Selados: ")
                .append(catalog.contar(Catalog.Estado.SELADO))
                .append("\n");

        resultado.append("Duráveis: ")
                .append(catalog.contar(Catalog.Estado.DURAVEL))
                .append("\n");

        resultado.append("Sub-replicados: ")
                .append(catalog.contarSubreplicados())
                .append("\n");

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
