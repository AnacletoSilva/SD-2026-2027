package tpf;

import java.io.IOException;
import java.util.Map;
import java.util.Set;

/** Processa comandos administrativos e operações sobre o arquivo. */
public final class CommandHandler {
    private final ArquivoLider arquivo;
    private final PubSubHub hub;

    public CommandHandler(ArquivoLider arquivo, PubSubHub hub) {
        this.arquivo = arquivo;
        this.hub = hub;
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
                case "estado" -> {
                    if (!hub.isReplicasLoaded()) {
                        yield "PubSubHub ainda não carregou as réplicas.";
                    }

                    yield "PubSubHub carregado; réplicas registadas="
                            + hub.getReplicasRegistadas();
                }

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
}
