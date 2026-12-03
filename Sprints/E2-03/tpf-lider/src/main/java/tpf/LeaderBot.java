
package tpf;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Set;

import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.Guild;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.commands.OptionType;
import net.dv8tion.jda.api.interactions.commands.build.Commands;
import net.dv8tion.jda.api.interactions.commands.build.OptionData;
import net.dv8tion.jda.api.interactions.commands.build.SlashCommandData;
import net.dv8tion.jda.api.interactions.commands.build.SubcommandData;
import net.dv8tion.jda.api.requests.GatewayIntent;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class LeaderBot extends ListenerAdapter {

    private final String guildId;
    private final CommandHandler handler;
    private final ArquivoLider arquivo;
    private final PubSubHub hub;
    private final ReplicaRegistry registry;
    private final HeartbeatService heartbeatService;
    private final ReplicationCoordinator replicationCoordinator;
    private final ScheduledExecutorService reconciliationScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread thread = new Thread(r, "chunk-reconciliation");
                thread.setDaemon(true);
                return thread;
            });

    public LeaderBot(String guildId) throws IOException {

        this.guildId = guildId;

        this.arquivo = new ArquivoLider(Path.of("dados-lider"));

        this.hub = new PubSubHub(
                Wire.PORTO,
                Path.of("dados-lider"),
                arquivo
        );

        this.registry = new ReplicaRegistry();

        this.heartbeatService = new HeartbeatService(
                registry,
                arquivo
        );

        replicationCoordinator = new ReplicationCoordinator(
                registry,
                arquivo.getCatalog(),
                hub,
                Path.of("dados-lider", "selados")
        );

        heartbeatService.setReplicaRecuperadaHandler(replicaId -> {
            int iniciados = replicationCoordinator.reconciliarSubreplicados();

            System.out.println(
                    "Reconciliação após recuperação de " + replicaId
                            + ": " + iniciados
                            + " chunks com novas tentativas de replicação."
            );
        });

        arquivo.setChunkSealedHandler(chunkId -> {
            try {
                replicationCoordinator.iniciarReplicacao(chunkId);
            } catch (IOException e) {
                throw new IllegalStateException(
                        "Erro ao iniciar replicação do chunk " + chunkId,
                        e
                );
            }
        });


        this.hub.setLeaderMessageHandler(this::processarMensagemReplica);

        this.handler = new CommandHandler(arquivo, hub, registry);
    }

    private void processarMensagemReplica(String replicaId, String mensagem) {
        if (mensagem == null || mensagem.isBlank()) {
            return;
        }

        if (mensagem.startsWith("HB;")) {
            heartbeatService.processarMensagem(replicaId, mensagem);
            return;
        }

        if (mensagem.startsWith("ACK;")) {
            try {
                boolean aceite =
                        replicationCoordinator.processarMensagem(
                                replicaId,
                                mensagem
                        );

                String[] partes = mensagem.split(";", -1);
                String chunkId = partes.length > 2
                        ? partes[2]
                        : "desconhecido";

                if (aceite) {
                    System.out.println(
                            "ACK aceite de " + replicaId
                                    + " para o chunk " + chunkId
                    );
                } else {
                    System.err.println(
                            "ACK rejeitado de " + replicaId
                                    + " para o chunk " + chunkId
                    );
                }

            } catch (IOException e) {
                throw new IllegalStateException(
                        "Erro ao processar ACK da réplica " + replicaId,
                        e
                );
            }
            return;
        }

        if (mensagem.startsWith("INVENTARIO;")) {
            processarInventario(replicaId, mensagem);
            return;
        }

        System.err.println(
                "Mensagem desconhecida da réplica " + replicaId + ": " + mensagem
        );
    }


    private void processarInventario(
            String replicaId,
            String mensagem
    ) {
        try {
            String[] partes = mensagem.split(";", -1);

            if (partes.length != 3) {
                throw new IllegalArgumentException(
                        "Formato INVENTARIO inválido."
                );
            }

            String idDeclarado = partes[1];

            if (!replicaId.equals(idDeclarado)) {
                throw new IllegalArgumentException(
                        "ID do inventário não corresponde à sessão autenticada."
                );
            }

            Set<String> chunks = new java.util.HashSet<>();

            if (!partes[2].isEmpty()) {
                for (String chunkId : partes[2].split(",", -1)) {
                    if (!chunks.add(chunkId)) {
                        throw new IllegalArgumentException(
                                "Chunk duplicado no inventário."
                        );
                    }
                }
            }

            registry.registarReplica(replicaId);
            registry.atualizarInventario(replicaId, chunks);

            System.out.println(
                    "Inventário recebido de " + replicaId
                            + ": " + chunks.size() + " chunks."
            );

        } catch (IllegalArgumentException e) {
            System.err.println(
                    "Inventário rejeitado de " + replicaId
                            + ": " + e.getMessage()
            );
        }
    }

    /**
     * Carrega as identidades persistidas e inicia o servidor WebSocket.
     */
    private void iniciarHub() throws IOException {

        hub.carregarReplicas();

        heartbeatService.iniciar();

        hub.start();

        iniciarReconciliaçãoPeriodica();
    }

    /**
     * Encerra o Hub e fecha o arquivo do líder.
     */
    private void encerrar() {
        try {
            arquivo.sealAllForShutdown();
        } catch (RuntimeException e) {
            System.err.println(
                    "Erro ao selar chunks no encerramento: " + e.getMessage()
            );
        }

        reconciliationScheduler.shutdownNow();
        replicationCoordinator.close();
        heartbeatService.encerrar();

        try {
            hub.stop();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("Interrupção ao encerrar o PubSubHub.");
        }

        arquivo.close();
    }

    private void iniciarReconciliaçãoPeriodica() {
        reconciliationScheduler.scheduleWithFixedDelay(
                () -> {
                    try {
                        int iniciados =
                                replicationCoordinator.reconciliarSubreplicados();

                        if (iniciados > 0) {
                            System.out.println(
                                    "Reconciliação periódica: "
                                            + iniciados
                                            + " chunks com novos envios."
                            );
                        }

                    } catch (RuntimeException e) {
                        System.err.println(
                                "Falha na reconciliação periódica: "
                                        + e.getMessage()
                        );
                    }
                },
                10,
                10,
                TimeUnit.SECONDS
        );
    }


    public static void main(String[] args)
            throws InterruptedException, IOException {

        String token = environment("DISCORD_TOKEN");
        String guildId = environment("DISCORD_GUILD_ID");

        if (!guildId.matches("[0-9]{17,20}")) {
            throw new IllegalArgumentException(
                    "DISCORD_GUILD_ID inválido."
            );
        }

        LeaderBot bot = new LeaderBot(guildId);

        // O Hub é iniciado no mesmo processo do líder.
        bot.iniciarHub();

        var jda = JDABuilder.createDefault(token)
                .enableIntents(GatewayIntent.MESSAGE_CONTENT)
                .addEventListeners(bot)
                .build();

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    bot.encerrar();
                    jda.shutdown();
                }, "leader-shutdown")
        );

        jda.awaitReady();

        Guild guild = jda.getGuildById(guildId);

        if (guild == null) {
            jda.shutdown();
            bot.encerrar();

            throw new IllegalStateException(
                    "Servidor não encontrado: confirma o convite e DISCORD_GUILD_ID."
            );
        }

        guild.updateCommands()
                .addCommands(commandDefinitions())
                .queue(
                        commands -> System.out.println(
                                "Líder online; "
                                        + commands.size()
                                        + " comandos registados no servidor de teste."
                        ),
                        error -> System.err.println(
                                "Falha ao registar comandos: "
                                        + error.getMessage()
                        )
                );
    }

    private static String environment(String name) {

        String value = System.getenv(name);

        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                    "Define a variável de ambiente " + name + "."
            );
        }

        return value.trim();
    }

    static List<SlashCommandData> commandDefinitions() {

        return List.of(
                Commands.slash(
                        "registar",
                        "Registar texto de forma durável"
                ).addOption(
                        OptionType.STRING,
                        "texto",
                        "Texto a registar",
                        true
                ),

                Commands.slash(
                        "estado",
                        "Consultar estado do líder e do PubSubHub"
                ),

                Commands.slash(
                        "config",
                        "Configuração administrativa"
                ).addSubcommands(
                        new SubcommandData(
                                "r",
                                "Configurar fator de replicação"
                        ).addOptions(
                                integer("n", "Fator de replicação")
                        )
                ),

                Commands.slash(
                        "recuperar",
                        "Recuperar intervalo"
                ).addOptions(
                        integer("de", "Primeiro registo"),
                        integer("ate", "Último registo")
                ),

                Commands.slash(
                        "replica-token",
                        "Gerar token temporário de registo de réplica"
                ),

                Commands.slash(
                        "replica-remover",
                        "Revogar uma réplica registada"
                ).addOption(
                        OptionType.STRING,
                        "id",
                        "Identificador da réplica",
                        true
                ),

                Commands.slash(
                        "rajada",
                        "Injetar registos sintéticos"
                ).addOptions(
                        integer("n", "Número de mensagens"),
                        integer("intervaloms", "Intervalo em milissegundos")
                )
        );
    }

    private static OptionData integer(
            String name,
            String description
    ) {
        return new OptionData(
                OptionType.INTEGER,
                name,
                description,
                true
        ).setMinValue(1);
    }

    @Override
    public void onSlashCommandInteraction(
            SlashCommandInteractionEvent event
    ) {

        long received = System.nanoTime();

        // Todas as respostas são inicialmente efémeras.
        event.deferReply(true).queue(hook -> {

            long elapsedMs =
                    (System.nanoTime() - received) / 1_000_000;

            System.out.println(
                    "/" + event.getName()
                            + " confirmado em "
                            + elapsedMs + " ms."
            );

            String text;

            try {

                if (!event.isFromGuild()
                        || !guildId.equals(event.getGuild().getId())) {

                    text = "Comando disponível apenas no servidor de teste configurado.";

                } else {

                    boolean admin = event.getMember() != null
                            && event.getMember().getRoles().stream()
                            .anyMatch(role ->
                                    role.getName().equals("admin-arquivo")
                            );

                    var args = new HashMap<String, String>();

                    event.getOptions().forEach(option ->
                            args.put(
                                    option.getName(),
                                    option.getAsString()
                            )
                    );

                    text = handler.handle(
                            event.getName(),
                            event.getSubcommandName(),
                            args,
                            admin
                    ).text();
                }

            } catch (RuntimeException error) {

                reportFailure(
                        event,
                        "processamento",
                        received,
                        error
                );

                text = "Erro interno ao processar o comando. Consulta a consola do líder.";
            }

            hook.editOriginal(text)
                    .setAllowedMentions(Collections.emptyList())
                    .queue(
                            message -> {},
                            error -> reportFailure(
                                    event,
                                    "resposta",
                                    received,
                                    error
                            )
                    );

        }, error -> reportFailure(
                event,
                "confirmação",
                received,
                error
        ));
    }

    private static void reportFailure(
            SlashCommandInteractionEvent event,
            String phase,
            long received,
            Throwable error
    ) {

        long elapsedMs =
                (System.nanoTime() - received) / 1_000_000;

        String code = error instanceof
                net.dv8tion.jda.api.exceptions.ErrorResponseException response
                ? Integer.toString(response.getErrorCode())
                : error.getClass().getSimpleName();

        // Não registar argumentos, tokens ou URLs de interação.
        System.err.println(
                "Falha na " + phase
                        + " de /" + event.getName()
                        + " após " + elapsedMs
                        + " ms; erro=" + code + "."
        );
    }

    @Override
    public void onMessageReceived(MessageReceivedEvent event) {

        if (!event.isFromGuild()
                || !guildId.equals(event.getGuild().getId())
                || event.getAuthor().isBot()
                || event.isWebhookMessage()
                || !event.getChannel().getName().equals("arquivo")) {
            return;
        }

        try {

            long lsn = arquivo.registar(
                    event.getAuthor().getId(),
                    "arquivo",
                    event.getMessage().getContentRaw()
            );

            event.getChannel()
                    .sendMessage("Mensagem registada com LSN " + lsn)
                    .setAllowedMentions(Collections.emptyList())
                    .queue();

        } catch (IOException e) {

            event.getChannel()
                    .sendMessage("Falha ao persistir o registo.")
                    .setAllowedMentions(Collections.emptyList())
                    .queue();
        }
    }
}
