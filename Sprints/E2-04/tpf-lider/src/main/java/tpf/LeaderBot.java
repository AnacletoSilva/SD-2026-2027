package tpf;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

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
import net.dv8tion.jda.api.utils.FileUpload;

public final class LeaderBot extends ListenerAdapter {

    @FunctionalInterface
    public interface FornecedorChunkPosse {
        DadosChunkPosse obter(String chunkId) throws IOException;
    }

    public record DadosChunkPosse(byte[] nonce, byte[] bytesChunk) {
        public DadosChunkPosse {
            Objects.requireNonNull(nonce, "nonce");
            Objects.requireNonNull(bytesChunk, "bytesChunk");
            if (bytesChunk.length == 0) {
                throw new IllegalArgumentException("bytesChunk não pode estar vazio.");
            }
            nonce = nonce.clone();
            bytesChunk = bytesChunk.clone();
        }

        public byte[] nonce() { return nonce.clone(); }
        public byte[] bytesChunk() { return bytesChunk.clone(); }
    }

    public record DesafioPossePendente(
            String replicaId,
            String pedido,
            String chunkId,
            long inicio,
            int comprimento,
            byte[] nonce,
            byte[] digestEsperado,
            long criadoEmMillis,
            long expiraEmMillis
    ) {
        public DesafioPossePendente(
                String replicaId,
                String pedido,
                String chunkId,
                long inicio,
                int comprimento,
                byte[] nonce,
                byte[] digestEsperado
        ) {
            this(replicaId, pedido, chunkId, inicio, comprimento,
                    nonce, digestEsperado,
                    System.currentTimeMillis(),
                    System.currentTimeMillis() + TTL_PADRAO_DESAFIO_MS);
        }

        public DesafioPossePendente {
            Objects.requireNonNull(replicaId, "replicaId");
            Objects.requireNonNull(pedido, "pedido");
            Objects.requireNonNull(chunkId, "chunkId");
            Objects.requireNonNull(nonce, "nonce");
            Objects.requireNonNull(digestEsperado, "digestEsperado");
            if (inicio < 0L) {
                throw new IllegalArgumentException("inicio não pode ser negativo.");
            }
            if (comprimento <= 0 || comprimento > Wire.DESAFIO_BYTES) {
                throw new IllegalArgumentException(
                        "comprimento deve estar entre 1 e " + Wire.DESAFIO_BYTES + ".");
            }
            if (digestEsperado.length != 32) {
                throw new IllegalArgumentException("digestEsperado deve ter 32 bytes (SHA-256).");
            }
            if (expiraEmMillis < criadoEmMillis) {
                throw new IllegalArgumentException("expiraEmMillis anterior a criadoEmMillis.");
            }
            nonce = nonce.clone();
            digestEsperado = digestEsperado.clone();
        }

        public boolean estaExpirado(long agoraMillis) {
            return agoraMillis >= expiraEmMillis;
        }

        public byte[] nonce() { return nonce.clone(); }
        public byte[] digestEsperado() { return digestEsperado.clone(); }
    }

    private record ChavePosse(String replicaId, String pedido) {
    }

    private static final long TTL_PADRAO_DESAFIO_MS = Wire.ACK_TIMEOUT_MS;
    private static final Path DIRETORIO_DADOS_LIDER = Path.of("dados-lider");
    private static final Path DIRETORIO_SELADOS_LIDER = Path.of("dados-lider", "selados");

    private final String guildId;
    private final CommandHandler handler;
    private final ArquivoLider arquivo;
    private final PubSubHub hub;
    private final ReplicaRegistry registry;
    private final HeartbeatService heartbeatService;
    private final ReplicationCoordinator replicationCoordinator;
    private final Recovery recovery;
    private final ReplicationConfig replicationConfig;
    private final boolean recuperacaoTotalPendenteNoArranque;
    private final Map<ChavePosse, DesafioPossePendente> desafiosPossePendentes =
            new ConcurrentHashMap<>();
    private final Map<String, Set<String>> inventariosConhecidos =
            new ConcurrentHashMap<>();
    private final Map<String, Long> pedidoHeartbeatEnviadoEmMillis =
            new ConcurrentHashMap<>();
    private final ScheduledExecutorService reconciliationScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread thread = new Thread(r, "chunk-reconciliation");
                thread.setDaemon(true);
                return thread;
            });

    private volatile Clock clock = Clock.systemUTC();
    private volatile long ttlDesafioMillis = TTL_PADRAO_DESAFIO_MS;
    private volatile FornecedorChunkPosse fornecedorChunkPosse;

    public LeaderBot(String guildId) throws IOException {

        this.guildId = guildId;

        this.recuperacaoTotalPendenteNoArranque =
                Recovery.precisaRecuperacaoTotalNoArranque(DIRETORIO_DADOS_LIDER);

        // 1) Primeiro: fonte única de R.
        this.replicationConfig = new ReplicationConfig(Wire.R_INICIAL);

        // 2) ArquivoLider recebe a config → Catalog partilha a mesma.
        this.arquivo = new ArquivoLider(DIRETORIO_DADOS_LIDER, replicationConfig);

        // 3) Hub e registry.
        this.hub = new PubSubHub(Wire.PORTO, DIRETORIO_DADOS_LIDER, arquivo);
        this.registry = new ReplicaRegistry();
        this.heartbeatService = new HeartbeatService(registry, arquivo);

        // 4) Coordinator com a mesma config.
        this.replicationCoordinator = new ReplicationCoordinator(
                registry,
                arquivo.getCatalog(),
                hub,
                DIRETORIO_SELADOS_LIDER,
                replicationConfig
        );

        this.recovery = new Recovery(
                arquivo.getCatalog(),
                registry,
                (destino, msg) -> {
                    if ("DATA".equals(msg) || msg.startsWith("DATA;")) {
                        throw new IOException("Destino de publicação inválido para FETCH.");
                    }
                    try {
                        hub.publish(destino, msg);
                    } catch (RuntimeException e) {
                        throw new IOException("Falha ao publicar FETCH em " + destino, e);
                    }
                },
                arquivo
        );

        this.fornecedorChunkPosse = criarFornecedorChunkPossePadrao();

        heartbeatService.setReplicaRecuperadaHandler(replicaId -> {
            int iniciados = replicationCoordinator.reconciliarSubreplicados();
            System.out.println(
                    "Reconciliação após recuperação de " + replicaId
                            + ": " + iniciados
                            + " chunks com novas tentativas de replicação.");
        });

        arquivo.setChunkSealedHandler(chunkId -> {
            try {
                replicationCoordinator.iniciarReplicacao(chunkId);
            } catch (IOException e) {
                throw new IllegalStateException(
                        "Erro ao iniciar replicação do chunk " + chunkId, e);
            }
        });

        this.hub.setLeaderMessageHandler(this::processarMensagemReplica);

        // 5) Handler com a mesma config + coordinator.
        this.handler = new CommandHandler(
                arquivo, hub, registry, recovery,
                replicationConfig, replicationCoordinator);
    }

    public boolean isRecuperacaoTotalPendenteNoArranque() {
        return recuperacaoTotalPendenteNoArranque;
    }

    public ReplicationConfig getReplicationConfig() {
        return replicationConfig;
    }

    public void setClock(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public void setTtlDesafioMillis(long ttlDesafioMillis) {
        if (ttlDesafioMillis <= 0) {
            throw new IllegalArgumentException("ttlDesafioMillis deve ser positivo.");
        }
        this.ttlDesafioMillis = ttlDesafioMillis;
    }

    public void registarEnvioPedidoHeartbeat(String replicaId, long instanteEnvioMillis) {
        if (replicaId != null && !replicaId.isBlank() && instanteEnvioMillis >= 0) {
            pedidoHeartbeatEnviadoEmMillis.put(replicaId, instanteEnvioMillis);
        }
    }

    public int limparDesafiosExpirados() {
        long agora = clock.millis();
        int removidos = 0;
        for (var entry : desafiosPossePendentes.entrySet()) {
            ChavePosse chave = entry.getKey();
            DesafioPossePendente desafio = entry.getValue();
            if (desafio != null && desafio.estaExpirado(agora)) {
                if (desafiosPossePendentes.remove(chave, desafio)) {
                    removidos++;
                    registrarFalhaPosseERemoverCatalogo(
                            desafio.replicaId(), desafio.chunkId(),
                            desafio.pedido(), "timeout_ack");
                }
            }
        }
        return removidos;
    }

    public int contarDesafiosPendentes() {
        limparDesafiosExpirados();
        return desafiosPossePendentes.size();
    }

    private FornecedorChunkPosse criarFornecedorChunkPossePadrao() {
        List<Path> diretoriosCandidatos = List.of(
                DIRETORIO_SELADOS_LIDER,
                DIRETORIO_SELADOS_LIDER.resolve("chunks"),
                DIRETORIO_DADOS_LIDER.resolve("chunks"),
                DIRETORIO_DADOS_LIDER
        );

        return chunkId -> {
            if (chunkId == null || !chunkId.matches("[0-9a-f]{64}")) {
                return null;
            }
            for (Path dir : diretoriosCandidatos) {
                Path bin = dir.resolve(chunkId + ".bin");
                Path hdr = dir.resolve(chunkId + ".hdr");
                if (Files.isRegularFile(bin) && Files.isRegularFile(hdr)) {
                    byte[] bytesChunk = Files.readAllBytes(bin);
                    if (bytesChunk.length == 0) {
                        throw new IOException("Chunk vazio no armazenamento do líder: " + chunkId);
                    }
                    String[] header = Files.readString(hdr, StandardCharsets.US_ASCII)
                            .trim().split(";", -1);
                    if (header.length != 3 || header[2].isBlank()) {
                        throw new IOException("Cabeçalho inválido no chunk " + chunkId);
                    }
                    byte[] nonce = Base64.getDecoder().decode(header[2]);
                    return new DadosChunkPosse(nonce, bytesChunk);
                }
            }
            return null;
        };
    }

    public void setFornecedorChunkPosse(FornecedorChunkPosse fornecedorChunkPosse) {
        this.fornecedorChunkPosse = fornecedorChunkPosse;
    }

    public void registarDesafioPosse(DesafioPossePendente desafio) {
        Objects.requireNonNull(desafio, "desafio");
        limparDesafiosExpirados();
        desafiosPossePendentes.put(
                new ChavePosse(desafio.replicaId(), desafio.pedido()), desafio);
    }

    public String criarEEnviarDesafioPosse(
            String replicaId, String chunkId,
            long inicio, int comprimento,
            byte[] nonce, byte[] bytesChunk
    ) {
        Objects.requireNonNull(replicaId, "replicaId");
        Objects.requireNonNull(chunkId, "chunkId");
        Objects.requireNonNull(nonce, "nonce");
        Objects.requireNonNull(bytesChunk, "bytesChunk");

        if (inicio < 0L || comprimento <= 0 || comprimento > Wire.DESAFIO_BYTES) {
            throw new IllegalArgumentException(
                    "Intervalo inválido para desafio POSSE: inicio="
                            + inicio + ", comprimento=" + comprimento);
        }
        long tamanhoChunk = bytesChunk.length;
        if (inicio > tamanhoChunk || comprimento > tamanhoChunk - inicio
                || inicio > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "Intervalo fora dos limites do chunk " + chunkId);
        }

        int inicioIdx = (int) inicio;
        byte[] bytesIntervalo = new byte[comprimento];
        System.arraycopy(bytesChunk, inicioIdx, bytesIntervalo, 0, comprimento);

        byte[] digestEsperado = new Wire.PosseQuestion(
                "posse-digest", chunkId, inicio, comprimento, nonce
        ).computeDigest(bytesIntervalo);

        long agora = clock.millis();
        String pedido = "posse-" + UUID.randomUUID();
        DesafioPossePendente desafio = new DesafioPossePendente(
                replicaId, pedido, chunkId, inicio, comprimento,
                nonce, digestEsperado, agora, agora + ttlDesafioMillis);

        registarDesafioPosse(desafio);

        String pergunta = new Wire.PosseQuestion(
                pedido, chunkId, inicio, comprimento, nonce).encode();

        hub.publish("tpf-r-" + replicaId, pergunta);
        return pedido;
    }

    public int executarVerificacaoPossePeriodica(Map<String, Set<String>> inventariosPorReplica) {
        limparDesafiosExpirados();

        if (inventariosPorReplica == null || inventariosPorReplica.isEmpty()) {
            return 0;
        }

        List<Map.Entry<String, String>> paresElegiveis = new ArrayList<>();
        Set<String> chunksElegiveis = new HashSet<>();

        for (var entry : inventariosPorReplica.entrySet()) {
            String replicaId = entry.getKey();
            Set<String> chunks = entry.getValue();
            if (replicaId == null || replicaId.isBlank()
                    || chunks == null || chunks.isEmpty()) {
                continue;
            }
            ReplicaRegistry.ReplicaSnapshot snap = registry.obterReplica(replicaId);
            if (snap != null && snap.estado() == HeartbeatMonitor.Estado.MORTA) {
                continue;
            }
            for (String chunkId : chunks) {
                if (chunkId != null && !chunkId.isBlank()) {
                    paresElegiveis.add(Map.entry(replicaId, chunkId));
                    chunksElegiveis.add(chunkId);
                }
            }
        }

        if (paresElegiveis.isEmpty() || chunksElegiveis.isEmpty()) {
            return 0;
        }

        final ArquivoLider.DesafioGuardado desafio;
        try {
            desafio = arquivo.consumirDesafioDisponivel(chunksElegiveis);
        } catch (IOException e) {
            System.err.println(
                    "Falha de I/O ao consumir desafio POSSE de desafios.txt: " + e.getMessage());
            return 0;
        }

        if (desafio == null) {
            return 0;
        }

        List<String> replicasComChunk = new ArrayList<>();
        for (var par : paresElegiveis) {
            if (par.getValue().equals(desafio.chunkId())) {
                replicasComChunk.add(par.getKey());
            }
        }

        if (replicasComChunk.isEmpty()) {
            return 0;
        }

        String replicaEscolhida = replicasComChunk.get(
                ThreadLocalRandom.current().nextInt(replicasComChunk.size()));

        long agora = clock.millis();
        String pedido = "posse-" + UUID.randomUUID();
        ChavePosse chave = new ChavePosse(replicaEscolhida, pedido);
        DesafioPossePendente pendente = new DesafioPossePendente(
                replicaEscolhida, pedido, desafio.chunkId(),
                desafio.inicio(), desafio.comprimento(),
                desafio.nonce(), desafio.esperado(),
                agora, agora + ttlDesafioMillis);

        registarDesafioPosse(pendente);

        String pergunta = new Wire.PosseQuestion(
                pedido, desafio.chunkId(), desafio.inicio(),
                desafio.comprimento(), desafio.nonce()).encode();

        try {
            hub.publish("tpf-r-" + replicaEscolhida, pergunta);
            return 1;
        } catch (RuntimeException e) {
            desafiosPossePendentes.remove(chave, pendente);
            registrarFalhaPosseERemoverCatalogo(
                    replicaEscolhida, desafio.chunkId(), pedido, "falha_publish");
            System.err.println(
                    "Falha ao publicar desafio POSSE para " + replicaEscolhida
                            + " (chunk=" + desafio.chunkId() + "): " + e.getMessage());
            return 0;
        }
    }

    private void registrarFalhaPosseERemoverCatalogo(
            String replicaId, String chunkId, String pedido, String motivo
    ) {
        try {
            arquivo.registarEvento(
                    "POSSE_FALHOU", "POSSE", chunkId,
                    "replica=" + replicaId + ";pedido=" + pedido + ";motivo=" + motivo);
        } catch (IOException e) {
            System.err.println("Erro ao registar POSSE_FALHOU: " + e.getMessage());
        }
        try {
            arquivo.getCatalog().removerReplica(chunkId, replicaId);
        } catch (IOException | RuntimeException e) {
            System.err.println(
                    "Erro ao remover réplica " + replicaId + " do chunk " + chunkId
                            + " após POSSE_FALHOU: " + e.getMessage());
        }
    }

    private Map<String, Set<String>> obterInventariosConhecidos() {
        Map<String, Set<String>> resultado = new LinkedHashMap<>();
        for (var entry : inventariosConhecidos.entrySet()) {
            if (entry.getKey() != null && !entry.getKey().isBlank()
                    && entry.getValue() != null) {
                resultado.put(entry.getKey(), Set.copyOf(entry.getValue()));
            }
        }
        Map<String, Set<String>> doRegistry = tentarLerInventariosDoRegistry();
        for (var entry : doRegistry.entrySet()) {
            resultado.putIfAbsent(entry.getKey(), entry.getValue());
        }
        return resultado;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Set<String>> tentarLerInventariosDoRegistry() {
        if (registry == null) return Map.of();
        try {
            Method getInventarios = registry.getClass().getMethod("getInventarios");
            Object valor = getInventarios.invoke(registry);
            if (valor instanceof Map<?, ?> mapa) {
                Map<String, Set<String>> convertido = new LinkedHashMap<>();
                for (var e : mapa.entrySet()) {
                    if (e.getKey() instanceof String replicaId
                            && e.getValue() instanceof Collection<?> col) {
                        Set<String> ids = new HashSet<>();
                        for (Object item : col) {
                            if (item instanceof String s && !s.isBlank()) {
                                ids.add(s);
                            }
                        }
                        if (!ids.isEmpty()) {
                            convertido.put(replicaId, Set.copyOf(ids));
                        }
                    }
                }
                if (!convertido.isEmpty()) {
                    return convertido;
                }
            }
        } catch (ReflectiveOperationException | RuntimeException ignored) {
        }
        return Map.of();
    }

    private void processarMensagemReplica(String replicaId, String mensagem) {
        if (mensagem == null || mensagem.isBlank()) {
            return;
        }

        if (mensagem.startsWith("HB;")) {
            long chegadaHb = clock.millis();
            heartbeatService.processarMensagem(replicaId, mensagem);
            Long envioPedido = pedidoHeartbeatEnviadoEmMillis.remove(replicaId);
            if (envioPedido != null && chegadaHb >= envioPedido) {
                recovery.registarTempoRespostaHeartbeat(replicaId, chegadaHb - envioPedido);
            }
            return;
        }

        if (mensagem.startsWith("ACK;")) {
            try {
                boolean aceite = replicationCoordinator.processarMensagem(replicaId, mensagem);
                String[] partes = mensagem.split(";", -1);
                String chunkId = partes.length > 2 ? partes[2] : "desconhecido";
                if (aceite) {
                    System.out.println("ACK aceite de " + replicaId + " para o chunk " + chunkId);
                } else {
                    System.err.println("ACK rejeitado de " + replicaId + " para o chunk " + chunkId);
                }
            } catch (IOException e) {
                throw new IllegalStateException(
                        "Erro ao processar ACK da réplica " + replicaId, e);
            }
            return;
        }

        if (mensagem.startsWith("INVENTARIO;")) {
            processarInventario(replicaId, mensagem);
            recovery.registarInventarioRecebido(replicaId, mensagem);
            return;
        }

        if ("MANIFESTO".equals(mensagem) || mensagem.startsWith("MANIFESTO;")) {
            if (!recovery.processarMensagemManifesto(replicaId, mensagem)) {
                System.err.println("Mensagem MANIFESTO inválida de " + replicaId);
            }
            return;
        }

        if ("POSSE".equals(mensagem) || mensagem.startsWith("POSSE;")) {
            processarPosse(replicaId, mensagem);
            return;
        }

        if ("DATA".equals(mensagem) || mensagem.startsWith("DATA;")) {
            if (!recovery.processarMensagemData(replicaId, mensagem)) {
                System.err.println(
                        "Mensagem DATA não correlacionada ou inválida de " + replicaId);
            }
            return;
        }

        System.err.println("Mensagem desconhecida da réplica " + replicaId + ": " + mensagem);
    }

    public boolean processarPosse(String replicaId, String mensagem) {
        limparDesafiosExpirados();

        final Wire.Posse posse;
        try {
            posse = Wire.Posse.decode(mensagem);
        } catch (IllegalArgumentException e) {
            System.err.println("Resposta POSSE inválida de " + replicaId
                    + ": " + e.getMessage());
            return false;
        }

        if (!replicaId.equals(posse.replica())) {
            System.err.println("Resposta POSSE rejeitada de " + replicaId
                    + ": replicaId divergente (" + posse.replica() + ").");
            return false;
        }

        ChavePosse chave = new ChavePosse(posse.replica(), posse.pedido());
        DesafioPossePendente desafio = desafiosPossePendentes.get(chave);
        if (desafio == null) {
            System.err.println("Resposta POSSE rejeitada de " + posse.replica()
                    + ": sem desafio pendente para o pedido " + posse.pedido() + ".");
            return false;
        }

        if (desafio.estaExpirado(clock.millis())) {
            if (desafiosPossePendentes.remove(chave, desafio)) {
                registrarFalhaPosseERemoverCatalogo(
                        desafio.replicaId(), desafio.chunkId(),
                        desafio.pedido(), "timeout_ack");
            }
            System.err.println("Resposta POSSE rejeitada de " + posse.replica()
                    + ": desafio expirado para o pedido " + posse.pedido() + ".");
            return false;
        }

        if (!MessageDigest.isEqual(desafio.digestEsperado(), posse.sha256Digest())) {
            if (desafiosPossePendentes.remove(chave, desafio)) {
                registrarFalhaPosseERemoverCatalogo(
                        desafio.replicaId(), desafio.chunkId(),
                        desafio.pedido(), "hash_invalido");
            }
            System.err.println("Resposta POSSE rejeitada de " + posse.replica()
                    + ": hash inválido para o pedido " + posse.pedido() + ".");
            return false;
        }

        desafiosPossePendentes.remove(chave, desafio);
        System.out.println(
                "Prova POSSE válida de " + posse.replica()
                        + " para o pedido " + posse.pedido()
                        + " (chunk=" + desafio.chunkId()
                        + ", inicio=" + desafio.inicio()
                        + ", comprimento=" + desafio.comprimento() + ").");
        return true;
    }

    private void processarInventario(String replicaId, String mensagem) {
        try {
            String[] partes = mensagem.split(";", -1);
            if (partes.length != 3) {
                throw new IllegalArgumentException("Formato INVENTARIO inválido.");
            }
            String idDeclarado = partes[1];
            if (!replicaId.equals(idDeclarado)) {
                throw new IllegalArgumentException(
                        "ID do inventário não corresponde à sessão autenticada.");
            }
            Set<String> chunks = new HashSet<>();
            if (!partes[2].isEmpty()) {
                for (String chunkId : partes[2].split(",", -1)) {
                    if (!chunks.add(chunkId)) {
                        throw new IllegalArgumentException("Chunk duplicado no inventário.");
                    }
                }
            }
            registry.registarReplica(replicaId);
            registry.atualizarInventario(replicaId, chunks);
            inventariosConhecidos.put(replicaId, Set.copyOf(chunks));
            sincronizarCatalogoComInventario(replicaId, chunks);
            System.out.println("Inventário recebido de " + replicaId
                    + ": " + chunks.size() + " chunks.");
        } catch (IllegalArgumentException e) {
            System.err.println("Inventário rejeitado de " + replicaId
                    + ": " + e.getMessage());
        }
    }

    private void sincronizarCatalogoComInventario(String replicaId, Set<String> chunks) {
        if (replicaId == null || replicaId.isBlank()) return;
        Catalog catalog = arquivo.getCatalog();
        if (catalog == null) return;

        Set<String> chunksInventario = new HashSet<>();
        if (chunks != null) {
            for (String chunkId : chunks) {
                if (chunkId == null || chunkId.isBlank()) continue;
                String id = chunkId.trim();
                chunksInventario.add(id);
                try {
                    catalog.confirmar(id, replicaId);
                } catch (IllegalArgumentException ignored) {
                    // Chunk ainda não presente no catálogo
                } catch (IOException e) {
                    System.err.println("Erro ao confirmar réplica " + replicaId
                            + " no chunk " + id + ": " + e.getMessage());
                }
            }
        }

        for (Catalog.Entrada entrada : catalog.listar()) {
            String chunkId = entrada.chunkId();
            if (!chunksInventario.contains(chunkId)
                    && entrada.replicas().contains(replicaId)) {
                try {
                    catalog.removerReplica(chunkId, replicaId);
                } catch (IOException | RuntimeException e) {
                    System.err.println("Erro ao remover réplica " + replicaId
                            + " do chunk " + chunkId + ": " + e.getMessage());
                }
            }
        }
    }

    private void iniciarHub() throws IOException {
        hub.carregarReplicas();
        heartbeatService.iniciar();
        hub.start();

        if (recuperacaoTotalPendenteNoArranque) {
            System.out.println(
                    "Detetada master.key sem catalogo.txt: a executar recuperação total...");
            byte[] masterKey = Files.readAllBytes(DIRETORIO_DADOS_LIDER.resolve("master.key"));
            Recovery.ResultadoRecuperacaoTotal<String> resultadoTotal = recovery.recuperarTudo(
                    masterKey,
                    Wire.ESPERA_MANIFESTO_MS,
                    conteudoPlaintext -> {
                        String linhas = new String(conteudoPlaintext, StandardCharsets.UTF_8);
                        for (String linha : linhas.split("\\R")) {
                            if (linha.isBlank() || linha.startsWith("versao=")) continue;
                            String[] campos = linha.split(";", -1);
                            if (campos.length >= 4) {
                                String chunkId = campos[0].trim();
                                long lsnDe = Long.parseLong(campos[1].trim());
                                long lsnAte = Long.parseLong(campos[2].trim());
                                long tamanho = Long.parseLong(campos[3].trim());
                                arquivo.getCatalog().adicionar(chunkId, lsnDe, lsnAte, tamanho);
                            }
                        }
                    },
                    List.of(),
                    this::processarInventario,
                    Recovery.decifradorPadraoComChaveMestre(masterKey),
                    null,
                    (registosOrdenados, ultimoLsn) -> {
                        byte[] bytesLog = (String.join("\n", registosOrdenados)
                                + (registosOrdenados.isEmpty() ? "" : "\n"))
                                .getBytes(StandardCharsets.UTF_8);
                        Recovery.escreverFicheiroAtomico(
                                DIRETORIO_DADOS_LIDER.resolve("registos.log"),
                                bytesLog);
                        arquivo.atualizarProximoLsnAposRecuperacao(ultimoLsn);
                    }
            );
            System.out.println("Recuperação total concluída=" + resultadoTotal.executada()
                    + ", registos=" + resultadoTotal.totalRegistos()
                    + ", intervalo=" + resultadoTotal.lsnDe() + ".." + resultadoTotal.lsnAte());
        }

        iniciarReconciliaçãoPeriodica();
    }

    private void encerrar() {
        try {
            arquivo.sealAllForShutdown();
        } catch (RuntimeException e) {
            System.err.println("Erro ao selar chunks no encerramento: " + e.getMessage());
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
                        int iniciados = replicationCoordinator.reconciliarSubreplicados();
                        if (iniciados > 0) {
                            System.out.println("Reconciliação periódica: "
                                    + iniciados + " chunks com novos envios.");
                        }
                    } catch (RuntimeException e) {
                        System.err.println("Falha na reconciliação periódica: "
                                + e.getMessage());
                    }
                    try {
                        int excessosRemovidos = replicationCoordinator.removerExcesso();
                        if (excessosRemovidos > 0) {
                            System.out.println("Remoção de excesso periódica: "
                                    + excessosRemovidos + " cópias removidas.");
                        }
                    } catch (RuntimeException e) {
                        System.err.println("Falha na remoção periódica de excesso: "
                                + e.getMessage());
                    }
                    try {
                        int desafiosEnviados = executarVerificacaoPossePeriodica(
                                obterInventariosConhecidos());
                        if (desafiosEnviados > 0) {
                            System.out.println("Verificação periódica POSSE: "
                                    + desafiosEnviados + " desafios enviados.");
                        }
                    } catch (RuntimeException e) {
                        System.err.println("Falha na verificação periódica POSSE: "
                                + e.getMessage());
                    }
                },
                Wire.RECONCILIACAO_MS,
                Wire.RECONCILIACAO_MS,
                TimeUnit.MILLISECONDS);
    }

    public static void main(String[] args) throws InterruptedException, IOException {
        String token = environment("DISCORD_TOKEN");
        String guildId = environment("DISCORD_GUILD_ID");
        if (!guildId.matches("[0-9]{17,20}")) {
            throw new IllegalArgumentException("DISCORD_GUILD_ID inválido.");
        }

        LeaderBot bot = new LeaderBot(guildId);
        bot.iniciarHub();

        var jda = JDABuilder.createDefault(token)
                .enableIntents(GatewayIntent.MESSAGE_CONTENT)
                .addEventListeners(bot)
                .build();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            bot.encerrar();
            jda.shutdown();
        }, "leader-shutdown"));

        jda.awaitReady();
        Guild guild = jda.getGuildById(guildId);
        if (guild == null) {
            jda.shutdown();
            bot.encerrar();
            throw new IllegalStateException(
                    "Servidor não encontrado: confirma o convite e DISCORD_GUILD_ID.");
        }

        guild.updateCommands()
                .addCommands(commandDefinitions())
                .queue(
                        commands -> System.out.println(
                                "Líder online; " + commands.size()
                                        + " comandos registados no servidor de teste."),
                        error -> System.err.println(
                                "Falha ao registar comandos: " + error.getMessage()));
    }

    private static String environment(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                    "Define a variável de ambiente " + name + ".");
        }
        return value.trim();
    }

    static List<SlashCommandData> commandDefinitions() {
        return List.of(
                Commands.slash("registar", "Registar texto de forma durável")
                        .addOption(OptionType.STRING, "texto", "Texto a registar", true),
                Commands.slash("estado", "Consultar estado do líder e do PubSubHub"),
                Commands.slash("config", "Configuração administrativa")
                        .addSubcommands(new SubcommandData("r", "Configurar fator de replicação")
                                .addOptions(integer("n", "Fator de replicação"))),
                Commands.slash("recuperar", "Recuperar intervalo")
                        .addOptions(
                                integer("de", "Primeiro registo"),
                                integer("ate", "Último registo")),
                Commands.slash("replica-token", "Gerar token temporário de registo de réplica"),
                Commands.slash("replica-remover", "Revogar uma réplica registada")
                        .addOption(OptionType.STRING, "id", "Identificador da réplica", true),
                Commands.slash("rajada", "Injetar registos sintéticos")
                        .addOptions(
                                integer("n", "Número de mensagens"),
                                integer("intervaloms", "Intervalo em milissegundos"))
        );
    }

    private static OptionData integer(String name, String description) {
        return new OptionData(OptionType.INTEGER, name, description, true)
                .setMinValue(1);
    }

    @Override
    public void onSlashCommandInteraction(SlashCommandInteractionEvent event) {
        long received = System.nanoTime();
        event.deferReply(true).queue(hook -> {
            long elapsedMs = (System.nanoTime() - received) / 1_000_000;
            System.out.println("/" + event.getName() + " confirmado em " + elapsedMs + " ms.");

            CommandHandler.Reply reply;
            try {
                if (!event.isFromGuild()
                        || !guildId.equals(event.getGuild().getId())) {
                    reply = new CommandHandler.Reply(
                            "Comando disponível apenas no servidor de teste configurado.",
                            true);
                } else {
                    boolean admin = event.getMember() != null
                            && event.getMember().getRoles().stream()
                            .anyMatch(role -> role.getName().equals("admin-arquivo"));
                    var args = new HashMap<String, String>();
                    event.getOptions().forEach(option ->
                            args.put(option.getName(), option.getAsString()));
                    reply = handler.handle(
                            event.getName(), event.getSubcommandName(), args, admin);
                }
            } catch (RuntimeException error) {
                reportFailure(event, "processamento", received, error);
                reply = new CommandHandler.Reply(
                        "Erro interno ao processar o comando. Consulta a consola do líder.",
                        true);
            }

            // Se a resposta tem anexo, envia o ficheiro com o texto como
            // mensagem de acompanhamento. Caso contrário, envia só o texto.
            if (reply.temAnexo()) {
                FileUpload anexo = FileUpload.fromData(
                        reply.anexoConteudo().getBytes(StandardCharsets.UTF_8),
                        reply.anexoNome());
                hook.editOriginal(reply.text())
                        .setAllowedMentions(Collections.emptyList())
                        .setFiles(anexo)
                        .queue(
                                message -> {},
                                error -> reportFailure(event, "resposta", received, error));
            } else {
                hook.editOriginal(reply.text())
                        .setAllowedMentions(Collections.emptyList())
                        .queue(
                                message -> {},
                                error -> reportFailure(event, "resposta", received, error));
            }
        }, error -> reportFailure(event, "confirmação", received, error));
    }

    private static void reportFailure(
            SlashCommandInteractionEvent event,
            String phase,
            long received,
            Throwable error
    ) {
        long elapsedMs = (System.nanoTime() - received) / 1_000_000;
        String code = error instanceof
                net.dv8tion.jda.api.exceptions.ErrorResponseException response
                ? Integer.toString(response.getErrorCode())
                : error.getClass().getSimpleName();
        System.err.println(
                "Falha na " + phase + " de /" + event.getName()
                        + " após " + elapsedMs + " ms; erro=" + code + ".");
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
                    event.getMessage().getContentRaw());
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