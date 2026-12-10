package tpf;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;
import java.util.function.Function;

public final class Recovery {

    @FunctionalInterface
    public interface PublicadorHub {
        void publicar(String destino, String mensagem) throws IOException;
    }

    @FunctionalInterface
    public interface DecifradorChunk<T> {
        List<T> decifrarEExtrair(
                Catalog.Entrada entrada,
                Wire.Data data,
                long lsnDe,
                long lsnAte
        ) throws GeneralSecurityException, IOException;
    }

    @FunctionalInterface
    public interface OuvinteChunkValido {
        void aceitar(Catalog.Entrada entrada, String replicaId, Wire.Data data);
    }

    @FunctionalInterface
    public interface ReconstrutorCatalogoManifesto {
        void aplicarManifesto(byte[] manifestoAberto) throws IOException;
    }

    @FunctionalInterface
    public interface AplicadorInventario {
        void aplicar(String replicaId, String mensagemInventario);
    }

    @FunctionalInterface
    public interface EscritorEstadoRecuperado<T> {
        void persistirEstadoRecuperado(
                List<T> registosOrdenados,
                long ultimoLsnRecuperado
        ) throws IOException;
    }

    public record InventarioRecebido(String replicaId, String mensagem) {
        public InventarioRecebido {
            Objects.requireNonNull(replicaId, "replicaId");
            Objects.requireNonNull(mensagem, "mensagem");
        }
    }

    public record ManifestoRecebido(
            String replicaId,
            long versao,
            byte[] conteudoCodificado
    ) {
        public ManifestoRecebido {
            Objects.requireNonNull(replicaId, "replicaId");
            Objects.requireNonNull(conteudoCodificado, "conteudoCodificado");
            conteudoCodificado = conteudoCodificado.clone();
        }

        public byte[] conteudoCodificado() {
            return conteudoCodificado.clone();
        }
    }

    public record ManifestoAberto(
            String replicaId,
            long versao,
            byte[] conteudoPlaintext
    ) {
        public ManifestoAberto {
            Objects.requireNonNull(replicaId, "replicaId");
            Objects.requireNonNull(conteudoPlaintext, "conteudoPlaintext");
            conteudoPlaintext = conteudoPlaintext.clone();
        }

        public byte[] conteudoPlaintext() {
            return conteudoPlaintext.clone();
        }
    }

    public record ResultadoRecuperacaoTotal<T>(
            boolean executada,
            String replicaManifestoEscolhida,
            long versaoManifesto,
            long lsnDe,
            long lsnAte,
            int totalRegistos,
            List<T> registos,
            List<String> chunksSemReplicaDisponivel
    ) {
        public ResultadoRecuperacaoTotal {
            registos = List.copyOf(registos);
            chunksSemReplicaDisponivel = List.copyOf(chunksSemReplicaDisponivel);
        }
    }

    public record CandidataReplica(
            ReplicaRegistry.ReplicaSnapshot snapshot,
            long tempoRespostaHeartbeatMs
    ) {
        public CandidataReplica {
            Objects.requireNonNull(snapshot, "snapshot");
        }

        public String id() {
            return snapshot.id();
        }
    }

    public record LacunaLsn(long de, long ate) {
        public LacunaLsn {
            if (de <= 0 || ate < de) {
                throw new IllegalArgumentException(
                        "Intervalo de lacuna inválido: " + de + ".." + ate
                );
            }
        }
    }

    public record ChunkSemReplica(
            String chunkId,
            long lsnDe,
            long lsnAte
    ) {
        public ChunkSemReplica {
            Objects.requireNonNull(chunkId, "chunkId");
            if (lsnDe <= 0 || lsnAte < lsnDe) {
                throw new IllegalArgumentException(
                        "Intervalo LSN inválido para chunk sem réplica: " + lsnDe + ".." + lsnAte
                );
            }
        }
    }

    public record ReplicaUsada(
            String chunkId,
            String replicaId,
            long lsnDe,
            long lsnAte
    ) {
        public ReplicaUsada {
            Objects.requireNonNull(chunkId, "chunkId");
            Objects.requireNonNull(replicaId, "replicaId");
        }
    }

    public record FalhaIntegridade(
            String chunkId,
            String replicaId,
            String pedido,
            String motivo
    ) {
        public FalhaIntegridade {
            Objects.requireNonNull(chunkId, "chunkId");
            Objects.requireNonNull(replicaId, "replicaId");
            Objects.requireNonNull(pedido, "pedido");
            Objects.requireNonNull(motivo, "motivo");
        }
    }

    private record PedidoPendente(
            String pedido,
            String replicaId,
            String chunkId,
            CompletableFuture<Wire.Data> futuro
    ) {
    }

    private record PacoteCifradoManifesto(
            String id,
            int keyVersion,
            byte[] salt,
            byte[] nonce,
            byte[] ciphertext
    ) {
    }

    public record ResultadoRecuperacao<T>(
            long lsnDe,
            long lsnAte,
            List<T> registos,
            List<LacunaLsn> lacunas,
            List<String> chunksSemReplicaDisponivel,
            List<ChunkSemReplica> intervalosSemReplica,
            List<ReplicaUsada> replicasUsadas,
            List<FalhaIntegridade> falhasIntegridade
    ) {
        public ResultadoRecuperacao(
                long lsnDe,
                long lsnAte,
                List<T> registos,
                List<LacunaLsn> lacunas,
                List<String> chunksSemReplicaDisponivel
        ) {
            this(
                    lsnDe,
                    lsnAte,
                    registos,
                    lacunas,
                    chunksSemReplicaDisponivel,
                    List.of(),
                    List.of(),
                    List.of()
            );
        }

        public ResultadoRecuperacao(
                long lsnDe,
                long lsnAte,
                List<T> registos,
                List<LacunaLsn> lacunas,
                List<String> chunksSemReplicaDisponivel,
                List<ChunkSemReplica> intervalosSemReplica
        ) {
            this(
                    lsnDe,
                    lsnAte,
                    registos,
                    lacunas,
                    chunksSemReplicaDisponivel,
                    intervalosSemReplica,
                    List.of(),
                    List.of()
            );
        }

        public ResultadoRecuperacao {
            registos = List.copyOf(registos);
            lacunas = List.copyOf(lacunas);
            chunksSemReplicaDisponivel = List.copyOf(chunksSemReplicaDisponivel);
            intervalosSemReplica = List.copyOf(intervalosSemReplica);
            replicasUsadas = List.copyOf(replicasUsadas);
            falhasIntegridade = List.copyOf(falhasIntegridade);
        }
    }

    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final PublicadorHub publicador;
    private final ArquivoLider arquivo;
    private final Clock clock;
    private final long timeoutMs;
    private final Map<String, PedidoPendente> pedidosPendentes = new ConcurrentHashMap<>();
    private final Map<String, Long> temposRespostaHeartbeatMs = new ConcurrentHashMap<>();
    private final List<ManifestoRecebido> manifestosRecolhidos =
            Collections.synchronizedList(new ArrayList<>());
    private final List<InventarioRecebido> inventariosRecolhidos =
            Collections.synchronizedList(new ArrayList<>());
    private volatile boolean aRecolherInventarios = false;

    public Recovery(
            Catalog catalog,
            ReplicaRegistry registry,
            PublicadorHub publicador,
            ArquivoLider arquivo
    ) {
        this(catalog, registry, publicador, arquivo, Clock.systemUTC(), Wire.ACK_TIMEOUT_MS);
    }

    public Recovery(
            Catalog catalog,
            ReplicaRegistry registry,
            PublicadorHub publicador,
            ArquivoLider arquivo,
            Clock clock,
            long timeoutMs
    ) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.publicador = Objects.requireNonNull(publicador, "publicador");
        this.arquivo = arquivo;
        this.clock = Objects.requireNonNull(clock, "clock");
        if (timeoutMs <= 0) {
            throw new IllegalArgumentException("timeoutMs deve ser positivo.");
        }
        this.timeoutMs = timeoutMs;
    }

    public static boolean precisaRecuperacaoTotalNoArranque(Path diretorioDados) {
        Objects.requireNonNull(diretorioDados, "diretorioDados");
        Path masterKey = diretorioDados.resolve("master.key");
        Path catalogoTxt = diretorioDados.resolve("catalogo.txt");
        return Files.isRegularFile(masterKey) && !Files.exists(catalogoTxt);
    }

    public void registarManifestoRecebido(ManifestoRecebido manifesto) {
        if (manifesto != null) {
            manifestosRecolhidos.add(manifesto);
        }
    }

    public boolean processarMensagemManifesto(String origemReplicaId, String mensagemRaw) {
        if (mensagemRaw == null || !mensagemRaw.startsWith("MANIFESTO;")) {
            return false;
        }
        if (origemReplicaId == null || origemReplicaId.isBlank()) {
            return false;
        }
        try {
            ManifestoRecebido convertido = parseManifesto3Campos(origemReplicaId, mensagemRaw);
            registarManifestoRecebido(convertido);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static ManifestoRecebido parseManifesto3Campos(
            String origemReplicaId,
            String mensagemRaw
    ) {
        String[] partes = mensagemRaw.split(";", 3);
        if (partes.length != 3 || !"MANIFESTO".equals(partes[0])) {
            throw new IllegalArgumentException("Formato MANIFESTO inválido.");
        }

        long versao;
        try {
            versao = Long.parseLong(partes[1].trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Versão do manifesto inválida.", e);
        }
        if (versao < 0) {
            throw new IllegalArgumentException("Versão do manifesto não pode ser negativa.");
        }

        String base64Conteudo = partes[2].trim();
        if (base64Conteudo.isEmpty()) {
            throw new IllegalArgumentException("Conteúdo Base64 do manifesto vazio.");
        }

        byte[] conteudoCodificado;
        try {
            conteudoCodificado = Base64.getDecoder().decode(base64Conteudo);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Base64 inválido no manifesto.", e);
        }

        return new ManifestoRecebido(origemReplicaId, versao, conteudoCodificado);
    }

    public void registarInventarioRecebido(String replicaId, String mensagemInventario) {
        if (aRecolherInventarios
                && replicaId != null && !replicaId.isBlank()
                && mensagemInventario != null && !mensagemInventario.isBlank()) {
            inventariosRecolhidos.add(new InventarioRecebido(replicaId, mensagemInventario));
        }
    }

    public ManifestoAberto escolherManifestoMaisAltoValido(
            byte[] masterKey,
            List<ManifestoRecebido> candidatos
    ) {
        Objects.requireNonNull(masterKey, "masterKey");
        if (candidatos == null || candidatos.isEmpty()) {
            return null;
        }

        ManifestoAberto melhor = null;
        for (ManifestoRecebido m : candidatos) {
            if (m == null || m.replicaId() == null || m.replicaId().isBlank() || m.versao() < 0) {
                continue;
            }
            try {
                PacoteCifradoManifesto pacote = extrairPacoteCifradoManifesto(m);
                byte[] plain = abrirPayloadComMasterKey(
                        masterKey,
                        pacote.id(),
                        pacote.keyVersion(),
                        pacote.salt(),
                        pacote.nonce(),
                        pacote.ciphertext()
                );
                if (!conteudoPlaintextValido(plain)) {
                    continue;
                }

                OptionalLong versaoAutenticada = extrairVersaoAutenticada(plain);
                if (versaoAutenticada.isEmpty()) {
                    // Sem versão explícita autenticada no plaintext: rejeita candidato
                    continue;
                }

                long versaoConfiavel = versaoAutenticada.getAsLong();
                if (versaoConfiavel < 0 || versaoConfiavel != m.versao()) {
                    // Versão exterior não corresponde à versão autenticada dentro do conteúdo
                    continue;
                }

                if (melhor == null || versaoConfiavel > melhor.versao()) {
                    melhor = new ManifestoAberto(m.replicaId(), versaoConfiavel, plain);
                }
            } catch (GeneralSecurityException | IllegalArgumentException e) {
                // Falha na autenticação GCM, decifragem, versão inconsistente ou formato inválido
            }
        }
        return melhor;
    }

    private static OptionalLong extrairVersaoAutenticada(byte[] plain) {
        String texto = new String(plain, StandardCharsets.UTF_8).trim();
        if (texto.isEmpty()) {
            return OptionalLong.empty();
        }
        for (String linha : texto.split("\\R")) {
            String l = linha.trim();
            if (l.isEmpty()) {
                continue;
            }
            String lower = l.toLowerCase(Locale.ROOT);
            if (lower.startsWith("versao=")) {
                return OptionalLong.of(Long.parseLong(l.substring("versao=".length()).trim()));
            }
            if (lower.startsWith("version=")) {
                return OptionalLong.of(Long.parseLong(l.substring("version=".length()).trim()));
            }
            if (lower.startsWith("versao:")) {
                return OptionalLong.of(Long.parseLong(l.substring("versao:".length()).trim()));
            }
            if (lower.startsWith("version:")) {
                return OptionalLong.of(Long.parseLong(l.substring("version:".length()).trim()));
            }
            break;
        }
        return OptionalLong.empty();
    }

    private static PacoteCifradoManifesto extrairPacoteCifradoManifesto(ManifestoRecebido m) {
        byte[] raw = m.conteudoCodificado();
        if (raw == null || raw.length == 0) {
            throw new IllegalArgumentException("Conteúdo cifrado do manifesto vazio.");
        }

        // Formato textual estruturado:
        // id;keyVersion;saltBase64;nonceBase64;ciphertextBase64
        // ou id;saltBase64;nonceBase64;ciphertextBase64
        String texto = new String(raw, StandardCharsets.UTF_8).trim();
        if (!texto.isEmpty() && texto.indexOf('\0') < 0) {
            String[] partes = texto.split(";", -1);
            if (partes.length == 5) {
                String id = partes[0].trim().isEmpty() ? m.replicaId() : partes[0].trim();
                int keyVersion = Integer.parseInt(partes[1].trim());
                byte[] salt = Base64.getDecoder().decode(partes[2].trim());
                byte[] nonce = Base64.getDecoder().decode(partes[3].trim());
                byte[] ciphertext = Base64.getDecoder().decode(partes[4].trim());
                return new PacoteCifradoManifesto(id, keyVersion, salt, nonce, ciphertext);
            }
            if (partes.length == 4) {
                String id = partes[0].trim().isEmpty() ? m.replicaId() : partes[0].trim();
                byte[] salt = Base64.getDecoder().decode(partes[1].trim());
                byte[] nonce = Base64.getDecoder().decode(partes[2].trim());
                byte[] ciphertext = Base64.getDecoder().decode(partes[3].trim());
                int keyVersion = (int) Math.max(1L, Math.min(Integer.MAX_VALUE, m.versao()));
                return new PacoteCifradoManifesto(id, keyVersion, salt, nonce, ciphertext);
            }
        }

        // Formato binário compacto:
        // 1 byte idLen + id (UTF-8) + 1 byte keyVersion + 1 byte saltLen + salt + 1 byte nonceLen + nonce + ciphertext
        if (raw.length < 6) {
            throw new IllegalArgumentException("Pacote cifrado do manifesto demasiado curto.");
        }
        int idx = 0;
        int idLen = Byte.toUnsignedInt(raw[idx++]);
        if (idLen <= 0 || idx + idLen + 3 >= raw.length) {
            throw new IllegalArgumentException("Comprimento de id inválido no manifesto.");
        }
        String id = new String(raw, idx, idLen, StandardCharsets.UTF_8);
        idx += idLen;

        int keyVersion = Byte.toUnsignedInt(raw[idx++]);
        if (keyVersion <= 0) {
            keyVersion = (int) Math.max(1L, Math.min(Integer.MAX_VALUE, m.versao()));
        }

        int saltLen = Byte.toUnsignedInt(raw[idx++]);
        if (saltLen <= 0 || idx + saltLen + 1 >= raw.length) {
            throw new IllegalArgumentException("Comprimento de salt inválido no manifesto.");
        }
        byte[] salt = new byte[saltLen];
        System.arraycopy(raw, idx, salt, 0, saltLen);
        idx += saltLen;

        int nonceLen = Byte.toUnsignedInt(raw[idx++]);
        if (nonceLen <= 0 || idx + nonceLen >= raw.length) {
            throw new IllegalArgumentException("Comprimento de nonce inválido no manifesto.");
        }
        byte[] nonce = new byte[nonceLen];
        System.arraycopy(raw, idx, nonce, 0, nonceLen);
        idx += nonceLen;

        byte[] ciphertext = new byte[raw.length - idx];
        System.arraycopy(raw, idx, ciphertext, 0, ciphertext.length);

        return new PacoteCifradoManifesto(id, keyVersion, salt, nonce, ciphertext);
    }

    private static boolean conteudoPlaintextValido(byte[] plain) {
        if (plain == null || plain.length == 0) {
            return false;
        }
        String texto = new String(plain, StandardCharsets.UTF_8).trim();
        if (texto.isEmpty()) {
            return false;
        }
        for (String linha : texto.split("\\R")) {
            String l = linha.trim();
            if (l.isEmpty()) {
                continue;
            }
            String lower = l.toLowerCase(Locale.ROOT);
            if (lower.startsWith("versao=") || lower.startsWith("version=")
                    || lower.startsWith("versao:") || lower.startsWith("version:")) {
                continue;
            }
            String[] campos = l.split(";", -1);
            if (campos.length < 4 || campos[0].isBlank()) {
                return false;
            }
            Long.parseLong(campos[1].trim());
            Long.parseLong(campos[2].trim());
            Long.parseLong(campos[3].trim());
        }
        return true;
    }

    public <T> ResultadoRecuperacaoTotal<T> recuperarTudo(
            byte[] masterKey,
            long esperaManifestoMs,
            ReconstrutorCatalogoManifesto reconstrutorCatalogo,
            List<InventarioRecebido> inventariosRecebidos,
            AplicadorInventario aplicadorInventario,
            DecifradorChunk<T> decifrador,
            Function<T, Long> extratorLsn,
            EscritorEstadoRecuperado<T> escritorEstado
    ) throws IOException {
        Objects.requireNonNull(masterKey, "masterKey");
        Objects.requireNonNull(reconstrutorCatalogo, "reconstrutorCatalogo");
        Objects.requireNonNull(decifrador, "decifrador");

        manifestosRecolhidos.clear();
        inventariosRecolhidos.clear();
        aRecolherInventarios = true;

        try {
            publicador.publicar("tpf-ctl", "MANIFESTO?");
            aguardarJanela(esperaManifestoMs);

            ManifestoAberto escolhido = escolherManifestoMaisAltoValido(
                    masterKey,
                    List.copyOf(manifestosRecolhidos)
            );
            if (escolhido == null) {
                return new ResultadoRecuperacaoTotal<>(
                        false,
                        null,
                        -1L,
                        0L,
                        0L,
                        0,
                        List.of(),
                        List.of()
                );
            }

            reconstrutorCatalogo.aplicarManifesto(escolhido.conteudoPlaintext());

            publicador.publicar("tpf-ctl", "INVENTARIO?");
            aguardarJanela(Math.min(esperaManifestoMs, timeoutMs));

            List<InventarioRecebido> todosInventarios = new ArrayList<>();
            if (inventariosRecebidos != null) {
                todosInventarios.addAll(inventariosRecebidos);
            }
            todosInventarios.addAll(List.copyOf(inventariosRecolhidos));

            for (InventarioRecebido inv : todosInventarios) {
                if (aplicadorInventario != null) {
                    aplicadorInventario.aplicar(inv.replicaId(), inv.mensagem());
                }
                sincronizarInventarioComCatalogo(inv.replicaId(), inv.mensagem());
            }

            List<Catalog.Entrada> todosChunks = catalog.listar().stream()
                    .sorted(
                            Comparator.comparingLong(Catalog.Entrada::lsnDe)
                                    .thenComparingLong(Catalog.Entrada::lsnAte)
                                    .thenComparing(Catalog.Entrada::chunkId)
                    )
                    .toList();

            List<T> registosRecuperados = new ArrayList<>();
            List<String> semReplica = new ArrayList<>();
            long menorLsn = Long.MAX_VALUE;
            long maiorLsn = 0L;

            for (Catalog.Entrada chunk : todosChunks) {
                List<T> extraidos = obterEExtrairChunkDasReplicas(
                        chunk,
                        chunk.lsnDe(),
                        chunk.lsnAte(),
                        decifrador,
                        null,
                        null,
                        null
                );
                if (extraidos == null) {
                    semReplica.add(chunk.chunkId());
                    continue;
                }
                for (T item : extraidos) {
                    long lsn = extrairLsn(item, extratorLsn);
                    if (lsn < menorLsn) {
                        menorLsn = lsn;
                    }
                    if (lsn > maiorLsn) {
                        maiorLsn = lsn;
                    }
                    registosRecuperados.add(item);
                }
            }

            registosRecuperados.sort(Comparator.comparingLong(item -> extrairLsn(item, extratorLsn)));

            long lsnDeFinal = registosRecuperados.isEmpty() ? 0L : menorLsn;
            long lsnAteFinal = registosRecuperados.isEmpty() ? 0L : maiorLsn;

            if (escritorEstado != null) {
                escritorEstado.persistirEstadoRecuperado(registosRecuperados, lsnAteFinal);
            }

            if (arquivo != null) {
                arquivo.registarEvento(
                        "RECUPERADO",
                        "RECUPERAR_TUDO",
                        escolhido.replicaId(),
                        lsnDeFinal + ";" + lsnAteFinal + ";" + registosRecuperados.size()
                );
            }

            return new ResultadoRecuperacaoTotal<>(
                    true,
                    escolhido.replicaId(),
                    escolhido.versao(),
                    lsnDeFinal,
                    lsnAteFinal,
                    registosRecuperados.size(),
                    registosRecuperados,
                    semReplica
            );
        } finally {
            aRecolherInventarios = false;
        }
    }

    private void sincronizarInventarioComCatalogo(String replicaId, String mensagemInventario)
            throws IOException {
        if (catalog == null || replicaId == null || replicaId.isBlank()
                || mensagemInventario == null || !mensagemInventario.startsWith("INVENTARIO;")) {
            return;
        }
        String[] partes = mensagemInventario.split(";", -1);
        if (partes.length != 3) {
            return;
        }

        Set<String> chunksInventario = new HashSet<>();
        if (!partes[2].isBlank()) {
            for (String chunkId : partes[2].split(",", -1)) {
                String id = chunkId.trim();
                if (id.isEmpty()) {
                    continue;
                }
                chunksInventario.add(id);
                try {
                    catalog.confirmar(id, replicaId);
                } catch (IllegalArgumentException ignored) {
                    // Chunk inexistente no catálogo reconstruído
                }
            }
        }

        for (Catalog.Entrada entrada : catalog.listar()) {
            String chunkId = entrada.chunkId();
            if (!chunksInventario.contains(chunkId) && entrada.replicas().contains(replicaId)) {
                catalog.removerReplica(chunkId, replicaId);
            }
        }
    }

    private void aguardarJanela(long duracaoMs) {
        if (duracaoMs <= 0L) {
            return;
        }
        long duracaoNanos = TimeUnit.MILLISECONDS.toNanos(duracaoMs);
        long deadlineNanos = System.nanoTime() + duracaoNanos;
        while (!Thread.currentThread().isInterrupted()) {
            long restanteNanos = deadlineNanos - System.nanoTime();
            if (restanteNanos <= 0L) {
                break;
            }
            long sleepMillis = Math.max(1L, Math.min(50L, TimeUnit.NANOSECONDS.toMillis(restanteNanos)));
            try {
                Thread.sleep(sleepMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    public static void escreverFicheiroAtomico(Path destino, byte[] conteudo) throws IOException {
        Objects.requireNonNull(destino, "destino");
        Objects.requireNonNull(conteudo, "conteudo");
        Path pai = destino.getParent();
        if (pai != null) {
            Files.createDirectories(pai);
        }
        Path tmp = Files.createTempFile(
                pai != null ? pai : Path.of("."),
                destino.getFileName().toString(),
                ".tmp"
        );
        try {
            Files.write(tmp, conteudo);
            try {
                Files.move(
                        tmp,
                        destino,
                        StandardCopyOption.REPLACE_EXISTING,
                        StandardCopyOption.ATOMIC_MOVE
                );
            } catch (IOException ex) {
                Files.move(tmp, destino, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    public void registarTempoRespostaHeartbeat(String replicaId, long tempoRespostaMs) {
        if (replicaId != null && !replicaId.isBlank() && tempoRespostaMs >= 0) {
            temposRespostaHeartbeatMs.put(replicaId, tempoRespostaMs);
        }
    }

    public long obterTempoRespostaHeartbeat(String replicaId) {
        if (replicaId == null || replicaId.isBlank()) {
            return Long.MAX_VALUE;
        }
        return temposRespostaHeartbeatMs.getOrDefault(replicaId, Long.MAX_VALUE);
    }

    public List<Catalog.Entrada> selecionarChunksPorIntervalo(long lsnDe, long lsnAte) {
        validarIntervalo(lsnDe, lsnAte);

        return catalog.listar().stream()
                .filter(entrada -> entrada.lsnAte() >= lsnDe && entrada.lsnDe() <= lsnAte)
                .sorted(
                        Comparator.comparingLong(Catalog.Entrada::lsnDe)
                                .thenComparingLong(Catalog.Entrada::lsnAte)
                                .thenComparing(Catalog.Entrada::chunkId)
                )
                .toList();
    }

    public List<LacunaLsn> detetarLacunas(
            List<Catalog.Entrada> chunksSelecionados,
            long lsnDe,
            long lsnAte
    ) {
        validarIntervalo(lsnDe, lsnAte);
        Objects.requireNonNull(chunksSelecionados, "chunksSelecionados");

        List<LacunaLsn> lacunas = new ArrayList<>();
        long proximoEsperado = lsnDe;
        boolean esgotado = false;

        for (Catalog.Entrada chunk : chunksSelecionados) {
            if (esgotado || proximoEsperado > lsnAte) {
                break;
            }
            if (chunk.lsnAte() < proximoEsperado) {
                continue;
            }
            if (chunk.lsnDe() > proximoEsperado && chunk.lsnDe() > 1L) {
                long fimLacuna = Math.min(lsnAte, chunk.lsnDe() - 1L);
                if (proximoEsperado <= fimLacuna) {
                    lacunas.add(new LacunaLsn(proximoEsperado, fimLacuna));
                }
            }
            if (chunk.lsnAte() == Long.MAX_VALUE) {
                esgotado = true;
            } else {
                long aposChunk = chunk.lsnAte() + 1L;
                if (aposChunk > proximoEsperado) {
                    proximoEsperado = aposChunk;
                }
            }
        }

        if (!esgotado && proximoEsperado <= lsnAte) {
            lacunas.add(new LacunaLsn(proximoEsperado, lsnAte));
        }

        return List.copyOf(lacunas);
    }

    public List<LacunaLsn> detetarLacunas(
            List<Catalog.Entrada> chunksSelecionados,
            Collection<Long> lsnsRecuperados,
            long lsnDe,
            long lsnAte
    ) {
        return detetarLacunas(chunksSelecionados, lsnsRecuperados, List.of(), lsnDe, lsnAte);
    }

    private List<LacunaLsn> detetarLacunas(
            List<Catalog.Entrada> chunksSelecionados,
            Collection<Long> lsnsRecuperados,
            List<ChunkSemReplica> intervalosSemReplica,
            long lsnDe,
            long lsnAte
    ) {
        validarIntervalo(lsnDe, lsnAte);
        Objects.requireNonNull(chunksSelecionados, "chunksSelecionados");
        Objects.requireNonNull(lsnsRecuperados, "lsnsRecuperados");

        TreeSet<Long> presentes = new TreeSet<>();
        for (Long lsn : lsnsRecuperados) {
            if (lsn != null && lsn >= lsnDe && lsn <= lsnAte) {
                presentes.add(lsn);
            }
        }

        List<LacunaLsn> lacunas = new ArrayList<>();
        long proximo = lsnDe;

        for (Long lsn : presentes) {
            if (lsn > proximo) {
                adicionarLacunasExcluindoIndisponiveis(
                        lacunas,
                        intervalosSemReplica,
                        proximo,
                        lsn - 1L
                );
            }
            if (lsn == Long.MAX_VALUE) {
                proximo = Long.MAX_VALUE;
                break;
            }
            proximo = lsn + 1L;
        }

        if (proximo <= lsnAte && (presentes.isEmpty() || presentes.last() < Long.MAX_VALUE)) {
            adicionarLacunasExcluindoIndisponiveis(
                    lacunas,
                    intervalosSemReplica,
                    proximo,
                    lsnAte
            );
        }

        return List.copyOf(lacunas);
    }

    private static void adicionarLacunasExcluindoIndisponiveis(
            List<LacunaLsn> destino,
            List<ChunkSemReplica> intervalosSemReplica,
            long de,
            long ate
    ) {
        if (de > ate) {
            return;
        }
        long atual = de;
        for (ChunkSemReplica semRep : intervalosSemReplica) {
            if (semRep.lsnAte() < atual || semRep.lsnDe() > ate) {
                continue;
            }
            if (semRep.lsnDe() > atual) {
                long fimTrecho = Math.min(ate, semRep.lsnDe() - 1L);
                if (atual <= fimTrecho) {
                    destino.add(new LacunaLsn(atual, fimTrecho));
                }
            }
            if (semRep.lsnAte() >= ate) {
                return;
            }
            atual = Math.max(atual, semRep.lsnAte() + 1L);
        }
        if (atual <= ate) {
            destino.add(new LacunaLsn(atual, ate));
        }
    }

    public List<CandidataReplica> escolherEOrdenarReplicasCandidatas(Catalog.Entrada entrada) {
        Objects.requireNonNull(entrada, "entrada");

        Set<String> replicasCatalogo = entrada.replicas();
        if (replicasCatalogo.isEmpty()) {
            return List.of();
        }

        List<CandidataReplica> candidatas = new ArrayList<>();
        for (String replicaId : replicasCatalogo) {
            if (replicaId == null || replicaId.isBlank()) {
                continue;
            }
            ReplicaRegistry.ReplicaSnapshot snap = registry.obterReplica(replicaId);
            if (snap == null || snap.estado() == HeartbeatMonitor.Estado.MORTA) {
                continue;
            }
            long tempoResposta = temposRespostaHeartbeatMs.getOrDefault(replicaId, Long.MAX_VALUE);
            candidatas.add(new CandidataReplica(snap, tempoResposta));
        }

        candidatas.sort(
                Comparator.comparingLong(CandidataReplica::tempoRespostaHeartbeatMs)
                        .thenComparing(CandidataReplica::id)
        );

        return List.copyOf(candidatas);
    }

    public boolean processarMensagemData(String origemReplicaId, String mensagemRaw) {
        if (mensagemRaw == null || !mensagemRaw.startsWith("DATA;")) {
            return false;
        }

        final Wire.Data data;
        try {
            data = Wire.Data.decode(mensagemRaw);
        } catch (IllegalArgumentException e) {
            return false;
        }

        if (origemReplicaId != null && !origemReplicaId.isBlank()
                && !origemReplicaId.equals(data.replica())) {
            return false;
        }

        PedidoPendente pendente = pedidosPendentes.get(data.pedido());
        if (pendente == null) {
            return false;
        }

        if (!pendente.chunkId.equals(data.chunkId())
                || !pendente.replicaId.equals(data.replica())) {
            return false;
        }

        if (pedidosPendentes.remove(data.pedido(), pendente)) {
            pendente.futuro.complete(data);
            return true;
        }

        return false;
    }

    public <T> List<T> obterEExtrairChunkDasReplicas(
            Catalog.Entrada entrada,
            long lsnDe,
            long lsnAte,
            DecifradorChunk<T> decifrador,
            BiConsumer<Catalog.Entrada, Wire.Data> onChunkValido
    ) {
        return obterEExtrairChunkDasReplicas(
                entrada,
                lsnDe,
                lsnAte,
                decifrador,
                onChunkValido == null
                        ? null
                        : (chunk, replicaId, dados) -> onChunkValido.accept(chunk, dados),
                null,
                null
        );
    }

    private <T> List<T> obterEExtrairChunkDasReplicas(
            Catalog.Entrada entrada,
            long lsnDe,
            long lsnAte,
            DecifradorChunk<T> decifrador,
            OuvinteChunkValido onChunkValidoDetalhado,
            List<ReplicaUsada> replicasUsadasOut,
            List<FalhaIntegridade> falhasIntegridadeOut
    ) {
        Objects.requireNonNull(entrada, "entrada");
        Objects.requireNonNull(decifrador, "decifrador");

        List<CandidataReplica> candidatas = escolherEOrdenarReplicasCandidatas(entrada);
        for (CandidataReplica candidata : candidatas) {
            String pedido = "rec-" + UUID.randomUUID();
            CompletableFuture<Wire.Data> futuro = new CompletableFuture<>();
            PedidoPendente pendente = new PedidoPendente(
                    pedido,
                    candidata.id(),
                    entrada.chunkId(),
                    futuro
            );

            pedidosPendentes.put(pedido, pendente);

            final Wire.Data resposta;
            try {
                String fetchMsg = new Wire.Fetch(pedido, entrada.chunkId()).encode();
                publicador.publicar("tpf-r-" + candidata.id(), fetchMsg);
                resposta = futuro.get(timeoutMs, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                pedidosPendentes.remove(pedido, pendente);
                return null;
            } catch (IOException | TimeoutException | ExecutionException e) {
                pedidosPendentes.remove(pedido, pendente);
                continue;
            }

            pedidosPendentes.remove(pedido, pendente);

            if (!hashValido(entrada.chunkId(), resposta.dados())) {
                String motivo = "hash_sha256_invalido";
                registarFalhaIntegridade(
                        entrada.chunkId(),
                        candidata.id(),
                        pedido,
                        motivo
                );
                if (falhasIntegridadeOut != null) {
                    falhasIntegridadeOut.add(
                            new FalhaIntegridade(entrada.chunkId(), candidata.id(), pedido, motivo)
                    );
                }
                continue;
            }

            try {
                List<T> extraidos = decifrador.decifrarEExtrair(entrada, resposta, lsnDe, lsnAte);
                if (replicasUsadasOut != null) {
                    replicasUsadasOut.add(
                            new ReplicaUsada(
                                    entrada.chunkId(),
                                    candidata.id(),
                                    entrada.lsnDe(),
                                    entrada.lsnAte()
                            )
                    );
                }
                if (onChunkValidoDetalhado != null) {
                    onChunkValidoDetalhado.aceitar(entrada, candidata.id(), resposta);
                }
                return extraidos;
            } catch (GeneralSecurityException e) {
                String motivo = "gcm_auth_falhou:" + e.getClass().getSimpleName();
                registarFalhaIntegridade(
                        entrada.chunkId(),
                        candidata.id(),
                        pedido,
                        motivo
                );
                if (falhasIntegridadeOut != null) {
                    falhasIntegridadeOut.add(
                            new FalhaIntegridade(entrada.chunkId(), candidata.id(), pedido, motivo)
                    );
                }
            } catch (IOException e) {
                String motivo = "decodificacao_falhou:" + e.getClass().getSimpleName();
                registarFalhaIntegridade(
                        entrada.chunkId(),
                        candidata.id(),
                        pedido,
                        motivo
                );
                if (falhasIntegridadeOut != null) {
                    falhasIntegridadeOut.add(
                            new FalhaIntegridade(entrada.chunkId(), candidata.id(), pedido, motivo)
                    );
                }
            }
        }

        return null;
    }

    public <T> ResultadoRecuperacao<T> recuperar(
            long lsnDe,
            long lsnAte,
            DecifradorChunk<T> decifrador,
            BiConsumer<Catalog.Entrada, Wire.Data> onChunkValido
    ) {
        return recuperar(lsnDe, lsnAte, decifrador, onChunkValido, null);
    }

    public <T> ResultadoRecuperacao<T> recuperar(
            long lsnDe,
            long lsnAte,
            DecifradorChunk<T> decifrador,
            BiConsumer<Catalog.Entrada, Wire.Data> onChunkValido,
            Function<T, Long> extratorLsn
    ) {
        return recuperar(
                lsnDe,
                lsnAte,
                decifrador,
                onChunkValido == null
                        ? null
                        : (chunk, replicaId, dados) -> onChunkValido.accept(chunk, dados),
                extratorLsn
        );
    }

    public <T> ResultadoRecuperacao<T> recuperar(
            long lsnDe,
            long lsnAte,
            DecifradorChunk<T> decifrador,
            OuvinteChunkValido onChunkValidoDetalhado,
            Function<T, Long> extratorLsn
    ) {
        validarIntervalo(lsnDe, lsnAte);
        Objects.requireNonNull(decifrador, "decifrador");

        List<Catalog.Entrada> chunks = selecionarChunksPorIntervalo(lsnDe, lsnAte);
        List<String> semReplica = new ArrayList<>();
        List<ChunkSemReplica> intervalosSemReplica = new ArrayList<>();
        List<ReplicaUsada> replicasUsadas = new ArrayList<>();
        List<FalhaIntegridade> falhasIntegridade = new ArrayList<>();
        List<Long> lsnsRecuperados = new ArrayList<>();
        List<T> resultado = new ArrayList<>();

        for (Catalog.Entrada chunk : chunks) {
            List<T> registosChunk = obterEExtrairChunkDasReplicas(
                    chunk,
                    lsnDe,
                    lsnAte,
                    decifrador,
                    onChunkValidoDetalhado,
                    replicasUsadas,
                    falhasIntegridade
            );
            if (registosChunk == null) {
                long inicioAfetado = Math.max(lsnDe, chunk.lsnDe());
                long fimAfetado = Math.min(lsnAte, chunk.lsnAte());
                if (inicioAfetado <= fimAfetado) {
                    semReplica.add(chunk.chunkId());
                    intervalosSemReplica.add(
                            new ChunkSemReplica(chunk.chunkId(), inicioAfetado, fimAfetado)
                    );
                    registarErroChunkIndisponivel(
                            chunk.chunkId(),
                            inicioAfetado,
                            fimAfetado
                    );
                }
                continue;
            }
            for (T item : registosChunk) {
                lsnsRecuperados.add(extrairLsn(item, extratorLsn));
            }
            resultado.addAll(registosChunk);
        }

        List<LacunaLsn> lacunas = detetarLacunas(
                chunks,
                lsnsRecuperados,
                intervalosSemReplica,
                lsnDe,
                lsnAte
        );

        resultado.sort(Comparator.comparingLong(item -> extrairLsn(item, extratorLsn)));

        return new ResultadoRecuperacao<>(
                lsnDe,
                lsnAte,
                resultado,
                lacunas,
                semReplica,
                intervalosSemReplica,
                replicasUsadas,
                falhasIntegridade
        );
    }

    private void registarErroChunkIndisponivel(
            String chunkId,
            long inicioAfetado,
            long fimAfetado
    ) {
        if (arquivo == null) {
            return;
        }
        try {
            arquivo.registarEvento(
                    "ERRO",
                    "RECUPERAR",
                    chunkId,
                    "lsnDe=" + inicioAfetado
                            + ";lsnAte=" + fimAfetado
                            + ";motivo=sem_replica_valida"
            );
        } catch (IOException e) {
            System.err.println("Erro ao registar evento ERRO na recuperação: " + e.getMessage());
        }
    }

    public static <T> long extrairLsn(T item, Function<T, Long> extratorLsn) {
        if (item == null) {
            throw new IllegalArgumentException("Registo nulo durante ordenação por LSN.");
        }
        if (extratorLsn != null) {
            Long lsn = extratorLsn.apply(item);
            if (lsn == null) {
                throw new IllegalArgumentException("LSN nulo extraído de: " + item);
            }
            return lsn;
        }
        if (item instanceof String linha) {
            int sep = linha.indexOf(';');
            if (sep > 0) {
                try {
                    return Long.parseLong(linha.substring(0, sep).trim());
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("LSN inválido na linha: " + linha, e);
                }
            }
            throw new IllegalArgumentException("Linha sem prefixo LSN válido: " + linha);
        }
        for (String nomeMetodo : List.of("lsn", "getLsn")) {
            try {
                Method m = item.getClass().getMethod(nomeMetodo);
                Object val = m.invoke(item);
                if (val instanceof Number n) {
                    return n.longValue();
                }
            } catch (ReflectiveOperationException ignored) {
            }
        }
        throw new IllegalArgumentException(
                "Não foi possível extrair LSN de " + item.getClass().getName()
        );
    }

    private void registarFalhaIntegridade(
            String chunkId,
            String replicaId,
            String pedido,
            String motivo
    ) {
        if (arquivo == null) {
            return;
        }
        try {
            arquivo.registarEvento(
                    "INTEGRIDADE",
                    "RECUPERAR",
                    chunkId,
                    "replica=" + replicaId + ";pedido=" + pedido + ";motivo=" + motivo
            );
        } catch (IOException e) {
            System.err.println("Erro ao registar evento INTEGRIDADE: " + e.getMessage());
        }
    }

    public static boolean hashValido(String chunkIdEsperado, byte[] dados) {
        if (chunkIdEsperado == null || dados == null) {
            return false;
        }
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            String hex = HexFormat.of().formatHex(md.digest(dados));
            return hex.equalsIgnoreCase(chunkIdEsperado);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 indisponível.", e);
        }
    }

    public static DecifradorChunk<String> decifradorPadraoComChaveMestre(byte[] masterKey) {
        Objects.requireNonNull(masterKey, "masterKey");
        return (entrada, data, lsnDe, lsnAte) -> {
            byte[] plaintext = abrirPayloadComMasterKey(
                    masterKey,
                    data.chunkId(),
                    data.versaoChave(),
                    data.salt(),
                    data.nonce(),
                    data.dados()
            );
            return extrairLinhasNoIntervalo(plaintext, lsnDe, lsnAte);
        };
    }

    private static byte[] abrirPayloadComMasterKey(
            byte[] masterKey,
            String id,
            int keyVersion,
            byte[] salt,
            byte[] nonce,
            byte[] ciphertext
    ) throws GeneralSecurityException {
        try {
            Class<?> cryptoClass = Class.forName("tpf.ChunkCrypto");
            Method openMethod = cryptoClass.getDeclaredMethod(
                    "open",
                    byte[].class,
                    String.class,
                    int.class,
                    byte[].class,
                    byte[].class,
                    byte[].class
            );
            openMethod.setAccessible(true);
            Object res = openMethod.invoke(
                    null,
                    ciphertext,
                    id,
                    keyVersion,
                    salt,
                    nonce,
                    masterKey
            );
            if (res instanceof byte[] bytes) {
                return bytes;
            }
            throw new GeneralSecurityException("ChunkCrypto.open devolveu resultado inválido.");
        } catch (GeneralSecurityException e) {
            throw e;
        } catch (ReflectiveOperationException e) {
            Throwable causa = e.getCause();
            if (causa instanceof GeneralSecurityException gse) {
                throw gse;
            }
            throw new GeneralSecurityException("Falha ao invocar ChunkCrypto.open.", e);
        }
    }

    private static List<String> extrairLinhasNoIntervalo(byte[] plaintext, long lsnDe, long lsnAte) {
        String texto = new String(plaintext, StandardCharsets.UTF_8);
        List<String> encontrados = new ArrayList<>();
        for (String linha : texto.split("\\R")) {
            if (linha.isBlank()) {
                continue;
            }
            int sep = linha.indexOf(';');
            if (sep > 0) {
                try {
                    long lsn = Long.parseLong(linha.substring(0, sep).trim());
                    if (lsn >= lsnDe && lsn <= lsnAte) {
                        encontrados.add(linha);
                    }
                    continue;
                } catch (NumberFormatException ignored) {
                }
            }
            encontrados.add(linha);
        }
        return encontrados;
    }

    public long agoraMillis() {
        return clock.millis();
    }

    private static void validarIntervalo(long lsnDe, long lsnAte) {
        if (lsnDe <= 0 || lsnAte < lsnDe) {
            throw new IllegalArgumentException(
                    "Intervalo LSN inválido: lsnDe=" + lsnDe + ", lsnAte=" + lsnAte
            );
        }
    }
}