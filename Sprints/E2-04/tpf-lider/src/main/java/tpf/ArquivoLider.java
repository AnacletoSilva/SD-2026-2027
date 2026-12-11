package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public final class ArquivoLider implements AutoCloseable {
    private static final DateTimeFormatter UTC = DateTimeFormatter.ISO_INSTANT;

    public record DesafioGuardado(
            String chunkId,
            int inicio,
            int comprimento,
            byte[] nonce,
            byte[] esperado
    ) {
        public DesafioGuardado {
            Objects.requireNonNull(chunkId, "chunkId");
            Objects.requireNonNull(nonce, "nonce");
            Objects.requireNonNull(esperado, "esperado");
            if (inicio < 0) {
                throw new IllegalArgumentException("inicio não pode ser negativo.");
            }
            if (comprimento <= 0 || comprimento > Wire.DESAFIO_BYTES) {
                throw new IllegalArgumentException(
                        "comprimento deve estar entre 1 e " + Wire.DESAFIO_BYTES + "."
                );
            }
            if (esperado.length != 32) {
                throw new IllegalArgumentException("esperado deve ter 32 bytes (SHA-256).");
            }
            nonce = nonce.clone();
            esperado = esperado.clone();
        }

        public byte[] nonce() {
            return nonce.clone();
        }

        public byte[] esperado() {
            return esperado.clone();
        }

        public String linha() {
            return chunkId + ";"
                    + inicio + ";"
                    + comprimento + ";"
                    + Base64.getEncoder().encodeToString(nonce) + ";"
                    + Base64.getEncoder().encodeToString(esperado);
        }

        public static DesafioGuardado parse(String linha) {
            if (linha == null || linha.isBlank()) {
                throw new IllegalArgumentException("Linha vazia em desafios.txt.");
            }
            String[] p = linha.split(";", -1);
            if (p.length != 5 || p[0].isBlank()) {
                throw new IllegalArgumentException("Linha inválida em desafios.txt: " + linha);
            }
            int inicio = Integer.parseInt(p[1]);
            int comprimento = Integer.parseInt(p[2]);
            byte[] nonce = Base64.getDecoder().decode(p[3]);
            byte[] esperado = Base64.getDecoder().decode(p[4]);
            return new DesafioGuardado(p[0], inicio, comprimento, nonce, esperado);
        }
    }

    private final Path base;
    private final Path log;
    private final Path events;
    private final Path sealed;
    private final Path challenges;
    private final byte[] masterKey;
    private final ScheduledExecutorService scheduler;
    private final Catalog catalog;
    private final ReplicationConfig replicationConfig;
    private final Object challengesLock = new Object();
    private volatile Consumer<String> chunkSealedHandler;

    private long nextLsn;
    private final List<Registo> open = new ArrayList<>();
    private Instant firstRecord;
    private ScheduledFuture<?> timer;

    public ArquivoLider(Path base) throws IOException {
        this(base, new ReplicationConfig(Wire.R_INICIAL));
    }

    public ArquivoLider(Path base, ReplicationConfig replicationConfig) throws IOException {
        if (replicationConfig == null) {
            throw new IllegalArgumentException("replicationConfig não pode ser nula.");
        }

        this.base = base.toAbsolutePath().normalize();
        this.log = this.base.resolve("registos.log");
        this.events = this.base.resolve("eventos-lider.txt");
        this.sealed = this.base.resolve("selados");
        this.challenges = this.base.resolve("desafios.txt");
        this.replicationConfig = replicationConfig;

        Files.createDirectories(this.base);
        Files.createDirectories(this.sealed);

        if (!Files.exists(this.challenges)) {
            AtomicFileWriter.writeAtomically(this.challenges, new byte[0]);
        }

        this.masterKey = Wire.loadOrCreateMasterKey(
                this.base.resolve("master.key")
        );

        // O catálogo partilha a mesma instância de ReplicationConfig,
        // para que /config r afete de imediato as contagens e a durabilidade.
        this.catalog = new Catalog(this.base.resolve("catalogo.txt"), replicationConfig);

        this.scheduler = Executors.newScheduledThreadPool(1, r -> {
            Thread t = new Thread(r, "chunk-selagem");
            t.setDaemon(true);
            return t;
        });

        this.nextLsn = readLastLsn() + 1;
    }

    public Catalog getCatalog() {
        return catalog;
    }

    public ReplicationConfig getReplicationConfig() {
        return replicationConfig;
    }

    public Path getChallengesPath() {
        return challenges;
    }

    public void setChunkSealedHandler(Consumer<String> handler) {
        this.chunkSealedHandler = handler;
    }

    public synchronized void atualizarProximoLsnAposRecuperacao(long ultimoLsnRecuperado) {
        long candidato = ultimoLsnRecuperado >= 0L ? ultimoLsnRecuperado + 1L : 1L;
        if (candidato > this.nextLsn) {
            this.nextLsn = candidato;
        }
    }

    public synchronized long registar(String autor, String canal, String texto) throws IOException {
        long lsn = nextLsn++;
        String instante = UTC.format(Instant.now().atOffset(ZoneOffset.UTC));
        String line = lsn + ";" + instante + ";" + base64(autor) + ";" + base64(canal) + ";"
                + Base64.getEncoder().encodeToString(texto.getBytes(StandardCharsets.UTF_8));

        try (FileChannel channel = FileChannel.open(log,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            ByteBuffer bytes = StandardCharsets.UTF_8.encode(line + System.lineSeparator());
            while (bytes.hasRemaining()) channel.write(bytes);
            channel.force(true);
        }

        Registo registo = new Registo(lsn, instante, autor, canal, texto);
        event("REGISTO", "lsn=" + lsn + ";autor=" + autor + ";canal=" + canal);
        open.add(registo);
        if (firstRecord == null) {
            firstRecord = Instant.now();
            scheduleTimer();
        }

        if (openSerializedEstimate() >= Wire.CHUNK_MAX_BYTES) sealOpenChunk();
        return lsn;
    }

    public void registarEvento(String type, String operation, String id, String detail) throws IOException {
        event(type, operation + ";" + id + ";" + detail);
    }

    public synchronized int rajada(int n, int intervaloMs, String autor) throws IOException {
        int count = 0;
        for (int i = 1; i <= n; i++) {
            registar(autor, "arquivo", "rajada-" + i);
            count++;
            if (intervaloMs > 0) {
                try { Thread.sleep(intervaloMs); } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        return count;
    }

    public DesafioGuardado consumirDesafioDisponivel(Set<String> chunksElegiveis) throws IOException {
        if (chunksElegiveis == null || chunksElegiveis.isEmpty()) {
            return null;
        }

        synchronized (challengesLock) {
            if (!Files.exists(challenges)) {
                return null;
            }

            List<String> linhas = Files.readAllLines(challenges, StandardCharsets.UTF_8);
            List<Integer> indicesCandidatos = new ArrayList<>();
            List<DesafioGuardado> parseados = new ArrayList<>(linhas.size());

            for (int i = 0; i < linhas.size(); i++) {
                String linha = linhas.get(i);
                if (linha == null || linha.isBlank()) {
                    parseados.add(null);
                    continue;
                }
                DesafioGuardado desafio = DesafioGuardado.parse(linha);
                parseados.add(desafio);
                if (chunksElegiveis.contains(desafio.chunkId())) {
                    indicesCandidatos.add(i);
                }
            }

            if (indicesCandidatos.isEmpty()) {
                return null;
            }

            int escolhidoIdx = indicesCandidatos.get(
                    ThreadLocalRandom.current().nextInt(indicesCandidatos.size())
            );
            DesafioGuardado escolhido = parseados.get(escolhidoIdx);

            StringBuilder restantes = new StringBuilder();
            for (int i = 0; i < linhas.size(); i++) {
                if (i == escolhidoIdx) {
                    continue;
                }
                String linha = linhas.get(i);
                if (linha != null && !linha.isBlank()) {
                    restantes.append(linha).append(System.lineSeparator());
                }
            }

            AtomicFileWriter.writeAtomically(
                    challenges,
                    restantes.toString().getBytes(StandardCharsets.UTF_8)
            );

            return escolhido;
        }
    }

    private void gerarEPersistirDesafiosPosse(
            String chunkId,
            byte[] nonce,
            byte[] ciphertext
    ) throws IOException {
        if (ciphertext == null || ciphertext.length == 0) {
            return;
        }

        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        int maxLen = Math.min(Wire.DESAFIO_BYTES, ciphertext.length);
        List<String> novasLinhas = new ArrayList<>(Wire.DESAFIOS_POR_CHUNK);

        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            int comprimento = rnd.nextInt(1, maxLen + 1);
            int inicio = ciphertext.length == comprimento
                    ? 0
                    : rnd.nextInt(0, ciphertext.length - comprimento + 1);

            byte[] intervalo = new byte[comprimento];
            System.arraycopy(ciphertext, inicio, intervalo, 0, comprimento);

            byte[] esperado = new Wire.PosseQuestion(
                    "precalculo-" + i,
                    chunkId,
                    inicio,
                    comprimento,
                    nonce
            ).computeDigest(intervalo);

            novasLinhas.add(
                    new DesafioGuardado(chunkId, inicio, comprimento, nonce, esperado).linha()
            );
        }

        synchronized (challengesLock) {
            List<String> existentes = Files.exists(challenges)
                    ? new ArrayList<>(Files.readAllLines(challenges, StandardCharsets.UTF_8))
                    : new ArrayList<>();
            existentes.removeIf(String::isBlank);
            existentes.addAll(novasLinhas);

            StringBuilder sb = new StringBuilder();
            for (String linha : existentes) {
                sb.append(linha).append(System.lineSeparator());
            }

            AtomicFileWriter.writeAtomically(
                    challenges,
                    sb.toString().getBytes(StandardCharsets.UTF_8)
            );
        }
    }

    private long readLastLsn() throws IOException {
        if (!Files.exists(log)) return 0;
        long last = 0;
        for (String line : Files.readAllLines(log, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            int first = line.indexOf(';');
            if (first <= 0) throw new IOException("Linha inválida em registos.log.");
            try { last = Long.parseLong(line.substring(0, first)); }
            catch (NumberFormatException e) { throw new IOException("LSN inválido em registos.log.", e); }
        }
        return last;
    }

    private int openSerializedEstimate() {
        int bytes = 0;
        for (Registo r : open) {
            bytes += 8 + 4 + r.instante().getBytes(StandardCharsets.UTF_8).length;
            bytes += 4 + r.autor().getBytes(StandardCharsets.UTF_8).length;
            bytes += 4 + r.canal().getBytes(StandardCharsets.UTF_8).length;
            bytes += 4 + r.texto().getBytes(StandardCharsets.UTF_8).length;
        }
        return bytes;
    }

    private void scheduleTimer() {
        if (timer != null) timer.cancel(false);
        timer = scheduler.schedule(this::sealOpenChunkFromTimer, Wire.SELAGEM_MS, TimeUnit.MILLISECONDS);
    }

    private void sealOpenChunkFromTimer() {
        synchronized (this) {
            if (!open.isEmpty()) sealOpenChunk();
        }
    }

    private synchronized void sealOpenChunk() {
        if (open.isEmpty()) return;

        if (timer != null) {
            timer.cancel(false);
            timer = null;
        }

        List<Registo> records = new ArrayList<>(open);

        try {
            // 1. Serializar e cifrar os registos
            byte[] plaintext = Chunk.serialize(records, Wire.PAD_BYTES);
            Sealed sealedChunk = ChunkCrypto.seal(plaintext, masterKey);

            String chunkId = sealedChunk.chunkId();

            // 2. Preparar os ficheiros do chunk
            Path bin = sealed.resolve(chunkId + ".bin");
            Path hdr = sealed.resolve(chunkId + ".hdr");

            byte[] header = (
                    sealedChunk.keyVersion() + ";"
                            + Base64.getEncoder().encodeToString(sealedChunk.salt()) + ";"
                            + Base64.getEncoder().encodeToString(sealedChunk.nonce())
            ).getBytes(StandardCharsets.US_ASCII);

            // 3. Persistir os ficheiros atomicamente
            AtomicFileWriter.writeAtomically(
                    bin,
                    sealedChunk.ciphertext()
            );

            AtomicFileWriter.writeAtomically(
                    hdr,
                    header
            );

            // 4. Registar o chunk no catálogo
            long lsnDe = records.get(0).lsn();
            long lsnAte = records.get(records.size() - 1).lsn();

            catalog.adicionar(
                    chunkId,
                    lsnDe,
                    lsnAte,
                    sealedChunk.ciphertext().length
            );

            // 5. Pré-calcular e persistir os desafios POSSE em desafios.txt
            gerarEPersistirDesafiosPosse(
                    chunkId,
                    sealedChunk.nonce(),
                    sealedChunk.ciphertext()
            );

            // 6. Só depois de persistir os ficheiros, catálogo e desafios
            //    remover os registos da memória
            open.clear();
            firstRecord = null;

            // 7. Registar o evento de selagem
            event("SELADO",
                    "chunkId=" + chunkId
                            + ";lsn=" + lsnDe + "-" + lsnAte
                            + ";tamanho=" + sealedChunk.ciphertext().length
                            + ";estado=SELADO");

            // Notificar o coordenador depois de os ficheiros e catálogo
            // estarem persistidos e os registos removidos da memória.
            Consumer<String> handler = chunkSealedHandler;

            if (handler != null) {
                try {
                    handler.accept(chunkId);
                } catch (RuntimeException e) {
                    event("ERRO_REPLICACAO",
                            "chunkId=" + chunkId
                                    + ";erro=" + e.getClass().getSimpleName());
                }
            }

        } catch (IOException | GeneralSecurityException e) {
            throw new IllegalStateException(
                    "Falha ao selar ou catalogar chunk.",
                    e
            );
        }
    }

    private void event(String type, String detail) throws IOException {
        String line = UTC.format(Instant.now().atOffset(ZoneOffset.UTC)) + ";" + type + ";" + detail
                + System.lineSeparator();
        try (FileChannel channel = FileChannel.open(events,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            ByteBuffer bytes = StandardCharsets.UTF_8.encode(line);
            while (bytes.hasRemaining()) channel.write(bytes);
            channel.force(true);
        }
    }

    private static String base64(String value) {
        return Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    public synchronized void sealAllForShutdown() {
        if (!open.isEmpty()) sealOpenChunk();
    }

    @Override public void close() {
        sealAllForShutdown();
        scheduler.shutdownNow();
    }
}