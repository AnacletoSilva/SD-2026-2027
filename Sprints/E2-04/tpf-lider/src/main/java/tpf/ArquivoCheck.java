package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

public final class ArquivoCheck {

    private final Path pastaLider;
    private final List<Path> pastasReplicas;
    private final Path ficheiroFalhas;
    private final Long lsnReferencia;
    private final Integer rForcado;

    private final Set<Long> lsnsNoLog = new TreeSet<>();
    private final Map<String, Catalog.Entrada> catalogo = new LinkedHashMap<>();
    private final Map<String, Set<String>> ficheirosNasReplicas = new HashMap<>();

    private int rAtual;
    private final Map<String, Long> quotaPorReplica = new TreeMap<>();
    private final Map<String, Long> usadosPorReplica = new TreeMap<>();

    private final Map<String, List<String>> eventosPorReplica = new TreeMap<>();
    private final List<String> eventosInicioReparacao = new ArrayList<>();
    private final Map<String, List<String>> eventosAckPorReplica = new TreeMap<>();

    private final Map<String, String> falhasPorReplica = new TreeMap<>();
    private final List<String> errosLeitura = new ArrayList<>();

    private static final Pattern PADRAO_REPLICA = Pattern.compile("replica=([^;]+)");
    private static final Pattern PADRAO_CHUNK_ACK = Pattern.compile("chunkId=([^;]+)");
    private static final Pattern PADRAO_USADOS = Pattern.compile("usados=(\\d+)");
    private static final Pattern PADRAO_QUOTA = Pattern.compile("quota=(\\d+)");

    public ArquivoCheck(Path pastaLider, List<Path> pastasReplicas, Path ficheiroFalhas, Long lsnReferencia, Integer rForcado) {
        this.pastaLider = pastaLider;
        this.pastasReplicas = pastasReplicas;
        this.ficheiroFalhas = ficheiroFalhas;
        this.lsnReferencia = lsnReferencia;
        this.rForcado = rForcado;
        this.rAtual = (rForcado != null) ? rForcado : 3;
    }

    public static void main(String[] args) {
        Path lider = null;
        List<Path> replicas = new ArrayList<>();
        Path falhas = null;
        Long ref = null;
        Integer r = null;

        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (arg.equals("--ref") && i + 1 < args.length) {
                ref = Long.parseLong(args[++i]);
            } else if (arg.equals("--r") && i + 1 < args.length) {
                r = Integer.parseInt(args[++i]);
            } else if (lider == null) {
                lider = Path.of(arg);
            } else {
                Path p = Path.of(arg);
                if (p.getFileName().toString().endsWith(".txt")) {
                    falhas = p;
                } else {
                    replicas.add(p);
                }
            }
        }

        if (lider == null || replicas.isEmpty()) {
            System.err.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt] [--ref <LSN>] [--r <n>]");
            System.exit(1);
        }

        try {
            ArquivoCheck check = new ArquivoCheck(lider, replicas, falhas, ref, r);
            System.out.println(check.gerarRelatorio());
        } catch (Exception e) {
            System.err.println("Erro fatal: " + e.getMessage());
            e.printStackTrace();
        }
    }

    public String gerarRelatorio() {
        carregarDados();

        StringBuilder sb = new StringBuilder();
        sb.append("=== RELATÓRIO DE DIAGNÓSTICO ARQUIVOCHECK ===\n\n");

        if (!errosLeitura.isEmpty()) {
            sb.append("AVISOS DE LEITURA:\n");
            for (String err : errosLeitura) sb.append(" - ").append(err).append("\n");
            sb.append("\n");
        }

        sb.append("Configuração detetada: R=").append(rAtual).append("\n\n");
        if (rForcado == null) {
            sb.append("NOTA: O valor de R foi assumido como 3. Use --r <n> para garantir precisão.\n\n");
        }

        sb.append(analisarDurabilidade()).append("\n\n");
        sb.append(analisarReplicacaoFinal()).append("\n\n");
        sb.append(analisarOcupacao()).append("\n\n");
        sb.append(analisarReparacoes()).append("\n\n");
        sb.append(analisarZeroKnowledge()).append("\n\n");
        sb.append(analisarIntegridade()).append("\n");

        return sb.toString();
    }

    private void carregarDados() {
        // 1. Ler Eventos
        Path eventosPath = pastaLider.resolve("eventos-lider.txt");
        if (Files.exists(eventosPath)) {
            try {
                for (String linha : Files.readAllLines(eventosPath, StandardCharsets.UTF_8)) {
                    if (linha.isBlank()) continue;
                    String[] p = linha.split(";", -1);

                    if (p.length >= 4) {
                        String tipo = p[1];
                        String operacao = p[2];
                        String id = p[3];
                        String detalhe = p.length > 4
                                ? String.join(";", Arrays.copyOfRange(p, 4, p.length))
                                : "";

                        if (tipo.equals("REPLICA")) {
                            if (operacao.equals("HEARTBEAT")) {
                                Matcher mUsados = PADRAO_USADOS.matcher(detalhe);
                                Matcher mQuota = PADRAO_QUOTA.matcher(detalhe);
                                long u = mUsados.find() ? Long.parseLong(mUsados.group(1)) : 0;
                                long q = mQuota.find() ? Long.parseLong(mQuota.group(1)) : 0;
                                if (q > 0) {
                                    quotaPorReplica.put(id, q);
                                    usadosPorReplica.put(id, u);
                                }
                            } else if (operacao.equals("ESTADO")) {
                                eventosPorReplica.computeIfAbsent(id, k -> new ArrayList<>()).add(linha);
                            }
                        } else if (tipo.equals("ACK")) {
                            eventosAckPorReplica.computeIfAbsent(id, k -> new ArrayList<>()).add(linha);
                        } else if (tipo.equals("INICIO_REPARACAO")) {
                            eventosInicioReparacao.add(linha);
                        }
                    }
                }
            } catch (IOException e) {
                errosLeitura.add("Falha ao ler eventos-lider.txt: " + e.getMessage());
            }
        }

        // 2. Ler Catálogo
        Path catalogoPath = pastaLider.resolve("catalogo.txt");
        if (Files.exists(catalogoPath)) {
            try {
                for (String linha : Files.readAllLines(catalogoPath, StandardCharsets.UTF_8)) {
                    if (linha.isBlank()) continue;
                    String[] p = linha.split(";", -1);
                    if (p.length >= 6) {
                        catalogo.put(p[0], new Catalog.Entrada(
                                p[0], Long.parseLong(p[1]), Long.parseLong(p[2]), Long.parseLong(p[3]),
                                p[4].isBlank() ? Set.of() : Set.of(p[4].split(",")),
                                Catalog.Estado.valueOf(p[5])
                        ));
                    }
                }
            } catch (IOException | NumberFormatException e) {
                errosLeitura.add("Falha ao ler catalogo.txt: " + e.getMessage());
            }
        }

        // 3. Ler Registos.log
        Path logPath = pastaLider.resolve("registos.log");
        if (Files.exists(logPath)) {
            try {
                for (String linha : Files.readAllLines(logPath, StandardCharsets.UTF_8)) {
                    if (linha.isBlank()) continue;
                    int idx = linha.indexOf(';');
                    if (idx > 0) lsnsNoLog.add(Long.parseLong(linha.substring(0, idx)));
                }
            } catch (IOException | NumberFormatException e) {
                errosLeitura.add("Falha ao ler registos.log: " + e.getMessage());
            }
        }

        // 4. Inventariar Ficheiros (chunks)
        for (Path pasta : pastasReplicas) {
            String replicaId = pasta.getFileName().toString();
            Path subPasta = pasta.resolve("chunks");
            if (Files.isDirectory(subPasta)) {
                try (Stream<Path> stream = Files.list(subPasta)) {
                    stream.filter(p -> p.toString().endsWith(".bin"))
                            .forEach(p -> {
                                String fname = p.getFileName().toString();
                                String chunkId = fname.substring(0, fname.length() - 4);
                                ficheirosNasReplicas.computeIfAbsent(chunkId, k -> new TreeSet<>()).add(replicaId);
                            });
                } catch (IOException e) {
                    errosLeitura.add("Falha ao listar chunks de " + replicaId + ": " + e.getMessage());
                }
            }
        }

        // 5. Ler Falhas
        if (ficheiroFalhas != null && Files.exists(ficheiroFalhas)) {
            try {
                for (String linha : Files.readAllLines(ficheiroFalhas, StandardCharsets.UTF_8)) {
                    if (linha.isBlank()) continue;
                    String[] p = linha.split(";", -1);
                    if (p.length >= 2) falhasPorReplica.put(p[0].trim(), p[1].trim());
                }
            } catch (IOException e) {
                errosLeitura.add("Falha ao ler ficheiro de falhas: " + e.getMessage());
            }
        }
    }

    private String analisarDurabilidade() {
        StringBuilder sb = new StringBuilder("**1. Durabilidade**\n");
        long lsnMax = lsnsNoLog.isEmpty() ? catalogo.values().stream().mapToLong(Catalog.Entrada::lsnAte).max().orElse(0) : lsnsNoLog.stream().max(Long::compare).orElse(0L);
        long ref = lsnReferencia != null ? lsnReferencia : lsnMax;

        if (lsnReferencia == null) sb.append("AVISO: Referência inferida (").append(ref).append("). Use --ref para maior rigor.\n");

        Set<Long> lsnsDuraveis = new HashSet<>();
        Set<Long> lsnsSelados = new HashSet<>();

        for (Catalog.Entrada e : catalogo.values()) {
            for (long l = e.lsnDe(); l <= e.lsnAte(); l++) {
                if (e.estado() == Catalog.Estado.DURAVEL) lsnsDuraveis.add(l);
                else lsnsSelados.add(l);
            }
        }

        List<Long> nuncaSelados = new ArrayList<>();
        List<Long> seladosSemDuravel = new ArrayList<>();
        List<Long> duravelSemLog = new ArrayList<>();
        List<Long> emFalta = new ArrayList<>();

        for (long l = 1; l <= ref; l++) {
            boolean isDuravel = lsnsDuraveis.contains(l);
            boolean inLog = lsnsNoLog.contains(l);

            if (isDuravel && !inLog) duravelSemLog.add(l);
            else if (isDuravel && inLog) continue;
            else if (lsnsSelados.contains(l)) seladosSemDuravel.add(l);
            else if (inLog) nuncaSelados.add(l);
            else emFalta.add(l);
        }

        sb.append("Nunca selados: ").append(compressRanges(nuncaSelados)).append("\n");
        sb.append("Selados sem DURAVEL: ").append(compressRanges(seladosSemDuravel)).append("\n");
        sb.append("DURAVEL mas fora do log: ").append(compressRanges(duravelSemLog)).append("\n");
        sb.append("Em falta total: ").append(compressRanges(emFalta)).append("\n");
        return sb.toString();
    }

    private String analisarReplicacaoFinal() {
        StringBuilder sb = new StringBuilder("**2. Replicação final**\n");
        long menosR = 0, exatamenteR = 0, maisR = 0;

        for (Catalog.Entrada e : catalogo.values()) {
            Set<String> catReplicas = new TreeSet<>(e.replicas());
            Set<String> realReplicas = ficheirosNasReplicas.getOrDefault(e.chunkId(), new TreeSet<>());

            int numCopias = realReplicas.size();
            if (numCopias < rAtual) menosR++;
            else if (numCopias == rAtual) exatamenteR++;
            else maisR++;

            if (numCopias != catReplicas.size() || !realReplicas.equals(catReplicas)) {
                sb.append("- Chunk ").append(e.chunkId(), 0, 8).append("...\n");
                sb.append("  Catálogo: ").append(catReplicas).append("\n");
                sb.append("  Disco:    ").append(realReplicas).append("\n");
            }
        }

        sb.append("\nResumo:\n- Menos de R: ").append(menosR)
                .append("\n- Exatamente R: ").append(exatamenteR)
                .append("\n- Mais de R: ").append(maisR).append("\n");
        return sb.toString();
    }

    private String analisarOcupacao() {
        StringBuilder sb = new StringBuilder("**3. Ocupação**\n");
        if (quotaPorReplica.isEmpty()) return sb.append("Sem dados de heartbeat.\n").toString();

        List<Double> percentagens = new ArrayList<>();
        for (Path pasta : pastasReplicas) {
            String replicaId = pasta.getFileName().toString();
            long quota = quotaPorReplica.getOrDefault(replicaId, 0L);
            long usados = usadosPorReplica.getOrDefault(replicaId, 0L);
            double pct = quota > 0 ? (usados * 100.0 / quota) : 0.0;
            percentagens.add(pct);
            sb.append("- ").append(replicaId).append(": ")
                    .append(String.format(Locale.ROOT, "%.2f%%", pct))
                    .append(" (").append(usados).append("/").append(quota).append(")\n");
        }

        double media = percentagens.stream().mapToDouble(d -> d).average().orElse(0.0);
        double var = percentagens.stream().mapToDouble(d -> Math.pow(d - media, 2)).average().orElse(0.0);
        sb.append(String.format(Locale.ROOT, "Desvio-padrão: %.2f%%\n", Math.sqrt(var)));
        return sb.toString();
    }

    private String analisarReparacoes() {
        StringBuilder sb = new StringBuilder("**4. Reparações**\n");
        if (falhasPorReplica.isEmpty()) return sb.append("Sem ficheiro de falhas.\n").toString();

        for (Map.Entry<String, String> falha : falhasPorReplica.entrySet()) {
            String replicaId = falha.getKey();
            String instanteFalha = falha.getValue();

            String primeiraReparacao = "N/A";
            for (String linhaRep : eventosInicioReparacao) {
                Matcher m = PADRAO_REPLICA.matcher(linhaRep);
                if (m.find() && m.group(1).equals(replicaId)) {
                    String timestamp = linhaRep.substring(0, linhaRep.indexOf(';'));
                    if (timestamp.compareTo(instanteFalha) > 0) {
                        primeiraReparacao = timestamp;
                        break;
                    }
                }
            }

            String ultimoAck = "N/A";
            List<String> acks = eventosAckPorReplica.getOrDefault(replicaId, List.of());
            for (String linhaAck : acks) {
                String timestamp = linhaAck.substring(0, linhaAck.indexOf(';'));
                if (timestamp.compareTo(instanteFalha) > 0) {
                    ultimoAck = timestamp;
                }
            }

            Set<String> chunksReparadosSet = new TreeSet<>();
            for (String linhaRep : eventosInicioReparacao) {
                Matcher mRep = PADRAO_REPLICA.matcher(linhaRep);
                if (mRep.find() && mRep.group(1).equals(replicaId)) {
                    String tsRep = linhaRep.substring(0, linhaRep.indexOf(';'));
                    if (tsRep.compareTo(instanteFalha) > 0) {
                        String[] campos = linhaRep.split(";", -1);
                        if (campos.length >= 4) {
                            String chunkIdAlvo = campos[3];
                            for (String linhaAck : acks) {
                                String tsAck = linhaAck.substring(0, linhaAck.indexOf(';'));
                                if (tsAck.compareTo(instanteFalha) > 0) {
                                    Matcher mAck = PADRAO_CHUNK_ACK.matcher(linhaAck);
                                    if (mAck.find() && mAck.group(1).equals(chunkIdAlvo)) {
                                        chunksReparadosSet.add(chunkIdAlvo);
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            int chunksReparados = chunksReparadosSet.size();

            sb.append("- ").append(replicaId).append(":\n");
            sb.append("  Falha em: ").append(instanteFalha).append("\n");
            sb.append("  1ª reparação: ").append(primeiraReparacao).append("\n");
            sb.append("  Último ACK: ").append(ultimoAck).append("\n");
            sb.append("  Chunks efetivamente reparados (com ACK): ").append(chunksReparados).append("\n");
        }
        return sb.toString();
    }

    private String analisarZeroKnowledge() {
        StringBuilder sb = new StringBuilder("**5. Zero-knowledge**\n");
        Set<String> textosLog = new HashSet<>();
        Path logPath = pastaLider.resolve("registos.log");

        if (Files.exists(logPath)) {
            try {
                for (String linha : Files.readAllLines(logPath, StandardCharsets.UTF_8)) {
                    String[] p = linha.split(";", -1);
                    if (p.length >= 5) {
                        try {
                            String texto = new String(Base64.getDecoder().decode(p[4]), StandardCharsets.UTF_8);
                            if (texto.length() > 8) textosLog.add(texto);
                        } catch (Exception ignored) {}
                    }
                }
            } catch (IOException e) {
                errosLeitura.add("Falha ao ler registos.log para zero-knowledge: " + e.getMessage());
                return sb.append("Incompleto devido a erro de leitura.\n").toString();
            }
        }

        if (textosLog.isEmpty()) return sb.append("Sem textos >8 chars no log.\n").toString();

        int violacoes = 0;
        for (Path pasta : pastasReplicas) {
            String replicaId = pasta.getFileName().toString();
            try (Stream<Path> stream = Files.walk(pasta)) {
                List<Path> ficheiros = stream.filter(Files::isRegularFile).toList();
                for (Path f : ficheiros) {
                    try {
                        byte[] bytes = Files.readAllBytes(f);
                        String conteudo = new String(bytes, StandardCharsets.ISO_8859_1);
                        for (String texto : textosLog) {
                            if (conteudo.contains(texto)) {
                                sb.append("- VIOLAÇÃO: Texto '").append(texto)
                                        .append("' encontrado em ").append(replicaId).append("/").append(pasta.relativize(f)).append("\n");
                                violacoes++;
                            }
                        }
                    } catch (IOException e) {
                        errosLeitura.add("Falha ao ler ficheiro da réplica para zero-knowledge: " + e.getMessage());
                    }
                }
            } catch (IOException e) {
                errosLeitura.add("Falha ao varrer pasta da réplica: " + e.getMessage());
            }
        }

        if (violacoes == 0) sb.append("OK: Nenhum texto >8 chars do log encontrado em claro nos ficheiros das réplicas.\n");
        return sb.toString();
    }

    private String analisarIntegridade() {
        StringBuilder sb = new StringBuilder("**6. Integridade**\n");
        Path eventosPath = pastaLider.resolve("eventos-lider.txt");
        if (!Files.exists(eventosPath)) return sb.append("Sem eventos-lider.txt.\n").toString();

        Map<String, Integer> integridade = new TreeMap<>();
        Map<String, Integer> posseFalhou = new TreeMap<>();

        try {
            for (String linha : Files.readAllLines(eventosPath, StandardCharsets.UTF_8)) {
                String[] p = linha.split(";", -1);
                if (p.length >= 4) {
                    String tipo = p[1];
                    String detalhe = p.length > 4
                            ? String.join(";", Arrays.copyOfRange(p, 4, p.length))
                            : "";

                    Matcher m = PADRAO_REPLICA.matcher(detalhe);
                    String replica = m.find() ? m.group(1) : "desconhecida";

                    if (tipo.equals("INTEGRIDADE")) integridade.merge(replica, 1, Integer::sum);
                    else if (tipo.equals("POSSE_FALHOU")) posseFalhou.merge(replica, 1, Integer::sum);
                }
            }
        } catch (IOException e) {
            errosLeitura.add("Falha ao ler eventos-lider.txt para integridade: " + e.getMessage());
            return sb.append("Incompleto devido a erro de leitura.\n").toString();
        }

        sb.append("Eventos INTEGRIDADE:\n");
        if (integridade.isEmpty()) sb.append("  (nenhum)\n");
        else integridade.forEach((rep, qtd) -> sb.append("  - ").append(rep).append(": ").append(qtd).append("\n"));

        sb.append("Eventos POSSE_FALHOU:\n");
        if (posseFalhou.isEmpty()) sb.append("  (nenhum)\n");
        else posseFalhou.forEach((rep, qtd) -> sb.append("  - ").append(rep).append(": ").append(qtd).append("\n"));

        return sb.toString();
    }

    private static String compressRanges(List<Long> lsns) {
        if (lsns.isEmpty()) return "(nenhum)";
        Collections.sort(lsns);
        StringBuilder sb = new StringBuilder();
        long inicio = lsns.get(0), anterior = inicio;
        for (int i = 1; i < lsns.size(); i++) {
            long atual = lsns.get(i);
            if (atual > anterior + 1) {
                sb.append(formatRange(inicio, anterior)).append(", ");
                inicio = atual;
            }
            anterior = atual;
        }
        sb.append(formatRange(inicio, anterior));
        return sb.toString();
    }

    private static String formatRange(long de, long ate) {
        return de == ate ? String.valueOf(de) : de + ".." + ate;
    }
}