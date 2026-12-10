package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class Catalog {

    public enum Estado {
        SELADO,
        DURAVEL
    }

    public record Entrada(
            String chunkId,
            long lsnDe,
            long lsnAte,
            long tamanho,
            Set<String> replicas,
            Estado estado
    ) {
        public Entrada {
            replicas = Set.copyOf(replicas);
        }
    }

    private final Path ficheiro;
    private final ReplicationConfig config;
    private final Map<String, Entrada> chunks = new LinkedHashMap<>();

    public Catalog(Path ficheiro) throws IOException {
        this(ficheiro, new ReplicationConfig(Wire.R_INICIAL));
    }

    public Catalog(Path ficheiro, ReplicationConfig config) throws IOException {
        if (config == null) {
            throw new IllegalArgumentException("config não pode ser nula.");
        }
        this.ficheiro = ficheiro.toAbsolutePath().normalize();
        this.config = config;

        Path parent = this.ficheiro.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }

        carregar();
    }

    private void carregar() throws IOException {
        if (!Files.exists(ficheiro)) {
            return;
        }

        List<String> linhas = Files.readAllLines(
                ficheiro,
                StandardCharsets.UTF_8
        );

        for (String linha : linhas) {
            if (linha.isBlank()) {
                continue;
            }

            String[] campos = linha.split(";", -1);

            if (campos.length != 6) {
                throw new IOException(
                        "Linha inválida no catálogo: " + linha
                );
            }

            String chunkId = campos[0];
            long lsnDe = Long.parseLong(campos[1]);
            long lsnAte = Long.parseLong(campos[2]);
            long tamanho = Long.parseLong(campos[3]);

            Set<String> replicas = new LinkedHashSet<>();

            if (!campos[4].isBlank()) {
                for (String id : campos[4].split(",")) {
                    replicas.add(id);
                }
            }

            Estado estado = Estado.valueOf(campos[5]);

            Entrada entrada = new Entrada(
                    chunkId,
                    lsnDe,
                    lsnAte,
                    tamanho,
                    replicas,
                    estado
            );

            chunks.put(chunkId, entrada);
        }
    }

    public synchronized void adicionar(
            String chunkId,
            long lsnDe,
            long lsnAte,
            long tamanho
    ) throws IOException {

        validarChunk(chunkId);

        if (lsnDe <= 0 || lsnAte < lsnDe || tamanho <= 0) {
            throw new IllegalArgumentException(
                    "Intervalo LSN ou tamanho inválido."
            );
        }

        if (chunks.containsKey(chunkId)) {
            throw new IllegalArgumentException(
                    "O chunk já existe no catálogo: " + chunkId
            );
        }

        Entrada entrada = new Entrada(
                chunkId,
                lsnDe,
                lsnAte,
                tamanho,
                Set.of(),
                Estado.SELADO
        );

        chunks.put(chunkId, entrada);

        try {
            gravarAtomico();
        } catch (IOException e) {
            chunks.remove(chunkId);
            throw e;
        }
    }

    public synchronized void confirmar(
            String chunkId,
            String replicaId
    ) throws IOException {

        Entrada atual = chunks.get(chunkId);

        if (atual == null) {
            throw new IllegalArgumentException(
                    "Chunk não encontrado: " + chunkId
            );
        }

        if (replicaId == null || replicaId.isBlank()
                || replicaId.contains(";") || replicaId.contains(",")) {
            throw new IllegalArgumentException(
                    "ID de réplica inválido."
            );
        }

        if (atual.replicas().contains(replicaId)) {
            return;
        }

        Set<String> novasReplicas =
                new LinkedHashSet<>(atual.replicas());

        novasReplicas.add(replicaId);

        int necessarios = config.acksNecessarios(Wire.W_MIN);

        Estado novoEstado =
                novasReplicas.size() >= necessarios
                        ? Estado.DURAVEL
                        : Estado.SELADO;

        Entrada atualizada = new Entrada(
                atual.chunkId(),
                atual.lsnDe(),
                atual.lsnAte(),
                atual.tamanho(),
                novasReplicas,
                novoEstado
        );

        chunks.put(chunkId, atualizada);

        try {
            gravarAtomico();
        } catch (IOException e) {
            chunks.put(chunkId, atual);
            throw e;
        }
    }

    public synchronized boolean removerReplica(
            String chunkId,
            String replicaId
    ) throws IOException {

        validarChunk(chunkId);

        if (replicaId == null || replicaId.isBlank()
                || replicaId.contains(";") || replicaId.contains(",")) {
            throw new IllegalArgumentException(
                    "ID de réplica inválido."
            );
        }

        Entrada atual = chunks.get(chunkId);

        if (atual == null || !atual.replicas().contains(replicaId)) {
            return false;
        }

        Set<String> novasReplicas = new LinkedHashSet<>(atual.replicas());
        novasReplicas.remove(replicaId);

        int necessarios = config.acksNecessarios(Wire.W_MIN);

        Estado novoEstado =
                novasReplicas.size() >= necessarios
                        ? Estado.DURAVEL
                        : Estado.SELADO;

        Entrada atualizada = new Entrada(
                atual.chunkId(),
                atual.lsnDe(),
                atual.lsnAte(),
                atual.tamanho(),
                novasReplicas,
                novoEstado
        );

        chunks.put(chunkId, atualizada);

        try {
            gravarAtomico();
            return true;
        } catch (IOException e) {
            chunks.put(chunkId, atual);
            throw e;
        }
    }

    public synchronized int copias(String chunkId) {
        Entrada entrada = chunks.get(chunkId);
        return entrada == null ? 0 : entrada.replicas().size();
    }

    public synchronized Entrada obter(String chunkId) {
        return chunks.get(chunkId);
    }

    public synchronized List<Entrada> listar() {
        return new ArrayList<>(chunks.values());
    }

    public synchronized long contar(Estado estado) {
        return chunks.values().stream()
                .filter(entrada -> entrada.estado() == estado)
                .count();
    }

    public synchronized long contarSubreplicados() {
        int rAtual = config.r();
        return chunks.values().stream()
                .filter(entrada -> entrada.replicas().size() < rAtual)
                .count();
    }

    public synchronized void gravarAtomico() throws IOException {
        List<Entrada> ordenadas = chunks.values().stream()
                .sorted(Comparator.comparing(Entrada::chunkId))
                .toList();

        StringBuilder conteudo = new StringBuilder();

        for (Entrada entrada : ordenadas) {
            List<String> replicasOrdenadas =
                    entrada.replicas().stream()
                            .sorted()
                            .toList();

            conteudo.append(entrada.chunkId()).append(";")
                    .append(entrada.lsnDe()).append(";")
                    .append(entrada.lsnAte()).append(";")
                    .append(entrada.tamanho()).append(";")
                    .append(String.join(",", replicasOrdenadas)).append(";")
                    .append(entrada.estado()).append("\n");
        }

        AtomicFileWriter.writeAtomically(
                ficheiro,
                conteudo.toString().getBytes(StandardCharsets.UTF_8)
        );
    }

    private void validarChunk(String chunkId) {
        if (chunkId == null || chunkId.isBlank()
                || chunkId.contains(";") || chunkId.contains(",")) {
            throw new IllegalArgumentException(
                    "ID de chunk inválido."
            );
        }
    }
}