
package tpf.replica;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;

public final class ReplicaEventLogger {

    private final Path eventFile;

    public ReplicaEventLogger(Path dataDirectory, String replicaId)
            throws IOException {

        if (dataDirectory == null || replicaId == null
                || replicaId.isBlank()) {
            throw new IllegalArgumentException(
                    "Diretório ou ID da réplica inválido."
            );
        }

        Files.createDirectories(dataDirectory);
        this.eventFile = dataDirectory.resolve(
                "eventos-" + replicaId + ".txt"
        );

        if (!Files.exists(eventFile)) {
            Files.createFile(eventFile);
        }
    }

    public synchronized void registar(String evento)
            throws IOException {

        if (evento == null || evento.isBlank()) {
            throw new IllegalArgumentException(
                    "O evento não pode ser vazio."
            );
        }

        String linha = Instant.now()
                + " | " + evento
                + System.lineSeparator();

        Files.writeString(
                eventFile,
                linha,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND
        );
    }

    public Path getEventFile() {
        return eventFile;
    }
}
