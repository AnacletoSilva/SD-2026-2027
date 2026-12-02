
package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

public final class AtomicFileWriter {

    private AtomicFileWriter() {
    }

    public static void writeAtomically(
            Path destination,
            byte[] content
    ) throws IOException {

        Path absoluteDestination = destination
                .toAbsolutePath()
                .normalize();

        Path parent = absoluteDestination.getParent();

        if (parent == null) {
            throw new IOException(
                    "O destino não tem diretório pai."
            );
        }

        Files.createDirectories(parent);

        Path temp = Files.createTempFile(
                parent,
                absoluteDestination.getFileName().toString(),
                ".tmp"
        );

        try {
            try (FileChannel channel = FileChannel.open(
                    temp,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING
            )) {

                ByteBuffer buffer = ByteBuffer.wrap(content);

                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }

                // Forçar os dados e metadados do ficheiro temporário.
                channel.force(true);
            }

            // Não existe fallback para movimento não atómico.
            Files.move(
                    temp,
                    absoluteDestination,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING
            );

        } finally {
            // Após um move bem-sucedido, temp já não existe.
            // Se falhar, elimina o temporário que ficou para trás.
            Files.deleteIfExists(temp);
        }
    }
}
