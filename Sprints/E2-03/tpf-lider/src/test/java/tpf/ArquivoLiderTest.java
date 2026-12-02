
package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class ArquivoLiderTest {

    @TempDir
    Path tempDir;

    @Test
    void selagemRegistaChunkNoCatalogo() throws IOException {
        ArquivoLider arquivo = new ArquivoLider(tempDir);

        try {
            arquivo.registar("autor1", "arquivo", "mensagem de teste");

            arquivo.sealAllForShutdown();

            Catalog catalog = arquivo.getCatalog();

            assertEquals(1, catalog.listar().size());

            Catalog.Entrada entrada = catalog.listar().get(0);

            assertEquals(Catalog.Estado.SELADO, entrada.estado());
            assertEquals(1L, entrada.lsnDe());
            assertEquals(1L, entrada.lsnAte());
            assertTrue(entrada.tamanho() > 0);
            assertTrue(entrada.replicas().isEmpty());

            assertTrue(Files.exists(
                    tempDir.resolve("selados")
                            .resolve(entrada.chunkId() + ".bin")
            ));

            assertTrue(Files.exists(
                    tempDir.resolve("selados")
                            .resolve(entrada.chunkId() + ".hdr")
            ));
        } finally {
            arquivo.close();
        }
    }

    @Test
    void catalogoContinuaDisponivelAposReiniciarLider()
            throws IOException {

        String chunkId;

        ArquivoLider primeiro = new ArquivoLider(tempDir);

        try {
            primeiro.registar("autor1", "arquivo", "mensagem persistente");
            primeiro.sealAllForShutdown();

            chunkId = primeiro.getCatalog().listar().get(0).chunkId();
        } finally {
            primeiro.close();
        }

        ArquivoLider segundo = new ArquivoLider(tempDir);

        try {
            Catalog.Entrada entrada = segundo.getCatalog().obter(chunkId);

            assertNotNull(entrada);
            assertEquals(Catalog.Estado.SELADO, entrada.estado());
            assertEquals(0, segundo.getCatalog().copias(chunkId));
            assertEquals(1, segundo.getCatalog().listar().size());
        } finally {
            segundo.close();
        }
    }
}
