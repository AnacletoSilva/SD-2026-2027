
package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class CatalogTest {

    @TempDir
    Path tempDir;

    @Test
    void adicionarChunkCriaEstadoSelado() throws IOException {
        Catalog catalog = new Catalog(tempDir.resolve("catalogo.txt"));

        catalog.adicionar("chunk-1", 1, 10, 65536);

        Catalog.Entrada entrada = catalog.obter("chunk-1");

        assertNotNull(entrada);
        assertEquals(Catalog.Estado.SELADO, entrada.estado());
        assertEquals(0, entrada.replicas().size());
        assertEquals(1, catalog.contar(Catalog.Estado.SELADO));
    }

    @Test
    void confirmarReplicasAtingeQuorum() throws IOException {
        Catalog catalog = new Catalog(tempDir.resolve("catalogo.txt"));

        catalog.adicionar("chunk-1", 1, 10, 65536);

        catalog.confirmar("chunk-1", "replica-1");

        assertEquals(Catalog.Estado.SELADO,
                catalog.obter("chunk-1").estado());

        catalog.confirmar("chunk-1", "replica-2");

        assertEquals(Catalog.Estado.DURAVEL,
                catalog.obter("chunk-1").estado());

        assertEquals(2, catalog.copias("chunk-1"));
    }

    @Test
    void naoContaConfirmacaoDuplicada() throws IOException {
        Catalog catalog = new Catalog(tempDir.resolve("catalogo.txt"));

        catalog.adicionar("chunk-1", 1, 10, 65536);

        catalog.confirmar("chunk-1", "replica-1");
        catalog.confirmar("chunk-1", "replica-1");

        assertEquals(1, catalog.copias("chunk-1"));
        assertEquals(Catalog.Estado.SELADO,
                catalog.obter("chunk-1").estado());
    }

    @Test
    void recuperaCatalogoDepoisDeReiniciar() throws IOException {
        Path ficheiro = tempDir.resolve("catalogo.txt");

        Catalog primeiro = new Catalog(ficheiro);
        primeiro.adicionar("chunk-1", 1, 10, 65536);
        primeiro.confirmar("chunk-1", "replica-1");
        primeiro.confirmar("chunk-1", "replica-2");

        Catalog segundo = new Catalog(ficheiro);

        assertNotNull(segundo.obter("chunk-1"));
        assertEquals(Catalog.Estado.DURAVEL,
                segundo.obter("chunk-1").estado());
        assertEquals(2, segundo.copias("chunk-1"));
    }


    @Test
    void identificaChunksSubreplicados() throws IOException {
        Catalog catalog = new Catalog(tempDir.resolve("catalogo.txt"));

        // Chunk com uma única réplica: subreplicado
        catalog.adicionar("chunk-1", 1, 10, 65536);
        catalog.confirmar("chunk-1", "replica-1");

        // Chunk com duas réplicas: continua subreplicado
        catalog.adicionar("chunk-2", 11, 20, 65536);
        catalog.confirmar("chunk-2", "replica-1");
        catalog.confirmar("chunk-2", "replica-2");

        // Chunk com três réplicas: replicação completa
        catalog.adicionar("chunk-3", 21, 30, 65536);
        catalog.confirmar("chunk-3", "replica-1");
        catalog.confirmar("chunk-3", "replica-2");
        catalog.confirmar("chunk-3", "replica-3");

        assertEquals(2, catalog.contarSubreplicados());
    }


    @Test
    void rejeitaChunkDuplicado() throws IOException {
        Catalog catalog = new Catalog(tempDir.resolve("catalogo.txt"));

        catalog.adicionar("chunk-1", 1, 10, 65536);

        assertThrows(IllegalArgumentException.class,
                () -> catalog.adicionar("chunk-1", 11, 20, 65536));
    }
}
