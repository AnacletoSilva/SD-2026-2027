
package tpf;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class ReplicationCoordinatorTest {

    @TempDir
    Path tempDir;

    private ReplicaRegistry registry;
    private Catalog catalog;
    private PubSubHub hub;
    private ArquivoLider arquivo;
    private ReplicationCoordinator coordinator;

    private Path sealedDirectory;
    private static final String CHUNK_ID = "a".repeat(64);
    private static final long TAMANHO = 128;

    @BeforeEach
    void setUp() throws Exception {

        registry = new ReplicaRegistry();

        Path catalogPath = tempDir.resolve("catalogo.txt");
        catalog = new Catalog(catalogPath);

        sealedDirectory = tempDir.resolve("selados");
        Files.createDirectories(sealedDirectory);

        arquivo = new ArquivoLider(tempDir.resolve("lider"));

        hub = new PubSubHub(
                0,
                tempDir.resolve("hub"),
                arquivo
        );

        hub.carregarReplicas();
        hub.start();

        // Criar três réplicas ativas com capacidade disponível.
        registry.onHeartbeat("replica-1", 0, 1_000_000);
        registry.onHeartbeat("replica-2", 0, 1_000_000);
        registry.onHeartbeat("replica-3", 0, 1_000_000);

        criarChunk();


        coordinator = new ReplicationCoordinator(
                registry,
                catalog,
                hub,
                sealedDirectory,
                200
        );

    }


    @AfterEach
    void tearDown() throws Exception {

        if (coordinator != null) {
            coordinator.close();
        }

        if (hub != null) {
            hub.stop();
        }

        if (arquivo != null) {
            arquivo.close();
        }
    }


    private void aguardar(BooleanSupplier condicao)
            throws InterruptedException {

        long limite = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(3);

        while (!condicao.getAsBoolean()) {
            if (System.nanoTime() >= limite) {
                fail("A condição não foi satisfeita dentro do prazo.");
            }

            Thread.sleep(10);
        }
    }



    private void criarChunk() throws IOException {

        byte[] ciphertext = new byte[(int) TAMANHO];

        Files.write(
                sealedDirectory.resolve(CHUNK_ID + ".bin"),
                ciphertext
        );

        String header = "1;YWJjZGVmZ2hpamtsbW5vcA==;"
                + "MTIzNDU2Nzg5MDEy";

        Files.writeString(
                sealedDirectory.resolve(CHUNK_ID + ".hdr"),
                header
        );

        catalog.adicionar(
                CHUNK_ID,
                1,
                1,
                TAMANHO
        );
    }

    @Test
    void iniciarReplicacaoSelecionaEReservaReplicas()
            throws IOException {

        List<String> enviadas =
                coordinator.iniciarReplicacao(CHUNK_ID);

        assertEquals(3, enviadas.size());

        for (String id : enviadas) {

            ReplicaRegistry.ReplicaSnapshot replica =
                    registry.obterReplica(id);

            assertNotNull(replica);
            assertEquals(TAMANHO, replica.reservados());
            assertEquals(0, replica.usados());
        }

        assertEquals(
                Catalog.Estado.SELADO,
                catalog.obter(CHUNK_ID).estado()
        );
    }

    @Test
    void ackValidoConfirmaCopiaNoCatalogo() throws IOException {

        List<String> enviadas =
                coordinator.iniciarReplicacao(CHUNK_ID);

        String replicaId = enviadas.get(0);

        boolean resultado = coordinator.processarMensagem(
                replicaId,
                "ACK;" + replicaId + ";" + CHUNK_ID + ";" + CHUNK_ID
        );

        assertTrue(resultado);

        assertEquals(1, catalog.copias(CHUNK_ID));

        ReplicaRegistry.ReplicaSnapshot replica =
                registry.obterReplica(replicaId);

        assertEquals(0, replica.reservados());
        assertEquals(0, replica.usados());
        assertEquals(TAMANHO, replica.confirmadosPendentes());
    }

    @Test
    void hashIncorretoRejeitaAck() throws IOException {

        List<String> enviadas =
                coordinator.iniciarReplicacao(CHUNK_ID);

        String replicaId = enviadas.get(0);

        boolean resultado = coordinator.processarMensagem(
                replicaId,
                "ACK;" + replicaId + ";" + CHUNK_ID + ";hash-incorreto"
        );

        assertFalse(resultado);
        assertEquals(0, catalog.copias(CHUNK_ID));

        assertEquals(
                TAMANHO,
                registry.obterReplica(replicaId).reservados()
        );
    }

    @Test
    void replicaQueNaoRecebeuEnvioNaoPodeConfirmar()
            throws IOException {

        coordinator.iniciarReplicacao(CHUNK_ID);

        boolean resultado = coordinator.processarMensagem(
                "replica-desconhecida",
                "ACK;replica-desconhecida;" + CHUNK_ID + ";" + CHUNK_ID
        );

        assertFalse(resultado);
        assertEquals(0, catalog.copias(CHUNK_ID));
    }

    @Test
    void ackDuplicadoERejeitado() throws IOException {

        List<String> enviadas =
                coordinator.iniciarReplicacao(CHUNK_ID);

        String replicaId = enviadas.get(0);

        String ack = "ACK;" + replicaId + ";" + CHUNK_ID + ";" + CHUNK_ID;

        assertTrue(
                coordinator.processarMensagem(replicaId, ack)
        );

        assertFalse(
                coordinator.processarMensagem(replicaId, ack)
        );

        assertEquals(1, catalog.copias(CHUNK_ID));
    }

    @Test
    void ackSemEnvioPendenteERejeitado() throws IOException {

        boolean resultado = coordinator.processarMensagem(
                "replica-1",
                "ACK;replica-1;" + CHUNK_ID + ";" + CHUNK_ID
        );

        assertFalse(resultado);
        assertEquals(0, catalog.copias(CHUNK_ID));
    }

    @Test
    void falhaDePersistenciaReverteReserva()
            throws Exception {

        List<String> enviadas =
                coordinator.iniciarReplicacao(CHUNK_ID);

        String replicaId = enviadas.get(0);

        Path catalogPath = tempDir.resolve("catalogo.txt");

        // Substituir o ficheiro do catálogo por um diretório.
        // A escrita atómica deverá falhar.
        Files.delete(catalogPath);
        Files.createDirectory(catalogPath);

        String ack = "ACK;" + replicaId + ";" + CHUNK_ID + ";" + CHUNK_ID;

        assertThrows(
                IOException.class,
                () -> coordinator.processarMensagem(replicaId, ack)
        );

        ReplicaRegistry.ReplicaSnapshot replica =
                registry.obterReplica(replicaId);

        // A reserva deve ter sido reposta.
        assertEquals(TAMANHO, replica.reservados());

        // O espaço não deve ficar contabilizado como utilizado.
        assertEquals(0, replica.usados());

        // O ACK continua pendente para poder ser reprocessado.
        assertEquals(
                3,
                coordinator.numeroDeEnviosPendentes(CHUNK_ID)
        );

        assertEquals(0, catalog.copias(CHUNK_ID));
    }



    @Test
    void timeoutLibertaReservasESelecionaNovaReplica()
            throws Exception {

        registry.onHeartbeat("replica-4", 0, 1_000_000);

        List<String> primeiraRonda =
                coordinator.iniciarReplicacao(CHUNK_ID);

        assertEquals(3, primeiraRonda.size());

        // Descobrir qual réplica não foi selecionada na primeira ronda.
        String substituta = List.of(
                        "replica-1",
                        "replica-2",
                        "replica-3",
                        "replica-4"
                ).stream()
                .filter(id -> !primeiraRonda.contains(id))
                .findFirst()
                .orElseThrow();

        // Esperar que a réplica excluída da primeira ronda
        // seja selecionada na ronda seguinte.
        aguardar(() ->
                registry.obterReplica(substituta).reservados()
                        == TAMANHO
        );

        // As reservas da primeira ronda devem ter sido libertadas.
        for (String id : primeiraRonda) {
            assertEquals(
                    0,
                    registry.obterReplica(id).reservados(),
                    "A reserva da réplica " + id + " não foi libertada."
            );
        }

        assertEquals(
                TAMANHO,
                registry.obterReplica(substituta).reservados()
        );

        assertEquals(1, coordinator.numeroDeEnviosPendentes(CHUNK_ID));
    }


    @Test
    void duasConfirmacoesTornamChunkDuravel()
            throws IOException {

        List<String> enviadas =
                coordinator.iniciarReplicacao(CHUNK_ID);

        assertEquals(3, enviadas.size());

        for (int i = 0; i < 2; i++) {
            String replicaId = enviadas.get(i);

            assertTrue(
                    coordinator.processarMensagem(
                            replicaId,
                            "ACK;" + replicaId + ";" + CHUNK_ID + ";" + CHUNK_ID
                    )
            );
        }

        assertEquals(
                Catalog.Estado.DURAVEL,
                catalog.obter(CHUNK_ID).estado()
        );

        assertEquals(2, catalog.copias(CHUNK_ID));

        // A terceira réplica continua pendente.
        assertEquals(1, coordinator.numeroDeEnviosPendentes(CHUNK_ID));
    }

    @Test
    void timeoutEsgotaRondasSemDeixarReservas()
            throws Exception {

        List<String> enviadas =
                coordinator.iniciarReplicacao(CHUNK_ID);

        assertEquals(3, enviadas.size());

        // Aguardar até o coordenador terminar as rondas.
        aguardar(() ->
                coordinator.numeroDeEnviosPendentes(CHUNK_ID) == 0
        );

        assertEquals(0, catalog.copias(CHUNK_ID));

        for (String id : enviadas) {
            ReplicaRegistry.ReplicaSnapshot replica =
                    registry.obterReplica(id);

            assertEquals(0, replica.reservados());
            assertEquals(0, replica.usados());
        }
    }


    @Test
    void naoSelecionaNovamenteReplicaJaTentada()
            throws Exception {

        registry.onHeartbeat("replica-4", 0, 1_000_000);

        List<String> primeiraRonda =
                coordinator.iniciarReplicacao(CHUNK_ID);

        assertEquals(3, primeiraRonda.size());

        String substituta = List.of(
                        "replica-1",
                        "replica-2",
                        "replica-3",
                        "replica-4"
                ).stream()
                .filter(id -> !primeiraRonda.contains(id))
                .findFirst()
                .orElseThrow();

        aguardar(() ->
                registry.obterReplica(substituta).reservados()
                        == TAMANHO
        );

        // Nenhuma réplica da primeira ronda deve voltar a ter
        // uma reserva na segunda ronda.
        for (String id : primeiraRonda) {
            assertEquals(
                    0,
                    registry.obterReplica(id).reservados(),
                    "A réplica " + id + " foi selecionada novamente."
            );
        }

        assertEquals(
                TAMANHO,
                registry.obterReplica(substituta).reservados()
        );
    }


}
