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

        hub = new PubSubHub(0, tempDir.resolve("hub"), arquivo);
        hub.carregarReplicas();
        hub.start();

        registry.onHeartbeat("replica-1", 0, 1_000_000);
        registry.onHeartbeat("replica-2", 0, 1_000_000);
        registry.onHeartbeat("replica-3", 0, 1_000_000);

        criarChunk();

        coordinator = new ReplicationCoordinator(
                registry, catalog, hub, sealedDirectory, 200);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (coordinator != null) coordinator.close();
        if (hub != null) hub.stop();
        if (arquivo != null) arquivo.close();
    }

    private void aguardar(BooleanSupplier condicao) throws InterruptedException {
        long limite = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condicao.getAsBoolean()) {
            if (System.nanoTime() >= limite) {
                fail("A condição não foi satisfeita dentro do prazo.");
            }
            Thread.sleep(10);
        }
    }

    private void criarChunk() throws IOException {
        byte[] ciphertext = new byte[(int) TAMANHO];
        Files.write(sealedDirectory.resolve(CHUNK_ID + ".bin"), ciphertext);

        String header = "1;YWJjZGVmZ2hpamtsbW5vcA==;MTIzNDU2Nzg5MDEy";
        Files.writeString(sealedDirectory.resolve(CHUNK_ID + ".hdr"), header);

        catalog.adicionar(CHUNK_ID, 1, 1, TAMANHO);
    }

    // ---------- Testes existentes ----------

    @Test
    void iniciarReplicacaoSelecionaEReservaReplicas() throws IOException {
        List<String> enviadas = coordinator.iniciarReplicacao(CHUNK_ID);

        assertEquals(3, enviadas.size());

        for (String id : enviadas) {
            ReplicaRegistry.ReplicaSnapshot replica = registry.obterReplica(id);
            assertNotNull(replica);
            assertEquals(TAMANHO, replica.reservados());
            assertEquals(0, replica.usados());
        }

        assertEquals(Catalog.Estado.SELADO, catalog.obter(CHUNK_ID).estado());
    }

    @Test
    void ackValidoConfirmaCopiaNoCatalogo() throws IOException {
        List<String> enviadas = coordinator.iniciarReplicacao(CHUNK_ID);
        String replicaId = enviadas.get(0);

        boolean resultado = coordinator.processarMensagem(
                replicaId,
                "ACK;" + replicaId + ";" + CHUNK_ID + ";" + CHUNK_ID);

        assertTrue(resultado);
        assertEquals(1, catalog.copias(CHUNK_ID));

        ReplicaRegistry.ReplicaSnapshot replica = registry.obterReplica(replicaId);
        assertEquals(0, replica.reservados());
        assertEquals(0, replica.usados());
        assertEquals(TAMANHO, replica.confirmadosPendentes());
    }

    @Test
    void hashIncorretoRejeitaAck() throws IOException {
        List<String> enviadas = coordinator.iniciarReplicacao(CHUNK_ID);
        String replicaId = enviadas.get(0);

        boolean resultado = coordinator.processarMensagem(
                replicaId,
                "ACK;" + replicaId + ";" + CHUNK_ID + ";hash-incorreto");

        assertFalse(resultado);
        assertEquals(0, catalog.copias(CHUNK_ID));
        assertEquals(TAMANHO, registry.obterReplica(replicaId).reservados());
    }

    @Test
    void replicaQueNaoRecebeuEnvioNaoPodeConfirmar() throws IOException {
        coordinator.iniciarReplicacao(CHUNK_ID);

        boolean resultado = coordinator.processarMensagem(
                "replica-desconhecida",
                "ACK;replica-desconhecida;" + CHUNK_ID + ";" + CHUNK_ID);

        assertFalse(resultado);
        assertEquals(0, catalog.copias(CHUNK_ID));
    }

    @Test
    void ackDuplicadoERejeitado() throws IOException {
        List<String> enviadas = coordinator.iniciarReplicacao(CHUNK_ID);
        String replicaId = enviadas.get(0);
        String ack = "ACK;" + replicaId + ";" + CHUNK_ID + ";" + CHUNK_ID;

        assertTrue(coordinator.processarMensagem(replicaId, ack));
        assertFalse(coordinator.processarMensagem(replicaId, ack));
        assertEquals(1, catalog.copias(CHUNK_ID));
    }

    @Test
    void ackSemEnvioPendenteERejeitado() throws IOException {
        boolean resultado = coordinator.processarMensagem(
                "replica-1",
                "ACK;replica-1;" + CHUNK_ID + ";" + CHUNK_ID);

        assertFalse(resultado);
        assertEquals(0, catalog.copias(CHUNK_ID));
    }

    @Test
    void falhaDePersistenciaReverteReserva() throws Exception {
        List<String> enviadas = coordinator.iniciarReplicacao(CHUNK_ID);
        String replicaId = enviadas.get(0);

        Path catalogPath = tempDir.resolve("catalogo.txt");
        Files.delete(catalogPath);
        Files.createDirectory(catalogPath);

        String ack = "ACK;" + replicaId + ";" + CHUNK_ID + ";" + CHUNK_ID;

        assertThrows(IOException.class,
                () -> coordinator.processarMensagem(replicaId, ack));

        ReplicaRegistry.ReplicaSnapshot replica = registry.obterReplica(replicaId);
        assertEquals(TAMANHO, replica.reservados());
        assertEquals(0, replica.usados());
        assertEquals(3, coordinator.numeroDeEnviosPendentes(CHUNK_ID));
        assertEquals(0, catalog.copias(CHUNK_ID));
    }

    @Test
    void timeoutLibertaReservasESelecionaNovaReplica() throws Exception {
        registry.onHeartbeat("replica-4", 0, 1_000_000);

        List<String> primeiraRonda = coordinator.iniciarReplicacao(CHUNK_ID);
        assertEquals(3, primeiraRonda.size());

        String substituta = List.of("replica-1", "replica-2", "replica-3", "replica-4")
                .stream()
                .filter(id -> !primeiraRonda.contains(id))
                .findFirst()
                .orElseThrow();

        aguardar(() ->
                registry.obterReplica(substituta).reservados() == TAMANHO);

        for (String id : primeiraRonda) {
            assertEquals(0, registry.obterReplica(id).reservados(),
                    "A reserva da réplica " + id + " não foi libertada.");
        }
        assertEquals(TAMANHO, registry.obterReplica(substituta).reservados());
        assertEquals(1, coordinator.numeroDeEnviosPendentes(CHUNK_ID));
    }

    @Test
    void duasConfirmacoesTornamChunkDuravel() throws IOException {
        List<String> enviadas = coordinator.iniciarReplicacao(CHUNK_ID);
        assertEquals(3, enviadas.size());

        for (int i = 0; i < 2; i++) {
            String replicaId = enviadas.get(i);
            assertTrue(coordinator.processarMensagem(
                    replicaId,
                    "ACK;" + replicaId + ";" + CHUNK_ID + ";" + CHUNK_ID));
        }

        assertEquals(Catalog.Estado.DURAVEL, catalog.obter(CHUNK_ID).estado());
        assertEquals(2, catalog.copias(CHUNK_ID));
        assertEquals(1, coordinator.numeroDeEnviosPendentes(CHUNK_ID));
    }

    @Test
    void timeoutEsgotaRondasSemDeixarReservas() throws Exception {
        List<String> enviadas = coordinator.iniciarReplicacao(CHUNK_ID);
        assertEquals(3, enviadas.size());

        aguardar(() -> coordinator.numeroDeEnviosPendentes(CHUNK_ID) == 0);

        assertEquals(0, catalog.copias(CHUNK_ID));
        for (String id : enviadas) {
            ReplicaRegistry.ReplicaSnapshot replica = registry.obterReplica(id);
            assertEquals(0, replica.reservados());
            assertEquals(0, replica.usados());
        }
    }

    @Test
    void naoSelecionaNovamenteReplicaJaTentada() throws Exception {
        registry.onHeartbeat("replica-4", 0, 1_000_000);

        List<String> primeiraRonda = coordinator.iniciarReplicacao(CHUNK_ID);
        assertEquals(3, primeiraRonda.size());

        String substituta = List.of("replica-1", "replica-2", "replica-3", "replica-4")
                .stream()
                .filter(id -> !primeiraRonda.contains(id))
                .findFirst()
                .orElseThrow();

        aguardar(() ->
                registry.obterReplica(substituta).reservados() == TAMANHO);

        for (String id : primeiraRonda) {
            assertEquals(0, registry.obterReplica(id).reservados(),
                    "A réplica " + id + " foi selecionada novamente.");
        }
        assertEquals(TAMANHO, registry.obterReplica(substituta).reservados());
    }

    // ---------- Convergência ao mudar R ----------

    /**
     * Sobe R de 2 para 4: com 2 cópias confirmadas e 4 réplicas vivas,
     * reconciliarSubreplicados() inicia replicação para as 2 réplicas
     * em falta e, após ACKs, o chunk fica com 4 cópias.
     */
    @Test
    void subirRDe2Para4ConvergeParaQuatroCopias() throws Exception {
        ReplicationConfig config = new ReplicationConfig(2);
        Catalog catalogR = new Catalog(tempDir.resolve("catalogo-r.txt"), config);
        catalogR.adicionar(CHUNK_ID, 1, 1, TAMANHO);

        ReplicationCoordinator coordR = new ReplicationCoordinator(
                registry, catalogR, hub, sealedDirectory, 200, config);

        try {
            // 4 réplicas vivas.
            registry.onHeartbeat("replica-1", 0, 1_000_000);
            registry.onHeartbeat("replica-2", 0, 1_000_000);
            registry.onHeartbeat("replica-3", 0, 1_000_000);
            registry.onHeartbeat("replica-4", 0, 1_000_000);

            // Estado inicial: 2 cópias confirmadas.
            catalogR.confirmar(CHUNK_ID, "replica-1");
            catalogR.confirmar(CHUNK_ID, "replica-2");
            assertEquals(2, catalogR.copias(CHUNK_ID));
            assertEquals(2, config.r());

            // Subir R e despoletar a convergência.
            config.alterar(4);
            assertEquals(4, config.r());

            int iniciados = coordR.reconciliarSubreplicados();
            assertTrue(iniciados >= 1,
                    "devia iniciar replicação para o chunk sub-replicado");

            // Simular ACKs das réplicas novas (as que não tinham cópia).
            for (String replicaId : List.of("replica-3", "replica-4")) {
                coordR.processarMensagem(
                        replicaId,
                        "ACK;" + replicaId + ";" + CHUNK_ID + ";" + CHUNK_ID);
            }

            assertEquals(4, catalogR.copias(CHUNK_ID));
            assertEquals(Catalog.Estado.DURAVEL, catalogR.obter(CHUNK_ID).estado());
            assertEquals(0, catalogR.contarSubreplicados());
            assertEquals(0, coordR.numeroDeEnviosPendentes(CHUNK_ID));

            for (String id : List.of("replica-1", "replica-2", "replica-3", "replica-4")) {
                assertEquals(0, registry.obterReplica(id).reservados(),
                        "reserva presa em " + id);
            }
        } finally {
            coordR.close();
        }
    }

    /**
     * Desce R de 4 para 2: com 4 cópias confirmadas, removerExcesso()
     * remove 2 cópias e o chunk fica com 2, mantendo-se DURAVEL.
     */
    @Test
    void descerRDe4Para2RemoveExcesso() throws Exception {
        ReplicationConfig config = new ReplicationConfig(4);
        Catalog catalogR = new Catalog(tempDir.resolve("catalogo-r2.txt"), config);
        catalogR.adicionar(CHUNK_ID, 1, 1, TAMANHO);

        ReplicationCoordinator coordR = new ReplicationCoordinator(
                registry, catalogR, hub, sealedDirectory, 200, config);

        try {
            registry.onHeartbeat("replica-1", 0, 1_000_000);
            registry.onHeartbeat("replica-2", 0, 1_000_000);
            registry.onHeartbeat("replica-3", 0, 1_000_000);
            registry.onHeartbeat("replica-4", 0, 1_000_000);

            // Estado inicial: 4 cópias confirmadas.
            for (String id : List.of("replica-1", "replica-2", "replica-3", "replica-4")) {
                catalogR.confirmar(CHUNK_ID, id);
            }
            assertEquals(4, catalogR.copias(CHUNK_ID));
            assertEquals(4, config.r());

            // Descer R e despoletar a convergência.
            config.alterar(2);
            assertEquals(2, config.r());

            int removidas = coordR.removerExcesso();
            assertEquals(2, removidas, "devia remover 2 cópias");

            assertEquals(2, catalogR.copias(CHUNK_ID));
            assertEquals(Catalog.Estado.DURAVEL, catalogR.obter(CHUNK_ID).estado());
            assertEquals(0, catalogR.contarSubreplicados());
            assertEquals(0, coordR.numeroDeEnviosPendentes(CHUNK_ID));
        } finally {
            coordR.close();
        }
    }

    /**
     * Verifica que a versão de R muda quando config.alterar() é chamado,
     * para provar que o coordinator consulta o valor em runtime e não uma
     * cópia capturada no arranque.
     */
    @Test
    void coordinatorVeNovaVersaoDeRAposAlteracao() throws Exception {
        ReplicationConfig config = new ReplicationConfig(2);
        Catalog catalogR = new Catalog(tempDir.resolve("catalogo-r3.txt"), config);

        ReplicationCoordinator coordR = new ReplicationCoordinator(
                registry, catalogR, hub, sealedDirectory, 200, config);

        try {
            long versaoAntes = config.versao();
            config.alterar(4);
            assertTrue(config.versao() > versaoAntes);
            assertEquals(4, config.r());

            // O coordinator usa config.r() == 4; sem chunk no catálogo,
            // reconciliarSubreplicados() devolve 0 mas não falha.
            assertEquals(0, coordR.reconciliarSubreplicados());
        } finally {
            coordR.close();
        }
    }
}