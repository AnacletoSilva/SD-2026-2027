package tpf;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class CommandHandlerTest {

    @TempDir
    Path tempDir;

    private ArquivoLider arquivo;
    private PubSubHub hub;
    private ReplicaRegistry registry;
    private ReplicationConfig config;
    private CommandHandler handler;

    @BeforeEach
    void setUp() throws IOException, InterruptedException {
        arquivo = new ArquivoLider(tempDir);
        hub = new PubSubHub(0, tempDir, arquivo);
        hub.carregarReplicas();
        hub.start();

        registry = new ReplicaRegistry();
        config = new ReplicationConfig(3);
        handler = new CommandHandler(arquivo, hub, registry, null, config, null);
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        if (hub != null) hub.stop();
        if (arquivo != null) arquivo.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"config", "replica-token", "replica-remover", "rajada"})
    void administrationRequiresRole(String command) {
        var reply = handler.handle(command, "r",
                Map.of("n", "2", "id", "abc", "intervaloms", "10"), false);
        assertTrue(reply.error());
        assertTrue(reply.text().contains("admin-arquivo"));
    }

    @Test
    void registerCommandPersistsText() {
        var reply = handler.handle("registar", null, Map.of("texto", "Olá"), false);
        assertFalse(reply.error(), reply.text());
        assertTrue(reply.text().contains("LSN=1"));
    }

    @Test
    void stateCommandReportsReplicaAndCatalogStatus() {
        registry.onHeartbeat("replica-1", 100, 1_000_000);
        var reply = handler.handle("estado", null, Map.of(), false);
        assertFalse(reply.error(), reply.text());
        assertTrue(reply.text().contains("ESTADO DO LÍDER"));
        assertTrue(reply.text().contains("Réplicas"));
        assertTrue(reply.text().contains("Vivas: 1"));
        assertTrue(reply.text().contains("replica-1"));
        assertTrue(reply.text().contains("Catálogo de chunks"));
        assertTrue(reply.text().contains("Selados: 0"));
        assertTrue(reply.text().contains("Duráveis: 0"));
    }

    @Test
    void replicaTokenCommandGeneratesTemporaryToken() {
        var reply = handler.handle("replica-token", null, Map.of(), true);
        assertFalse(reply.error(), reply.text());
        assertTrue(reply.text().contains("Token"), reply.text());
    }

    @Test
    void replicaRemoveReportsUnknownReplica() {
        var reply = handler.handle("replica-remover", null,
                Map.of("id", "replica-inexistente"), true);
        assertFalse(reply.error(), reply.text());
        assertTrue(reply.text().contains("replica-inexistente"), reply.text());
    }

    @Test
    void configCommandAcceptsValidReplicationFactor() {
        var reply = handler.handle("config", "r", Map.of("n", "3"), true);
        assertFalse(reply.error(), reply.text());
        assertTrue(reply.text().contains("r=3"));
        assertEquals(3, config.r());
    }

    @Test
    void configCommandAlteraInstancia() {
        long versaoAntes = config.versao();
        var reply = handler.handle("config", "r", Map.of("n", "2"), true);
        assertFalse(reply.error(), reply.text());
        assertEquals(2, config.r());
        assertTrue(config.versao() > versaoAntes);
    }

    @Test
    void configRRejeitaValorAbaixoDeWMin() {
        int antes = config.r();
        long versaoAntes = config.versao();
        var reply = handler.handle("config", "r", Map.of("n", "1"), true);
        assertTrue(reply.error(), reply.text());
        assertEquals(antes, config.r());
        assertEquals(versaoAntes, config.versao());
    }

    @Test
    void configRComMesmoValorNaoIncrementaVersao() {
        config.alterar(3);
        long versaoAntes = config.versao();
        var reply = handler.handle("config", "r", Map.of("n", "3"), true);
        assertFalse(reply.error(), reply.text());
        assertEquals(versaoAntes, config.versao());
    }

    @Test
    void recoveryCommandValidatesRange() {
        var valid = handler.handle("recuperar", null,
                Map.of("de", "10", "ate", "20"), false);
        assertFalse(valid.error());
        assertTrue(valid.text().contains("de=10, ate=20"));

        var invalid = handler.handle("recuperar", null,
                Map.of("de", "20", "ate", "10"), false);
        assertTrue(invalid.error());
    }

    @Test
    void recoveryComRespostaCurtaNaoTemAnexo() {
        // Sem Recovery injetado, a resposta é curta e sem anexo.
        var reply = handler.handle("recuperar", null,
                Map.of("de", "1", "ate", "2"), false);
        assertFalse(reply.error(), reply.text());
        assertFalse(reply.temAnexo());
        assertNull(reply.anexoNome());
        assertNull(reply.anexoConteudo());
        assertTrue(reply.text().contains("de=1, ate=2"));
    }

    @Test
    void recoveryComMuitosRegistosDevolveAnexoETextoCurto() throws Exception {
        // Substituir o handler por um que tenha um Recovery fake a devolver
        // muitos registos. O Recovery é uma classe concreta; usamos uma
        // subclasse que devolve um resultado grande.
        Recovery fake = new Recovery(arquivo.getCatalog(), registry,
                (destino, msg) -> {}, arquivo) {
            @Override
            public ResultadoRecuperacao<String> recuperar(
                    long de, long ate, Decifrador decifrador,
                    ConsumidorRegisto consumidor, Object contexto) {
                List<String> registos = new ArrayList<>();
                for (int i = 0; i < 500; i++) {
                    registos.add("registo-" + i + " " + "x".repeat(20));
                }
                return new ResultadoRecuperacao<>(
                        de, ate, registos,
                        List.of(), List.of(), List.of(), List.of());
            }
        };

        CommandHandler handlerComFake = new CommandHandler(
                arquivo, hub, registry, fake, config, null);

        var reply = handlerComFake.handle("recuperar", null,
                Map.of("de", "1", "ate", "500"), false);

        assertFalse(reply.error(), reply.text());
        assertTrue(reply.temAnexo(), "devia ter anexo");
        assertNotNull(reply.anexoNome());
        assertTrue(reply.anexoNome().endsWith(".txt"), reply.anexoNome());
        assertTrue(reply.text().length() <= 1800,
                "texto principal devia ser curto: " + reply.text().length());
        assertTrue(reply.text().contains("resposta completa em anexo"), reply.text());
        assertTrue(reply.anexoConteudo().contains("registo-0 "), reply.anexoConteudo());
        assertTrue(reply.anexoConteudo().contains("registo-499 "), reply.anexoConteudo());
    }

    @Test
    void burstCommandExecutes() {
        var reply = handler.handle("rajada", null,
                Map.of("n", "5", "intervaloms", "10"), true);
        assertFalse(reply.error(), reply.text());
        assertTrue(reply.text().contains("n=5"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"abc", "0", "-1", "1.5",
            "9223372036854775808", "9007199254740992"})
    void invalidNumbersAreRejected(String value) {
        assertTrue(handler.handle("config", "r", Map.of("n", value), true).error());
        assertTrue(handler.handle("rajada", null,
                Map.of("n", "1", "intervaloms", value), true).error());
    }

    @Test
    void missingArgumentsAreRejected() {
        assertTrue(handler.handle("registar", null, Map.of("texto", "  "), false).error());
        assertTrue(handler.handle("config", "x", Map.of("n", "1"), true).error());
        assertTrue(handler.handle("replica-remover", null, Map.of(), true).error());
    }

    @Test
    void longRepliesFitDiscordLimit() {
        var reply = handler.handle("registar", null,
                Map.of("texto", "x".repeat(6000)), false);
        assertFalse(reply.error());
        assertTrue(reply.text().length() <= 2000);
    }

    // ---------- /estado: versão do manifesto vs versão de R ----------

    @Test
    void estadoSemVersaoDeManifestoIndicaDesconhecida() {
        var reply = handler.handle("estado", null, Map.of(), false);
        assertFalse(reply.error(), reply.text());
        assertTrue(reply.text().contains("sem versão de manifesto conhecida"),
                reply.text());
    }

    @Test
    void estadoMostraMaiorVersaoDeManifestoReportada() {
        long agora = System.currentTimeMillis();
        registry.onHeartbeat("replica-1", 100, 1_000_000, 3L, agora);
        registry.onHeartbeat("replica-2", 100, 1_000_000, 7L, agora);
        registry.onHeartbeat("replica-3", 100, 1_000_000, 5L, agora);

        var reply = handler.handle("estado", null, Map.of(), false);
        assertFalse(reply.error(), reply.text());
        assertTrue(reply.text().contains("Versão do manifesto (maior conhecida): 7"),
                reply.text());
        assertFalse(reply.text().contains("sem versão de manifesto conhecida"),
                reply.text());
    }

    @Test
    void estadoDistingueVersaoDeRDaVersaoDoManifesto() {
        config.alterar(2);
        assertEquals(1L, config.versao());
        registry.onHeartbeat("replica-1", 100, 1_000_000,
                7L, System.currentTimeMillis());

        var reply = handler.handle("estado", null, Map.of(), false);
        assertFalse(reply.error(), reply.text());
        assertTrue(reply.text().contains("versão das alterações de R: 1"),
                reply.text());
        assertTrue(reply.text().contains("Versão do manifesto (maior conhecida): 7"),
                reply.text());
    }

    @Test
    void estadoAtualizaVersaoDoManifestoComNovoHeartbeat() {
        registry.onHeartbeat("replica-1", 100, 1_000_000,
                2L, System.currentTimeMillis());
        var antes = handler.handle("estado", null, Map.of(), false);
        assertTrue(antes.text().contains("Versão do manifesto (maior conhecida): 2"),
                antes.text());

        registry.onHeartbeat("replica-1", 100, 1_000_000,
                9L, System.currentTimeMillis());
        var depois = handler.handle("estado", null, Map.of(), false);
        assertTrue(depois.text().contains("Versão do manifesto (maior conhecida): 9"),
                depois.text());
    }

    @Test
    void estadoMostraVersaoDesconhecidaPorReplicaSemHeartbeatComVersao() {
        registry.onHeartbeat("replica-1", 100, 1_000_000);
        var reply = handler.handle("estado", null, Map.of(), false);
        assertFalse(reply.error(), reply.text());
        assertTrue(reply.text().contains("Versão do manifesto: (desconhecida)"),
                reply.text());
    }
}