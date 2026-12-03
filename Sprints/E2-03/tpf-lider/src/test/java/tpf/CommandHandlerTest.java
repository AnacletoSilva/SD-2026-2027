
package tpf;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.*;

class CommandHandlerTest {

    @TempDir
    Path tempDir;

    private ArquivoLider arquivo;
    private PubSubHub hub;
    private CommandHandler handler;
    private ReplicaRegistry registry;

    @BeforeEach
    void setUp() throws IOException, InterruptedException {

        arquivo = new ArquivoLider(tempDir);

        hub = new PubSubHub(0, tempDir, arquivo);
        hub.carregarReplicas();
        hub.start();

        handler = new CommandHandler(arquivo, hub, new ReplicaRegistry());

        registry = new ReplicaRegistry();
        handler = new CommandHandler(arquivo, hub, registry);
    }

    @AfterEach
    void tearDown() throws InterruptedException {

        if (hub != null) {
            hub.stop();
        }

        if (arquivo != null) {
            arquivo.close();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "config",
            "replica-token",
            "replica-remover",
            "rajada"
    })
    void administrationRequiresRole(String command) {

        var reply = handler.handle(
                command,
                "r",
                Map.of(
                        "n", "2",
                        "id", "abc",
                        "intervaloms", "10"
                ),
                false
        );

        assertTrue(reply.error());
        assertTrue(reply.text().contains("admin-arquivo"));
    }

    @Test
    void registerCommandPersistsText() {

        var reply = handler.handle(
                "registar",
                null,
                Map.of("texto", "Olá"),
                false
        );

        assertFalse(reply.error(), reply.text());
        assertTrue(reply.text().contains("LSN=1"));
    }

    @Test
    void stateCommandReportsReplicaAndCatalogStatus() {

        registry.onHeartbeat("replica-1", 100, 1_000_000);

        var reply = handler.handle(
                "estado",
                null,
                Map.of(),
                false
        );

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

        var reply = handler.handle(
                "replica-token",
                null,
                Map.of(),
                true
        );

        System.out.println("Comando de geração de token executado.");

        assertFalse(reply.error(), reply.text());
        assertTrue(reply.text().contains("Token"), reply.text());
    }

    @Test
    void replicaRemoveReportsUnknownReplica() {

        var reply = handler.handle(
                "replica-remover",
                null,
                Map.of("id", "replica-inexistente"),
                true
        );

        System.out.println("REMOÇÃO RECEBIDA: " + reply.text());

        assertFalse(reply.error(), reply.text());
        assertTrue(
                reply.text().contains("replica-inexistente"),
                reply.text()
        );
    }

    @Test
    void configCommandAcceptsValidReplicationFactor() {

        var reply = handler.handle(
                "config",
                "r",
                Map.of("n", "3"),
                true
        );

        assertFalse(reply.error());
        assertTrue(reply.text().contains("r=3"));
    }

    @Test
    void recoveryCommandValidatesRange() {

        var valid = handler.handle(
                "recuperar",
                null,
                Map.of("de", "10", "ate", "20"),
                false
        );

        assertFalse(valid.error());
        assertTrue(valid.text().contains("de=10, ate=20"));

        var invalid = handler.handle(
                "recuperar",
                null,
                Map.of("de", "20", "ate", "10"),
                false
        );

        assertTrue(invalid.error());
    }

    @Test
    void burstCommandExecutes() {

        var reply = handler.handle(
                "rajada",
                null,
                Map.of("n", "5", "intervaloms", "10"),
                true
        );

        assertFalse(reply.error(), reply.text());
        assertTrue(reply.text().contains("n=5"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "abc",
            "0",
            "-1",
            "1.5",
            "9223372036854775808",
            "9007199254740992"
    })
    void invalidNumbersAreRejected(String value) {

        assertTrue(
                handler.handle(
                        "config",
                        "r",
                        Map.of("n", value),
                        true
                ).error()
        );

        assertTrue(
                handler.handle(
                        "rajada",
                        null,
                        Map.of(
                                "n", "1",
                                "intervaloms", value
                        ),
                        true
                ).error()
        );
    }

    @Test
    void missingArgumentsAreRejected() {

        assertTrue(
                handler.handle(
                        "registar",
                        null,
                        Map.of("texto", "  "),
                        false
                ).error()
        );

        assertTrue(
                handler.handle(
                        "config",
                        "x",
                        Map.of("n", "1"),
                        true
                ).error()
        );

        assertTrue(
                handler.handle(
                        "replica-remover",
                        null,
                        Map.of(),
                        true
                ).error()
        );
    }

    @Test
    void longRepliesFitDiscordLimit() {

        var reply = handler.handle(
                "registar",
                null,
                Map.of("texto", "x".repeat(6000)),
                false
        );

        assertFalse(reply.error());
        assertTrue(reply.text().length() <= 2000);
    }
}
