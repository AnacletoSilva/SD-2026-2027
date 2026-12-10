package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class HeartbeatServiceTest {

    @TempDir
    Path tempDir;

    @Test
    void heartbeatValidoRegistaReplicaComoViva() throws IOException {

        ArquivoLider arquivo = new ArquivoLider(tempDir);
        ReplicaRegistry registry = new ReplicaRegistry();
        HeartbeatService service = new HeartbeatService(registry, arquivo);

        try {
            service.processarMensagem(
                    "replica-1",
                    "HB;replica-1;1048576;8388608;0"
            );

            List<ReplicaRegistry.ReplicaSnapshot> replicas =
                    registry.listarReplicas();

            assertEquals(1, replicas.size());
            assertEquals("replica-1", replicas.get(0).id());
            assertEquals(
                    HeartbeatMonitor.Estado.VIVA,
                    replicas.get(0).estado()
            );
            assertEquals(1048576L, replicas.get(0).usados());
            assertEquals(8388608L, replicas.get(0).quota());

        } finally {
            service.encerrar();
            arquivo.close();
        }
    }

    @Test
    void heartbeatInvalidoNaoRegistaReplica() throws IOException {

        ArquivoLider arquivo = new ArquivoLider(tempDir);
        ReplicaRegistry registry = new ReplicaRegistry();
        HeartbeatService service = new HeartbeatService(registry, arquivo);

        try {
            service.processarMensagem(
                    "replica-1",
                    "HB;replica-1;valor-invalido;8388608"
            );

            assertTrue(registry.listarReplicas().isEmpty());

        } finally {
            service.encerrar();
            arquivo.close();
        }
    }

    @Test
    void mensagemComTipoDesconhecidoNaoRegistaReplica()
            throws IOException {

        ArquivoLider arquivo = new ArquivoLider(tempDir);
        ReplicaRegistry registry = new ReplicaRegistry();
        HeartbeatService service = new HeartbeatService(registry, arquivo);

        try {
            service.processarMensagem(
                    "replica-1",
                    "MSG;1048576;8388608"
            );

            assertTrue(registry.listarReplicas().isEmpty());

        } finally {
            service.encerrar();
            arquivo.close();
        }
    }
}