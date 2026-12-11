package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class ArquivoCheckTest {

    @TempDir
    Path tempDir;

    private Path criarLider() throws IOException {
        Path lider = tempDir.resolve("lider");
        Files.createDirectories(lider);
        return lider;
    }

    private Path criarReplica(String nome) throws IOException {
        Path rep = tempDir.resolve(nome);
        Files.createDirectories(rep.resolve("chunks"));
        return rep;
    }

    @Test
    void analisarDurabilidadeIdentificaLacunasELog() throws IOException {
        Path lider = criarLider();

        // Log tem LSN 1, 2, 3, 5 (falta o 4)
        Files.writeString(lider.resolve("registos.log"),
                "1;2023-10-25T10:00:00Z;;;YQ==\n" +
                        "2;2023-10-25T10:00:01Z;;;Yg==\n" +
                        "3;2023-10-25T10:00:02Z;;;Yw==\n" +
                        "5;2023-10-25T10:00:04Z;;;ZQ==\n"
        );

        // Catálogo: chunk A cobre 1-2 (SELADO), chunk B cobre 3 (DURAVEL)
        // O LSN 4 e 5 estão em falta no catálogo.
        // O chunk B é DURAVEL e está no log (3). O chunk A é SELADO e está no log.
        Files.writeString(lider.resolve("catalogo.txt"),
                "a".repeat(64) + ";1;2;100;;SELADO\n" +
                        "b".repeat(64) + ";3;3;50;replica-1;DURAVEL\n"
        );

        ArquivoCheck check = new ArquivoCheck(lider, java.util.List.of(), null, 5L, 1);
        String relatorio = check.gerarRelatorio();

        assertTrue(relatorio.contains("Nunca selados: 5"));
        assertTrue(relatorio.contains("Selados sem DURAVEL: 1..2"));
        assertTrue(relatorio.contains("DURAVEL mas fora do log: (nenhum)"));
        // LSN 4 não está no log, mas o 5 está.
        assertTrue(relatorio.contains("Em falta total: 4"));
    }

    @Test
    void analisarReplicacaoFinalContaCopiasFisicas() throws IOException {
        Path lider = criarLider();
        Path r1 = criarReplica("replica-1");
        Path r2 = criarReplica("replica-2");
        Path r3 = criarReplica("replica-3");

        String chunk1 = "c".repeat(64);
        String chunk2 = "d".repeat(64);

        // Catálogo diz que chunk1 está em r1 e r2; chunk2 em r1, r2 e r3.
        Files.writeString(lider.resolve("catalogo.txt"),
                chunk1 + ";1;10;100;replica-1,replica-2;DURAVEL\n" +
                        chunk2 + ";11;20;100;replica-1,replica-2,replica-3;DURAVEL\n"
        );

        // Disco: chunk1 está em r1, r2, r3 (excesso!). chunk2 está só em r1 (falta cópia).
        Files.write(r1.resolve("chunks").resolve(chunk1 + ".bin"), new byte[1]);
        Files.write(r2.resolve("chunks").resolve(chunk1 + ".bin"), new byte[1]);
        Files.write(r3.resolve("chunks").resolve(chunk1 + ".bin"), new byte[1]);

        Files.write(r1.resolve("chunks").resolve(chunk2 + ".bin"), new byte[1]);

        ArquivoCheck check = new ArquivoCheck(lider, java.util.List.of(r1, r2, r3), null, null, 2);
        String relatorio = check.gerarRelatorio();

        // R=2. Chunk1 tem 3 (mais R), chunk2 tem 1 (menos R).
        assertTrue(relatorio.contains("Menos de R: 1"));
        assertTrue(relatorio.contains("Exatamente R: 0"));
        assertTrue(relatorio.contains("Mais de R: 1"));
        assertTrue(relatorio.contains("Chunk " + chunk1.substring(0, 8)));
        assertTrue(relatorio.contains("Disco:    [replica-1, replica-2, replica-3]"));
    }

    @Test
    void analisarOcupacaoExtraiQuotaDeHeartbeats() throws IOException {
        Path lider = criarLider();
        Path r1 = criarReplica("replica-1");

        // Eventos do heartbeat no formato: data;REPLICA;HEARTBEAT;id;usados=X;quota=Y
        Files.writeString(lider.resolve("eventos-lider.txt"),
                "2023-10-25T10:00:00Z;REPLICA;HEARTBEAT;replica-1;usados=200;quota=1000\n"
        );

        ArquivoCheck check = new ArquivoCheck(lider, java.util.List.of(r1), null, null, 1);
        String relatorio = check.gerarRelatorio();

        assertTrue(relatorio.contains("replica-1: 20.00% (200/1000)"));
        assertTrue(relatorio.contains("Desvio-padrão: 0.00%"));
    }

    @Test
    void analisarReparacoesFiltraEventosAntesDaFalha() throws IOException {
        Path lider = criarLider();
        Path r1 = criarReplica("replica-1");

        String chunk = "e".repeat(64);
        Path falhas = tempDir.resolve("falhas.txt");
        Files.writeString(falhas, "replica-1;2023-10-25T12:00:00Z\n"); // Falha ao meio-dia

        // Eventos:
        // 10:00 - ACK antigo (deve ser ignorado)
        // 11:00 - INICIO_REPARACAO antigo (deve ser ignorado)
        // 13:00 - INICIO_REPARACAO válido
        // 14:00 - ACK válido
        Files.writeString(lider.resolve("eventos-lider.txt"),
                "2023-10-25T10:00:00Z;ACK;ACK;replica-1;chunkId=" + chunk + "\n" +
                        "2023-10-25T11:00:00Z;INICIO_REPARACAO;INICIO_REPARACAO;" + chunk + ";replica=replica-1\n" +
                        "2023-10-25T13:00:00Z;INICIO_REPARACAO;INICIO_REPARACAO;" + chunk + ";replica=replica-1\n" +
                        "2023-10-25T14:00:00Z;ACK;ACK;replica-1;chunkId=" + chunk + "\n"
        );

        ArquivoCheck check = new ArquivoCheck(lider, java.util.List.of(r1), falhas, null, 1);
        String relatorio = check.gerarRelatorio();

        // O 1º ACK e o 1º INICIO_REPARACAO são de antes da falha. O válido é o 13:00 e o 14:00.
        assertTrue(relatorio.contains("Falha em: 2023-10-25T12:00:00Z"));
        assertTrue(relatorio.contains("1ª reparação: 2023-10-25T13:00:00Z"));
        assertTrue(relatorio.contains("Último ACK: 2023-10-25T14:00:00Z"));
        assertTrue(relatorio.contains("Chunks efetivamente reparados (com ACK): 1"));
    }

    @Test
    void analisarZeroKnowledgeDetetaTextoEmClaro() throws IOException {
        Path lider = criarLider();
        Path r1 = criarReplica("replica-1");

        // Log tem o texto "segredo-muito-secreto" em Base64 (c2VncmVkby1tdWl0by1zZWNyZXRv)
        Files.writeString(lider.resolve("registos.log"),
                "1;2023-10-25T10:00:00Z;;;c2VncmVkby1tdWl0by1zZWNyZXRv\n"
        );

        // Ficheiro da réplica (não .bin, para testar o walk) contém o texto em claro.
        Files.writeString(r1.resolve("lixo.txt"), "aqui esta o segredo-muito-secreto");

        ArquivoCheck check = new ArquivoCheck(lider, java.util.List.of(r1), null, null, 1);
        String relatorio = check.gerarRelatorio();

        assertTrue(relatorio.contains("VIOLAÇÃO: Texto 'segredo-muito-secreto' encontrado em replica-1/lixo.txt"));
    }

    @Test
    void analisarIntegridadeAgrupaPorReplica() throws IOException {
        Path lider = criarLider();

        // Os eventos têm o ID da réplica no detalhe (replica=...)
        Files.writeString(lider.resolve("eventos-lider.txt"),
                "2023-10-25T10:00:00Z;INTEGRIDADE;INTEGRIDADE;chunk-x;replica=replica-1;motivo=hash\n" +
                        "2023-10-25T10:05:00Z;POSSE_FALHOU;POSSE_FALHOU;chunk-y;replica=replica-1;motivo=timeout\n" +
                        "2023-10-25T10:10:00Z;INTEGRIDADE;INTEGRIDADE;chunk-z;replica=replica-2;motivo=hash\n"
        );

        ArquivoCheck check = new ArquivoCheck(lider, java.util.List.of(), null, null, 1);
        String relatorio = check.gerarRelatorio();

        assertTrue(relatorio.contains("Eventos INTEGRIDADE:\n  - replica-1: 1\n  - replica-2: 1"));
        assertTrue(relatorio.contains("Eventos POSSE_FALHOU:\n  - replica-1: 1"));
    }
}