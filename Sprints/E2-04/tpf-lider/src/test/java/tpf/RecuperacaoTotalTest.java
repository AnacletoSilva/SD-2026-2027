package tpf;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class RecuperacaoTotalTest {

    @TempDir
    Path tempDir;

    private record PacoteSeal(
            byte[] ciphertext,
            String id,
            int keyVersion,
            byte[] salt,
            byte[] nonce
    ) {
        String codificarBase64Pacote() {
            String payload = id + ";"
                    + keyVersion + ";"
                    + Base64.getEncoder().encodeToString(salt) + ";"
                    + Base64.getEncoder().encodeToString(nonce) + ";"
                    + Base64.getEncoder().encodeToString(ciphertext);
            return Base64.getEncoder().encodeToString(payload.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static byte[] chaveMestreTeste() {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        return key;
    }

    private static String sha256Hex(byte[] dados) throws Exception {
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        return HexFormat.of().formatHex(md.digest(dados));
    }

    private static PacoteSeal selarComChunkCrypto(
            byte[] plaintext,
            String id,
            int keyVersion,
            byte[] masterKey
    ) throws Exception {
        SecureRandom rng = new SecureRandom();
        byte[] salt = new byte[16];
        byte[] nonce = new byte[12];
        rng.nextBytes(salt);
        rng.nextBytes(nonce);

        Class<?> cryptoClass = Class.forName("tpf.ChunkCrypto");

        for (Method m : cryptoClass.getDeclaredMethods()) {
            if (!m.getName().equals("seal") && !m.getName().equals("encrypt")) {
                continue;
            }
            Class<?>[] params = m.getParameterTypes();
            if (params.length == 5) {
                m.setAccessible(true);
                Object res;
                if (params[0] == byte[].class && params[1] == String.class && params[2] == int.class) {
                    res = m.invoke(null, plaintext, id, keyVersion, salt, nonce);
                } else if (params[0] == String.class && params[1] == int.class && params[4] == byte[].class) {
                    res = m.invoke(null, id, keyVersion, salt, nonce, plaintext);
                } else if (params[0] == byte[].class && params[3] == byte[].class && params[4] == byte[].class) {
                    res = m.invoke(null, plaintext, masterKey, keyVersion, salt, nonce);
                } else {
                    continue;
                }
                return converterResultadoSeal(res, id, keyVersion, salt, nonce);
            }
        }

        for (Method m : cryptoClass.getDeclaredMethods()) {
            if (!m.getName().equals("seal") && !m.getName().equals("encrypt")) {
                continue;
            }
            Class<?>[] params = m.getParameterTypes();
            if (params.length == 2) {
                m.setAccessible(true);
                Object res;
                if (params[0] == byte[].class && params[1] == byte[].class) {
                    res = m.invoke(null, plaintext, masterKey);
                } else if (params[0] == byte[].class && params[1] == String.class) {
                    res = m.invoke(null, plaintext, id);
                } else if (params[0] == String.class && params[1] == byte[].class) {
                    res = m.invoke(null, id, plaintext);
                } else {
                    continue;
                }
                return converterResultadoSeal(res, id, keyVersion, salt, nonce);
            }
        }

        throw new IllegalStateException(
                "Nenhuma sobrecarga compatível de 2 ou 5 parâmetros encontrada em ChunkCrypto.seal."
        );
    }

    private static PacoteSeal converterResultadoSeal(
            Object resultado,
            String idPadrao,
            int keyVersionPadrao,
            byte[] saltPadrao,
            byte[] noncePadrao
    ) throws Exception {
        if (resultado == null) {
            throw new IllegalStateException("ChunkCrypto.seal devolveu null.");
        }
        if (resultado instanceof byte[] ct) {
            String idCalculado = idPadrao != null ? idPadrao : sha256Hex(ct);
            return new PacoteSeal(ct, idCalculado, keyVersionPadrao, saltPadrao, noncePadrao);
        }

        Class<?> cls = resultado.getClass();
        byte[] ciphertext = extrairBytes(cls, resultado,
                List.of("ciphertext", "dados", "payload", "cifrado", "bytes"), null);
        if (ciphertext == null) {
            throw new IllegalStateException("Não foi possível extrair ciphertext de " + cls.getName());
        }

        String id = idPadrao;
        for (String nome : List.of("id", "chunkId", "manifestoId")) {
            try {
                Method m = cls.getMethod(nome);
                Object v = m.invoke(resultado);
                if (v instanceof String s && !s.isBlank()) {
                    id = s;
                    break;
                }
            } catch (ReflectiveOperationException ignored) {
            }
        }
        if (id == null || id.isBlank()) {
            id = sha256Hex(ciphertext);
        }

        int keyVersion = keyVersionPadrao;
        for (String nome : List.of("keyVersion", "versaoChave", "versao", "version")) {
            try {
                Method m = cls.getMethod(nome);
                Object v = m.invoke(resultado);
                if (v instanceof Number n && n.intValue() > 0) {
                    keyVersion = n.intValue();
                    break;
                }
            } catch (ReflectiveOperationException ignored) {
            }
        }

        byte[] salt = extrairBytes(cls, resultado, List.of("salt", "saltBytes"), saltPadrao);
        byte[] nonce = extrairBytes(cls, resultado, List.of("nonce", "iv", "nonceBytes"), noncePadrao);

        return new PacoteSeal(ciphertext, id, keyVersion, salt, nonce);
    }

    private static byte[] extrairBytes(Class<?> cls, Object target, List<String> nomes, byte[] fallback) {
        for (String nome : nomes) {
            try {
                Method m = cls.getMethod(nome);
                Object v = m.invoke(target);
                if (v instanceof byte[] b && b.length > 0) {
                    return b;
                }
                if (v instanceof String s && !s.isBlank()) {
                    return Base64.getDecoder().decode(s.trim());
                }
            } catch (ReflectiveOperationException | IllegalArgumentException ignored) {
            }
        }
        return fallback;
    }

    private static Catalog criarCatalogoTeste(Path ficheiroCatalogo) throws Exception {
        Class<?> catalogClass = Class.forName("tpf.Catalog");
        for (var ctor : catalogClass.getConstructors()) {
            Class<?>[] params = ctor.getParameterTypes();
            if (params.length == 1 && params[0] == Path.class) {
                return (Catalog) ctor.newInstance(ficheiroCatalogo);
            }
            if (params.length == 2 && params[0] == Path.class && params[1] == int.class) {
                return (Catalog) ctor.newInstance(ficheiroCatalogo, 3);
            }
        }
        throw new IllegalStateException("Construtor compatível não encontrado em Catalog.");
    }

    private static void registarReplicaVivaNoRegistry(
            ReplicaRegistry registry,
            String replicaId,
            long instanteMillis
    ) throws Exception {
        for (Method m : registry.getClass().getMethods()) {
            Class<?>[] params = m.getParameterTypes();
            if (m.getName().equals("registarReplica") && params.length == 1 && params[0] == String.class) {
                m.invoke(registry, replicaId);
                break;
            }
            if (m.getName().equals("registar") && params.length == 1 && params[0] == String.class) {
                m.invoke(registry, replicaId);
                break;
            }
        }

        for (Method m : registry.getClass().getMethods()) {
            Class<?>[] params = m.getParameterTypes();
            if ((m.getName().equals("onHeartbeat")
                    || m.getName().equals("registarHeartbeat")
                    || m.getName().equals("atualizarHeartbeat")
                    || m.getName().equals("marcarViva"))
                    && params.length == 2
                    && params[0] == String.class) {
                if (params[1] == long.class || params[1] == Long.class) {
                    m.invoke(registry, replicaId, instanteMillis);
                    return;
                }
                if (params[1] == Instant.class) {
                    m.invoke(registry, replicaId, Instant.ofEpochMilli(instanteMillis));
                    return;
                }
            }
        }

        for (Method m : registry.getClass().getMethods()) {
            Class<?>[] params = m.getParameterTypes();
            if ((m.getName().equals("onHeartbeat")
                    || m.getName().equals("registarHeartbeat")
                    || m.getName().equals("atualizarHeartbeat")
                    || m.getName().equals("marcarViva"))
                    && params.length == 1
                    && params[0] == String.class) {
                m.invoke(registry, replicaId);
                return;
            }
        }

        try {
            HeartbeatService hbService = new HeartbeatService(registry, null);
            hbService.processarMensagem(
                    replicaId,
                    "HB;" + replicaId + ";0;1048576;0"
            );
        } catch (RuntimeException ignored) {
        }
    }

    @Test
    void manifestoAdulteradoEIgnoradoEmFavorDeManifestoValidoMaisAlto() throws Exception {
        byte[] masterKey = chaveMestreTeste();

        String plainV1 = "versao=1\nchunk-1;1;5;128\n";
        PacoteSeal sealV1 = selarComChunkCrypto(
                plainV1.getBytes(StandardCharsets.UTF_8),
                "manifesto-r1",
                1,
                masterKey
        );
        String msgV1 = "MANIFESTO;1;" + sealV1.codificarBase64Pacote();

        String plainV2 = "versao=2\nchunk-1;1;5;128\nchunk-2;6;10;256\n";
        PacoteSeal sealV2 = selarComChunkCrypto(
                plainV2.getBytes(StandardCharsets.UTF_8),
                "manifesto-r2",
                1,
                masterKey
        );
        String msgVersaoExteriorForjada = "MANIFESTO;99;" + sealV2.codificarBase64Pacote();

        byte[] ctAdulterado = sealV2.ciphertext().clone();
        ctAdulterado[ctAdulterado.length - 1] ^= 0x5A;
        PacoteSeal sealAdulterado = new PacoteSeal(
                ctAdulterado,
                sealV2.id(),
                sealV2.keyVersion(),
                sealV2.salt(),
                sealV2.nonce()
        );
        String msgCiphertextAdulterado = "MANIFESTO;50;" + sealAdulterado.codificarBase64Pacote();

        String msgV2Valido = "MANIFESTO;2;" + sealV2.codificarBase64Pacote();

        Catalog catalog = criarCatalogoTeste(tempDir.resolve("catalogo-selecao.txt"));
        ReplicaRegistry registry = new ReplicaRegistry();
        Recovery recovery = new Recovery(catalog, registry, (d, m) -> {}, null);

        assertTrue(recovery.processarMensagemManifesto("r1", msgV1));
        assertTrue(recovery.processarMensagemManifesto("r2", msgVersaoExteriorForjada));
        assertTrue(recovery.processarMensagemManifesto("r3", msgCiphertextAdulterado));
        assertTrue(recovery.processarMensagemManifesto("r2", msgV2Valido));

        List<Recovery.ManifestoRecebido> candidatos = new ArrayList<>();
        String[] msgs = {msgV1, msgVersaoExteriorForjada, msgCiphertextAdulterado, msgV2Valido};
        String[] origens = {"r1", "r2", "r3", "r2"};
        for (int i = 0; i < msgs.length; i++) {
            String[] p = msgs[i].split(";", 3);
            candidatos.add(new Recovery.ManifestoRecebido(
                    origens[i],
                    Long.parseLong(p[1]),
                    Base64.getDecoder().decode(p[2])
            ));
        }

        Recovery.ManifestoAberto escolhido =
                recovery.escolherManifestoMaisAltoValido(masterKey, candidatos);

        assertNotNull(escolhido);
        assertEquals("r2", escolhido.replicaId());
        assertEquals(2L, escolhido.versao());
        assertEquals(plainV2, new String(escolhido.conteudoPlaintext(), StandardCharsets.UTF_8));
    }

    @Test
    void recuperarTudoReconstróiCatalogoSincronizaInventarioEContinuaLsnsAposReinicio() throws Exception {
        byte[] masterKey = chaveMestreTeste();
        Path dirDados = tempDir.resolve("dados-lider");
        Files.createDirectories(dirDados);
        Files.write(dirDados.resolve("master.key"), masterKey);
        assertTrue(Recovery.precisaRecuperacaoTotalNoArranque(dirDados));

        Instant instanteBase = Instant.parse("2026-12-09T22:00:00Z");
        long agoraMillis = instanteBase.toEpochMilli();

        byte[] rawChunk1 = "1;primeiro-registo\n2;segundo-registo\n".getBytes(StandardCharsets.UTF_8);
        byte[] rawChunk2 = "3;terceiro-registo\n4;quarto-registo\n".getBytes(StandardCharsets.UTF_8);

        PacoteSeal sealChunk1Raw = selarComChunkCrypto(rawChunk1, null, 1, masterKey);
        PacoteSeal sealChunk2Raw = selarComChunkCrypto(rawChunk2, null, 1, masterKey);

        String chunkId1 = sha256Hex(sealChunk1Raw.ciphertext());
        String chunkId2 = sha256Hex(sealChunk2Raw.ciphertext());

        PacoteSeal sealChunk1 = new PacoteSeal(
                sealChunk1Raw.ciphertext(),
                chunkId1,
                sealChunk1Raw.keyVersion(),
                sealChunk1Raw.salt(),
                sealChunk1Raw.nonce()
        );
        PacoteSeal sealChunk2 = new PacoteSeal(
                sealChunk2Raw.ciphertext(),
                chunkId2,
                sealChunk2Raw.keyVersion(),
                sealChunk2Raw.salt(),
                sealChunk2Raw.nonce()
        );

        String manifestoPlain = "versao=4\n"
                + chunkId1 + ";1;2;" + sealChunk1.ciphertext().length + "\n"
                + chunkId2 + ";3;4;" + sealChunk2.ciphertext().length + "\n";
        PacoteSeal sealManifesto = selarComChunkCrypto(
                manifestoPlain.getBytes(StandardCharsets.UTF_8),
                "manifesto-r1",
                1,
                masterKey
        );
        String msgManifestoValido = "MANIFESTO;4;" + sealManifesto.codificarBase64Pacote();

        byte[] ctManifestoMau = sealManifesto.ciphertext().clone();
        ctManifestoMau[0] ^= 0x7F;
        PacoteSeal sealManifestoMau = new PacoteSeal(
                ctManifestoMau,
                sealManifesto.id(),
                sealManifesto.keyVersion(),
                sealManifesto.salt(),
                sealManifesto.nonce()
        );
        String msgManifestoAdulterado = "MANIFESTO;10;" + sealManifestoMau.codificarBase64Pacote();

        Catalog catalog = criarCatalogoTeste(dirDados.resolve("catalogo.txt"));
        ReplicaRegistry registry = new ReplicaRegistry();
        registarReplicaVivaNoRegistry(registry, "r1", agoraMillis);
        registarReplicaVivaNoRegistry(registry, "r2", agoraMillis);

        AtomicReference<Recovery> recoveryRef = new AtomicReference<>();
        AtomicBoolean inventariosEnviados = new AtomicBoolean(false);

        Recovery recovery = new Recovery(
                catalog,
                registry,
                (destino, mensagem) -> {
                    Recovery rec = recoveryRef.get();
                    if (rec == null) {
                        return;
                    }
                    if ("MANIFESTO?".equals(mensagem)) {
                        rec.processarMensagemManifesto("r2", msgManifestoAdulterado);
                        rec.processarMensagemManifesto("r1", msgManifestoValido);
                    } else if ("INVENTARIO?".equals(mensagem) && inventariosEnviados.compareAndSet(false, true)) {
                        rec.registarInventarioRecebido("r1", "INVENTARIO;r1;" + chunkId1);
                        rec.registarInventarioRecebido("r2", "INVENTARIO;r2;" + chunkId1 + "," + chunkId2);
                    } else if (mensagem.startsWith("FETCH;")) {
                        String[] partes = mensagem.split(";", -1);
                        String pedido = partes[1];
                        String chunkId = partes[2];
                        String replicaDestino = destino.replace("tpf-r-", "");
                        PacoteSeal seal = chunkId1.equals(chunkId) ? sealChunk1 : sealChunk2;
                        String dataMsg = new Wire.Data(
                                replicaDestino,
                                pedido,
                                chunkId,
                                seal.keyVersion(),
                                seal.salt(),
                                seal.nonce(),
                                seal.ciphertext()
                        ).encode();
                        rec.processarMensagemData(replicaDestino, dataMsg);
                    }
                },
                null,
                Clock.fixed(instanteBase, ZoneOffset.UTC),
                200L
        );
        recoveryRef.set(recovery);

        AtomicLong proximoLsnAposReinicio = new AtomicLong(1L);
        Path registosLog = dirDados.resolve("registos.log");

        Recovery.ResultadoRecuperacaoTotal<String> resultado = recovery.recuperarTudo(
                masterKey,
                50L,
                conteudoAberto -> {
                    String texto = new String(conteudoAberto, StandardCharsets.UTF_8);
                    for (String linha : texto.split("\\R")) {
                        if (linha.isBlank() || linha.startsWith("versao=")) {
                            continue;
                        }
                        String[] campos = linha.split(";", -1);
                        catalog.adicionar(
                                campos[0].trim(),
                                Long.parseLong(campos[1].trim()),
                                Long.parseLong(campos[2].trim()),
                                Long.parseLong(campos[3].trim())
                        );
                    }
                },
                List.of(),
                (replicaId, msgInv) -> {
                    String[] partes = msgInv.split(";", -1);
                    Set<String> ids = new java.util.HashSet<>();
                    if (partes.length == 3 && !partes[2].isBlank()) {
                        for (String id : partes[2].split(",", -1)) {
                            ids.add(id.trim());
                        }
                    }
                    registry.atualizarInventario(replicaId, ids);
                },
                Recovery.decifradorPadraoComChaveMestre(masterKey),
                null,
                (registosOrdenados, ultimoLsn) -> {
                    Recovery.escreverFicheiroAtomico(
                            registosLog,
                            (String.join("\n", registosOrdenados)
                                    + (registosOrdenados.isEmpty() ? "" : "\n"))
                                    .getBytes(StandardCharsets.UTF_8)
                    );
                    proximoLsnAposReinicio.set(ultimoLsn + 1L);
                }
        );

        assertTrue(resultado.executada());
        assertEquals("r1", resultado.replicaManifestoEscolhida());
        assertEquals(4L, resultado.versaoManifesto());
        assertEquals(1L, resultado.lsnDe());
        assertEquals(4L, resultado.lsnAte());
        assertEquals(4, resultado.totalRegistos());
        assertEquals(5L, proximoLsnAposReinicio.get());
        assertTrue(Files.isRegularFile(registosLog));

        Catalog.Entrada entrada1 = catalog.listar().stream()
                .filter(e -> e.chunkId().equals(chunkId1))
                .findFirst()
                .orElseThrow();
        Catalog.Entrada entrada2 = catalog.listar().stream()
                .filter(e -> e.chunkId().equals(chunkId2))
                .findFirst()
                .orElseThrow();

        assertTrue(entrada1.replicas().contains("r1"));
        assertTrue(entrada1.replicas().contains("r2"));
        assertFalse(entrada2.replicas().contains("r1"));
        assertTrue(entrada2.replicas().contains("r2"));

        List<String> linhasAposReinicio = new ArrayList<>(Files.readAllLines(registosLog, StandardCharsets.UTF_8));
        long novoLsn = proximoLsnAposReinicio.getAndIncrement();
        assertEquals(5L, novoLsn);
        linhasAposReinicio.add(novoLsn + ";quinto-registo-pos-reinicio");
        Recovery.escreverFicheiroAtomico(
                registosLog,
                (String.join("\n", linhasAposReinicio) + "\n").getBytes(StandardCharsets.UTF_8)
        );

        List<String> finais = Files.readAllLines(registosLog, StandardCharsets.UTF_8);
        assertEquals(5, finais.size());
        assertEquals(5L, Recovery.extrairLsn(finais.get(4), null));
    }
}