# Sprint E2-03 — Líder TPF: hub pub/sub e replicação

O líder (`tpf-lider`) e o hub `PubSubHub` correm no mesmo processo. As réplicas (`tpf-replica`) ligam-se ao hub por WebSocket.

## Execução

```bash
# Líder (DISCORD_TOKEN e DISCORD_GUILD_ID definidos)
cd tpf-lider
mvn -q test
mvn -q compile exec:java

# Réplica (noutro terminal)
cd tpf-replica
mvn -q test
mvn -q compile exec:java
```

Propriedades `-D` (ver `Wire.java`): `tpf.porto` (8765), `tpf.periodoHbMs` (2000), `tpf.suspeitaMs` (6000), `tpf.mortaMs` (10000), `tpf.tokenValidadeMs` (600000), `tpf.r` (3), `tpf.wMin` (2), `tpf.ackTimeoutMs` (4000), `tpf.maxRondas` (3), `tpf.margemBytes` (65536), `tpf.alfa` (1.0), `tpf.backoffMinMs` (1000), `tpf.backoffMaxMs` (30000), além das do E2-02 (`chunkMaxBytes`, `padBytes`, `selagemMs`). O arranque falha se `W_MIN > R`.

## Estrutura

| Módulo | Classe | Função |
| --- | --- | --- |
| lider | `PubSubHub` | Servidor WebSocket, autenticação Ed25519, `SUB`/`PUB`, revogação |
| lider | `ReplicaRegistry`, `HeartbeatMonitor`, `HeartbeatService` | Estado das réplicas (VIVA/SUSPEITA/MORTA), quotas, `reserveAndChoose` atómico |
| lider | `Placement` | Rendezvous hashing ponderado: `livre^ALFA / -ln(u)`, `u` dos 53 bits de SHA-256(`chunkId\|replicaId`) |
| lider | `Catalog` | `catalogo.txt`: `chunkId;lsnDe;lsnAte;tamanho;replicas;estado` |
| lider | `ReplicationCoordinator` | `STORE`, `ACK`, rondas e timeout |
| lider | `CommandHandler`, `LeaderBot` | `/replica-token`, `/replica-remover`, `/estado` |
| replica | `ReplicaIdentity`, `ReplicaConnection`, `ReplicaStorage`, `HeartbeatPublisher` | Chaves, ligação com backoff, armazenamento, `HB` |

## Tópicos e permissões

| Tópico | Quem publica | Quem subscreve |
| --- | --- | --- |
| `tpf-r-<id>` | líder | só a réplica `<id>` |
| `tpf-ctl` | líder | todas as réplicas autenticadas |
| `tpf-lider` | réplicas (`PUB`) | líder, entregue em processo com o id autenticado (sem WebSocket) |

Qualquer outro `SUB`/`PUB`, ou qualquer operação antes de a sessão estar `AUTENTICADA`, regista um evento `ERRO` e fecha a ligação.

## Protocolo

| Mensagem | Sentido | Formato |
| --- | --- | --- |
| `OLA` | réplica → hub | `OLA;<id>;<chavePubB64>;<token>` (1.º registo) ou `OLA;<id>` |
| `DESAFIO` | hub → réplica | `DESAFIO;<nonceB64>` |
| `PROVA` | réplica → hub | `PROVA;<id>;<assinaturaB64>`, assinatura sobre `tpf-registo\|<id>\|<nonceB64>` |
| `PROVA_VALIDA` | hub → réplica | `PROVA_VALIDA;<id>` |
| `SUB` / `SUB_OK` | ambos | `SUB;<topico>` / `SUB_OK;<topico>` |
| `PUB` | réplica → hub | `PUB;tpf-lider;<payload>` (o payload pode conter `;`) |
| `MSG` | hub → réplica | `MSG;<topico>;<mensagem>` |
| `HB` | réplica → líder | `HB;<usados>;<quota>` |
| `STORE` | líder → réplica | `STORE;<chunkId>;<tamanho>;<keyVersion>;<saltB64>;<nonceB64>;<cifradoB64>` |
| `ACK` | réplica → líder | `ACK;<chunkId>;<sha256>` |

`SUB_OK` e `MSG` são formatos próprios deste projeto (a ficha não os define). Em erro, o cliente recebe apenas uma mensagem genérica; o motivo específico fica no evento `ERRO`.

## Autenticação

- Chaves Ed25519; a chave pública vai no primeiro `OLA`, acompanhada de um token de uso único com validade de 10 minutos (`/replica-token`).
- O nonce é novo em cada ligação e é descartado na primeira `PROVA`, o que impede repetições.
- O token só é consumido (de forma atómica) depois de a assinatura ser válida; a identidade é persistida de forma atómica em `dados-lider/replicas.txt` (temporário, `force`, `ATOMIC_MOVE`).
- A revogação (`/replica-remover`) persiste primeiro, depois atualiza o mapa, marca as sessões `REVOGADA`, e só fora do lock limpa subscrições e fecha ligações.

## Concorrência

- Estado da sessão: `AtomicReference<ConnectionState>` (`NOVA → OLA_EM_CURSO → DESAFIADA → PROVA_EM_CURSO → AUTENTICADA`, ou `REVOGADA`).
- `registrationLock` serializa registo, autenticação, revogação e `SUB`. Nunca é mantido ao enviar mensagens nem ao fechar ligações, e não se adquire lock de sessão com ele.
- Limitação conhecida: o callback do líder (`setLeaderMessageHandler`) corre na thread da biblioteca WebSocket, sem executor próprio.

## Persistência e eventos

Dados em `dados-lider/` (não versionado): `registos.log`, `eventos-lider.txt`, `replicas.txt`, `catalogo.txt`, `master.key`, `selados/`. Os eventos têm o formato `instante;tipo;operacao;id;detalhe`. A réplica guarda a sua identidade e chunks em `dados-replica/` (não versionado, contém a chave privada).


