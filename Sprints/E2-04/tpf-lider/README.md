# E2-04 — Replication Maintenance, Manifest and Recovery

## 1. Overview

This sprint extends the E2-03 distributed replication system with maintenance and recovery.

The leader continues to coordinate replica registration, authentication, heartbeat monitoring, chunk placement, replication acknowledgements, and catalog management. It also reconciles the replication factor, verifies chunk possession, publishes encrypted catalog manifests, and recovers data from replicas.

Replicas connect to the leader through a WebSocket-based PubSubHub, authenticate using Ed25519 challenge-response, receive encrypted chunks, persist them locally, and report their storage status.

The main objectives are:

- Register and authenticate replicas securely.
- Monitor replica availability and storage capacity.
- Distribute encrypted chunks across multiple replicas.
- Track replication acknowledgements.
- Determine chunk durability based on the configured replication policy.
- Maintain replica inventory and storage information.
- Repair under-replicated chunks and remove excess replicas.
- Verify possession of encrypted chunk bytes.
- Publish and recover versioned encrypted manifests.
- Recover a catalog and log interval without reading replica-unknown leader state.

## 2. Architecture

The system is divided into two Maven modules.

### 2.1. Leader — `tpf-lider`

The leader is responsible for coordinating the distributed system.

Its main responsibilities include:

- Managing replica registration and authentication.
- Maintaining replica availability and heartbeat information.
- Monitoring storage usage and quotas.
- Selecting replicas for chunk placement.
- Reserving storage capacity before sending chunks.
- Publishing STORE messages.
- Processing replica acknowledgements.
- Maintaining the chunk replication catalog.
- Exposing administrative commands, including `/estado`, `/replica-token`, and `/replica-remover`.

Main components:

| Component | Responsibility |
|---|---|
| `LeaderBot` | Main integration point for leader functionality |
| `PubSubHub` | WebSocket server and publish/subscribe communication |
| `ReplicaRegistry` | Replica status, quotas, reservations, and inventory |
| `HeartbeatService` | Heartbeat processing and replica state monitoring |
| `ReplicationCoordinator` | Replica selection, STORE distribution, ACK processing, and replication coordination |
| `Catalog` | Chunk metadata and replication state |
| `Wire` | Protocol constants and configuration |
| `CommandHandler` | Administrative command processing |

### 2.2. Replica — `tpf-replica`

Each replica runs as an independent Java process.

Its main responsibilities include:

- Maintaining a persistent cryptographic identity.
- Connecting and authenticating with the leader.
- Subscribing to the appropriate PubSubHub topics.
- Receiving and validating STORE messages.
- Persisting encrypted chunks and their metadata.
- Sending ACK messages after successful storage.
- Periodically reporting storage usage.
- Publishing its local chunk inventory.
- Reconnecting after connection failures.

Main components:

| Component | Responsibility |
|---|---|
| `ReplicaClient` | Replica entry point and reconnection management |
| `ReplicaConnection` | WebSocket communication and protocol handling |
| `ReplicaIdentity` | Ed25519 identity and challenge signing |
| `ReplicaStorage` | Chunk validation, quota enforcement, and persistence |
| `HeartbeatPublisher` | Periodic heartbeat publication |
| `ReplicaEventLogger` | Persistent replica event logging |

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Java 17 | Main implementation language |
| Maven | Dependency and build management |
| Java-WebSocket 1.6.0 | WebSocket communication |
| JUnit 5 | Unit testing |
| Ed25519 | Replica authentication and challenge signing |
| SHA-256 | Chunk content identification and integrity validation |
| Base64 | Binary data and cryptographic material encoding |

## 4. Communication Architecture

The PubSubHub provides publish/subscribe communication between the leader and authenticated replicas.

The system uses three main topics:

| Topic | Direction | Purpose |
|---|---|---|
| `tpf-r-<replicaId>` | Leader → Replica | Replica-specific STORE messages |
| `tpf-ctl` | Leader → All replicas | Control messages |
| `tpf-lider` | Replica → Leader | Heartbeats, ACKs, and inventory updates |

Only authenticated replicas are allowed to publish messages to the leader.

## 5. Authentication Protocol

Replica authentication uses a one-time registration token and Ed25519 challenge-response.

The authentication process follows these steps:

1. A replica obtains a registration token from the leader.
2. The replica establishes a WebSocket connection.
3. The replica sends its identity, public key, and registration token when registering for the first time.
4. The leader issues a cryptographic challenge.
5. The replica signs the challenge using its private key.
6. The replica sends the signed proof to the leader.
7. The leader validates the proof using the registered public key.
8. The leader confirms successful authentication.
9. The replica subscribes to its assigned topics and publishes its inventory.

After successful registration, the replica persists its registration state and reuses its cryptographic identity on subsequent connections.

## 6. Wire Protocol

Messages use semicolon-separated fields.

### 6.1. Authentication

| Message | Format | Description |
|---|---|---|
| OLA | `OLA;<id>` | Existing replica connection |
| OLA | `OLA;<id>;<publicKey>;<token>` | Initial replica registration |
| DESAFIO | `DESAFIO;<nonce>` | Leader challenge |
| PROVA | `PROVA;<id>;<signature>` | Signed challenge response |
| PROVA_VALIDA | `PROVA_VALIDA;<id>` | Successful authentication confirmation |

### 6.2. Subscription and publication

| Message | Format | Description |
|---|---|---|
| SUB | `SUB;<topic>` | Subscribe to a topic |
| SUB_OK | `SUB_OK;<topic>` | Subscription confirmation |
| PUB | `PUB;<topic>;<payload>` | Publish a message |
| MSG | `MSG;<topic>;<payload>` | Published message delivered to a subscriber |

### 6.3. Storage and replication

**STORE**

```text
STORE;<chunkId>;<size>;<keyVersion>;<salt>;<nonce>;<ciphertextBase64>
```

The leader sends encrypted chunk data and its associated metadata to a selected replica.

The replica validates the message, checks the ciphertext size and SHA-256 identifier, enforces its storage quota, and persists the chunk.

**ACK**

```text
ACK;<replicaId>;<chunkId>;<sha256>
```

An ACK confirms successful chunk storage.

The leader validates the replica identity, pending replication operation, and chunk hash before accepting the acknowledgement.

### 6.4. Heartbeat

```text
HB;<replicaId>;<usedBytes>;<quotaBytes>
```

Replicas periodically report their current storage usage and configured quota.

### 6.5. Inventory

```text
INVENTARIO;<replicaId>;<chunkId1>,<chunkId2>,...
```

After authentication, a replica publishes its local chunk inventory to the leader.

## 7. Replication Workflow

The replication process follows these stages:

1. The leader detects that a chunk has been sealed.
2. The replication coordinator identifies eligible replicas.
3. Replica selection considers available storage capacity and the configured weighted placement strategy.
4. Storage capacity is reserved before sending STORE messages.
5. The leader publishes STORE messages to the selected replicas.
6. Replicas validate and persist the encrypted chunks.
7. Replicas send ACK messages after successful persistence.
8. The leader validates each ACK and updates the replication catalog.
9. Reservations are confirmed or released according to the replication result.

### 7.1. Replication Configuration

The principal replication parameters include:

| Parameter | Value | Description |
|---|---:|---|
| `R` | 3 | Target replication factor |
| `W_MIN` | 2 | Minimum acknowledgement threshold |
| ACK timeout | 4000 ms | Maximum wait for acknowledgements |
| Maximum rounds | 3 | Maximum replication attempts |
| Heartbeat period | 2000 ms | Replica heartbeat interval |
| Suspect threshold | 6000 ms | Heartbeat suspicion threshold |
| Dead threshold | 10000 ms | Heartbeat failure threshold |
| Reconciliation period | 5000 ms | Interval between catalog maintenance rounds |
| Manifest publication period | 10000 ms | Interval between periodic catalog-manifest publications |
| Manifest collection wait | 10000 ms | Maximum wait for manifests during total recovery |
| Repairs per round | 20 | Maximum chunks repaired in each reconciliation round |
| Possession challenges per chunk | 8 | Precomputed random possession challenges |
| Possession challenge bytes | 1024 | Maximum bytes read for each possession challenge |

The 10-second manifest period balances prompt catalog propagation with a low publication frequency. Catalog changes can still trigger manifest publication independently.

The durability threshold is calculated as:

```text
requiredACKs = max(W_MIN, majority(R))
```

With the default configuration, at least two valid acknowledgements are required for a chunk to become durable.

Chunks that do not reach the durability threshold remain in the sealed or under-replicated state, according to the catalog state model.

## 8. Storage and Security

### 8.1. Replica Storage

Replicas store encrypted chunk data and associated metadata.

The local storage structure is organized by replica identity:

```text
dados-replica/
└── <replicaId>/
    ├── public.key
    ├── private.key
    ├── registered.flag
    ├── eventos-<replicaId>.txt
    └── chunks/
        ├── <chunkId>.bin
        └── <chunkId>.hdr
```

The `.bin` file contains encrypted chunk data.

The `.hdr` file contains the associated metadata:

```text
<keyVersion>;<salt>;<nonce>
```

The replica enforces its configured storage quota and validates chunk identifiers using SHA-256.

Replicas do not require the leader's master encryption key or plaintext records.

### 8.2. Cryptographic Identity

Each replica maintains a persistent Ed25519 key pair.

The private key is used to sign authentication challenges, while the public key is used by the leader to verify the replica's identity.

Registration tokens are used during initial registration and are not required for subsequent authenticated connections.

### 8.3. Replica Events

Replica events are persisted in:

```text
eventos-<replicaId>.txt
```

The event categories include:

| Event | Description |
|---|---|
| `LIGADO` | Successful authentication |
| `DESLIGADO` | Connection termination |
| `RELIGAR <ms>` | Reconnection attempt and delay |
| `STORE <chunkId>` | Successful chunk storage |
| `QUOTA` | Storage quota rejection |
| `ERRO` | Error during communication or processing |

## 9. Execution Guide

The project contains two independent Maven modules:

```text
E2-04/
├── tpf-lider/
└── tpf-replica/
```

### 9.1. Build and Test

Run the Maven test lifecycle independently for each module:

```bash
cd tpf-lider
mvn test
```

```bash
cd tpf-replica
mvn test
```

### 9.2. Start the Leader

Start the leader application using its configured main class and the required environment and configuration parameters.

The leader starts the PubSubHub WebSocket server and initializes the replica registry and replication coordinator.

The default WebSocket port is `8765`.

### 9.3. Start Replicas

The replica Maven configuration uses:

```text
tpf.replica.ReplicaClient
```

The application accepts the following arguments:

```text
ReplicaClient <id> <url> <quotaBytes> [token]
```

Example:

```bash
mvn exec:java -Dexec.args="replica-01 ws://localhost:8765 8388608 <registration-token>"
```

Start additional replicas in separate processes, using unique identifiers and their respective registration tokens:

```bash
mvn exec:java -Dexec.args="replica-02 ws://localhost:8765 8388608 <registration-token>"
```

```bash
mvn exec:java -Dexec.args="replica-03 ws://localhost:8765 8388608 <registration-token>"
```

Each replica maintains its own identity, registration state, event log, and chunk storage directory.

## 10. Monitoring and Administration

The leader exposes administrative commands for managing the replication system.

| Command | Purpose |
|---|---|
| `/estado` | Display replica status and replication information |
| `/replica-token` | Generate a registration token |
| `/replica-remover <id>` | Remove and revoke a registered replica |

The `/estado` command provides information about registered replicas, their availability, storage usage, and chunk replication state.

## 11. Concurrency and Synchronization

The leader has several concurrent execution contexts that access replica state, the catalog, and persisted files:

- **Periodic maintenance:** `LeaderBot` schedules reconciliation every `RECONCILIACAO_MS`. It repairs under-replicated chunks, removes excess copies, and runs possession checks. Reconciliation is also triggered after a replica returns and after `/config r`.
- **Hub message processing:** WebSocket callbacks process heartbeats, inventory updates, possession responses, and ACKs. `LeaderBot` routes these to `HeartbeatService`, `ReplicaRegistry`, `ReplicationCoordinator`, or `Recovery`.
- **Sealing:** `ArquivoLider` seals when the open chunk reaches `CHUNK_MAX_BYTES` or the sealing timer expires. It encrypts the records, writes the chunk files, then adds the chunk to `Catalog`.
- **Recovery:** `/recuperar` and total recovery process replica responses while hub callbacks may be updating related state.
- **Timeouts and commands:** the coordinator schedules ACK timeouts; administrative commands can change `R` while maintenance is running.

### 11.1. Shared State and Protection

| Shared structure | Concurrent access | Protection and guarantees |
|---|---|---|
| `Catalog` chunk map | Sealing and ACKs write; maintenance and recovery read or update | Public operations are synchronized. `Entrada` is immutable and copies its replica set; `listar()` returns a separate list. Catalog persistence uses an atomic file replacement, and failed updates are rolled back in memory. |
| `ReplicaRegistry` | Heartbeats, inventory, ACKs, and maintenance | Public state-changing and read operations are synchronized. Internal replica state is not exposed; callers receive immutable snapshots. |
| Pending replication state | ACK callbacks, scheduled timeouts, maintenance | The map is a `ConcurrentHashMap`; operations on one chunk's pending state synchronize on that chunk's `ChunkReplication`. |
| `ReplicationConfig` | `/config r`, catalog, and maintenance | `r` is volatile, the version is an `AtomicLong`, and `alterar()` is synchronized. Readers get thread-safe individual values; a snapshot does not lock the entire system. |
| Leader log and sealing buffer | Commands append records; the sealing timer and shutdown can seal | `ArquivoLider.registar()` and sealing operations are synchronized. Log writes use `FileChannel` and `force(true)`. |
| Sealed chunk files (`.bin`/`.hdr`) | Sealing writes; the coordinator reads for replication | The leader writes each file using `AtomicFileWriter` before adding the chunk to the catalog or notifying the coordinator. |
| Replica chunk files and quota accounting | Replica message handling and storage operations | `ReplicaStorage` storage methods are synchronized. Chunk files are written to temporary files and moved atomically. |
| `desafios.txt` | Sealing creates challenges; possession handling consumes them | A dedicated `challengesLock` protects the read/update sequence, and writes use `AtomicFileWriter`. |
| Recovery request state | Hub callbacks deliver responses; recovery commands await them | Pending requests use `ConcurrentHashMap`; collected manifest and inventory responses use synchronized lists; the inventory-collection flag is volatile. |

### 11.2. ACK and Reconciliation: Catalog Consistency

The critical requirement is that maintenance must not observe the catalog's in-memory map halfway through an ACK update.

1. `ReplicationCoordinator.processarMensagem()` validates the ACK and synchronizes on the pending state for that chunk. It updates the replica registry and then calls `Catalog.confirmar()`.
2. `Catalog.confirmar()` is synchronized. It updates the chunk entry and persists the catalog atomically while holding the catalog monitor. If persistence fails, it restores the prior entry before returning the error.
3. Maintenance reads through synchronized catalog methods such as `listar()` and `obter()`. Those calls wait for `confirmar()` to finish and receive complete immutable entries, not the mutable map.

Therefore a catalog read sees either the state before `confirmar()` or the state after it; it cannot iterate the catalog map during the update. The coordinator does not make the registry and catalog a single cross-object transaction: the registry may be updated shortly before the catalog. Maintenance therefore uses a catalog snapshot and may make a decision from a briefly stale view; subsequent reconciliation converges it. The atomic file replacement protects the on-disk catalog from partial writes, while the synchronized methods protect the in-memory map.

The ACK path holds the per-chunk replication-state monitor while calling synchronized registry and catalog methods. Reconciliation obtains a catalog snapshot and then queries the registry; it does not hold the catalog monitor while querying the registry. This avoids a reverse nested lock order between the catalog and registry in these paths.

## 12. Testing and Validation

The project should be validated through both unit tests and multi-process integration experiments.

Relevant validation scenarios include:

- Initial replica registration and authentication.
- Rejection of invalid, expired, or reused registration tokens.
- Rejection of invalid cryptographic proofs.
- Heartbeat publication and replica failure detection.
- STORE delivery and encrypted chunk persistence.
- SHA-256 validation and invalid ACK rejection.
- Durability after the required number of acknowledgements.
- Storage quota enforcement.
- Replica disconnection and reconnection.
- Inventory publication and catalog consistency.
- Leader and replica restart behavior.
- Placement distribution under different replica quotas and weighting parameters.

Test results and experimental evidence should be recorded separately from implementation descriptions.

## 13. Current Validation Status

The leader module has a unit test suite with 57 passing tests in the latest recorded execution.

The replica module has been exercised through authentication, WebSocket communication, heartbeat publication, storage, and event logging.

Further integration and acceptance testing is required before claiming that every sprint requirement has been validated.

---

**Sprint:** E2-04  
**Project:** SD-2026-2027  
**Modules:** `tpf-lider`, `tpf-replica`  
**Language:** Java 17