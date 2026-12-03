
package tpf;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class ReplicaRegistryTest {

    @Test
    void heartbeatChangesReplicaToAlive() {
        ReplicaRegistry registry = new ReplicaRegistry();

        ReplicaRegistry.EstadoReplica transition =
                registry.onHeartbeat("replica-1", 100, 1_000_000, 1000);

        assertNull(transition);

        var replica = registry.obterReplica("replica-1");

        assertNotNull(replica);
        assertEquals(100, replica.usados());
        assertEquals(1_000_000, replica.quota());
        assertEquals(
                HeartbeatMonitor.Estado.VIVA,
                replica.estado()
        );

        assertEquals(100, replica.usados());
        assertEquals(1_000_000, replica.quota());
        assertEquals(HeartbeatMonitor.Estado.VIVA, replica.estado());
    }

    @Test
    void heartbeatTransitionsToSuspectAndDead() {
        ReplicaRegistry registry = new ReplicaRegistry();

        registry.onHeartbeat("replica-1", 0, 1_000_000, 1000);

        assertTrue(registry.atualizarEstados(6999).isEmpty());

        var suspect = registry.atualizarEstados(7000);

        assertEquals(1, suspect.size());
        assertEquals(HeartbeatMonitor.Estado.SUSPEITA, suspect.get(0).atual());

        var dead = registry.atualizarEstados(11000);

        assertEquals(1, dead.size());
        assertEquals(HeartbeatMonitor.Estado.MORTA, dead.get(0).atual());
    }

    @Test
    void heartbeatRestoresDeadReplica() {
        ReplicaRegistry registry = new ReplicaRegistry();

        registry.onHeartbeat("replica-1", 0, 1_000_000, 1000);
        registry.atualizarEstados(11000);

        var transition =
                registry.onHeartbeat("replica-1", 0, 1_000_000, 12000);

        assertNotNull(transition);
        assertEquals(HeartbeatMonitor.Estado.MORTA, transition.anterior());
        assertEquals(HeartbeatMonitor.Estado.VIVA, transition.atual());
    }

    @Test
    void reserveAndChooseReservesCapacity() {
        ReplicaRegistry registry = new ReplicaRegistry();

        registry.onHeartbeat("replica-1", 0, 1_000_000, 1000);

        List<ReplicaRegistry.ReplicaSnapshot> chosen =
                registry.reserveAndChoose(
                        "chunk-1",
                        100_000,
                        1,
                        Set.of()
                );

        assertEquals(1, chosen.size());

        var replica = registry.obterReplica("replica-1");

        assertEquals(100_000, replica.reservados());
        assertEquals(900_000, replica.livre());
    }

    @Test
    void confirmReservationMovesBytesToUsed() {
        ReplicaRegistry registry = new ReplicaRegistry();

        registry.onHeartbeat("replica-1", 0, 1_000_000, 1000);
        registry.reserveAndChoose("chunk-1", 100_000, 1, Set.of());

        registry.confirmarReserva("replica-1", 100_000);

        var replica = registry.obterReplica("replica-1");

        assertEquals(0, replica.reservados());
        assertEquals(0, replica.usados());
        assertEquals(100_000, replica.confirmadosPendentes());
        assertEquals(900_000, replica.livre());
    }

    @Test
    void releaseReservationRestoresFreeCapacity() {
        ReplicaRegistry registry = new ReplicaRegistry();

        registry.onHeartbeat("replica-1", 0, 1_000_000, 1000);
        registry.reserveAndChoose("chunk-1", 100_000, 1, Set.of());

        registry.libertar("replica-1", 100_000);

        var replica = registry.obterReplica("replica-1");

        assertEquals(0, replica.reservados());
        assertEquals(1_000_000, replica.livre());
    }

    @Test
    void placementDoesNotChooseExcludedReplicas() {
        ReplicaRegistry registry = new ReplicaRegistry();

        registry.onHeartbeat("replica-1", 0, 1_000_000, 1000);
        registry.onHeartbeat("replica-2", 0, 1_000_000, 1000);

        var chosen = registry.reserveAndChoose(
                "chunk-1",
                100_000,
                2,
                Set.of("replica-1")
        );

        assertEquals(1, chosen.size());
        assertEquals("replica-2", chosen.get(0).id());
    }

    @Test
    void rejectsInvalidHeartbeatCapacity() {
        ReplicaRegistry registry = new ReplicaRegistry();

        assertThrows(
                IllegalArgumentException.class,
                () -> registry.onHeartbeat(
                        "replica-1", 2_000, 1_000, 1000
                )
        );
    }

    @Test
    void rejectsConfirmationWithoutReservation() {
        ReplicaRegistry registry = new ReplicaRegistry();

        registry.onHeartbeat("replica-1", 0, 1_000_000, 1000);

        assertThrows(
                IllegalStateException.class,
                () -> registry.confirmarReserva("replica-1", 100_000)
        );
    }

    @Test
    void heartbeatReconcilesConfirmedBytes() {
        ReplicaRegistry registry = new ReplicaRegistry();

        registry.onHeartbeat("replica-1", 0, 1_000_000, 1000);

        registry.reserveAndChoose(
                "chunk-1",
                100_000,
                1,
                Set.of()
        );

        registry.confirmarReserva("replica-1", 100_000);

        var antesHeartbeat = registry.obterReplica("replica-1");

        assertEquals(0, antesHeartbeat.usados());
        assertEquals(100_000, antesHeartbeat.confirmadosPendentes());
        assertEquals(900_000, antesHeartbeat.livre());

        registry.onHeartbeat("replica-1", 100_000, 1_000_000, 2000);

        var depoisHeartbeat = registry.obterReplica("replica-1");

        assertEquals(100_000, depoisHeartbeat.usados());
        assertEquals(0, depoisHeartbeat.confirmadosPendentes());
        assertEquals(900_000, depoisHeartbeat.livre());
    }

    @Test
    void heartbeatAntesDoAckMantemCapacidadeConservadora() {
        ReplicaRegistry registry = new ReplicaRegistry();

        registry.onHeartbeat("replica-1", 0, 1_000_000, 1000);

        registry.reserveAndChoose(
                "chunk-1",
                100_000,
                1,
                Set.of()
        );

        // A réplica já persistiu o chunk e comunica o novo espaço.
        registry.onHeartbeat("replica-1", 100_000, 1_000_000, 2000);

        // O ACK chega depois do heartbeat.
        registry.confirmarReserva("replica-1", 100_000);

        var replica = registry.obterReplica("replica-1");

        assertEquals(100_000, replica.usados());
        assertEquals(100_000, replica.confirmadosPendentes());
        assertEquals(800_000, replica.livre());

        // O heartbeat seguinte reconcilia os bytes confirmados.
        registry.onHeartbeat("replica-1", 100_000, 1_000_000, 3000);

        replica = registry.obterReplica("replica-1");

        assertEquals(100_000, replica.usados());
        assertEquals(0, replica.confirmadosPendentes());
        assertEquals(900_000, replica.livre());
    }
}
