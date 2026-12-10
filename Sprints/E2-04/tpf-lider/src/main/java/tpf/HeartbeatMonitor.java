
package tpf;

public final class HeartbeatMonitor {

    public enum Estado {
        VIVA,
        SUSPEITA,
        MORTA
    }

    public record Transicao(
            Estado anterior,
            Estado atual
    ) {}

    private final long suspeitaMs;
    private final long mortaMs;

    private long ultimoHeartbeat;
    private Estado estado;

    public HeartbeatMonitor() {
        this(Wire.SUSPEITA_MS, Wire.MORTA_MS);
    }

    public HeartbeatMonitor(long suspeitaMs, long mortaMs) {
        if (suspeitaMs <= 0 || mortaMs <= suspeitaMs) {
            throw new IllegalArgumentException(
                    "Intervalos de heartbeat inválidos."
            );
        }

        this.suspeitaMs = suspeitaMs;
        this.mortaMs = mortaMs;
        this.ultimoHeartbeat = -1;
        this.estado = Estado.MORTA;
    }

    public synchronized Transicao onHeartbeat(long agora) {
        if (agora < 0) {
            throw new IllegalArgumentException(
                    "Instante inválido."
            );
        }

        Estado anterior = estado;
        ultimoHeartbeat = agora;
        estado = Estado.VIVA;

        return anterior == estado
                ? null
                : new Transicao(anterior, estado);
    }

    public synchronized Transicao atualizarEstado(long agora) {
        if (agora < 0) {
            throw new IllegalArgumentException(
                    "Instante inválido."
            );
        }

        if (ultimoHeartbeat < 0) {
            return null;
        }

        long decorrido = Math.max(0, agora - ultimoHeartbeat);

        Estado novoEstado;

        if (decorrido >= mortaMs) {
            novoEstado = Estado.MORTA;
        } else if (decorrido >= suspeitaMs) {
            novoEstado = Estado.SUSPEITA;
        } else {
            novoEstado = Estado.VIVA;
        }

        if (novoEstado == estado) {
            return null;
        }

        Estado anterior = estado;
        estado = novoEstado;

        return new Transicao(anterior, novoEstado);
    }

    public synchronized Estado getEstado() {
        return estado;
    }

    public synchronized long getUltimoHeartbeat() {
        return ultimoHeartbeat;
    }
}
