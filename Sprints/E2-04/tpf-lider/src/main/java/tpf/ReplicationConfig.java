package tpf;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Fonte única de verdade mutável para o fator de replicação R.
 * Thread-safe, versionada, para permitir /config r em runtime.
 */
public final class ReplicationConfig {

    private volatile int r;
    private final AtomicLong versao = new AtomicLong();

    public ReplicationConfig(int rInicial) {
        if (rInicial < 1) {
            throw new IllegalArgumentException("R deve ser positivo.");
        }
        this.r = rInicial;
    }

    public int r() {
        return r;
    }

    public long versao() {
        return versao.get();
    }

    /** Snapshot coerente (r, versao) para uso dentro de um ciclo. */
    public Snapshot snapshot() {
        return new Snapshot(r, versao.get());
    }

    /** Altera R e incrementa a versão. Devolve true se mudou. */
    public synchronized boolean alterar(int novoR) {
        if (novoR < 1) {
            throw new IllegalArgumentException("R deve ser positivo.");
        }
        if (novoR == r) {
            return false;
        }
        r = novoR;
        versao.incrementAndGet();
        return true;
    }

    public int maioria() {
        return r / 2 + 1;
    }

    public int acksNecessarios(int wMin) {
        return Math.max(wMin, maioria());
    }

    public record Snapshot(int r, long versao) {}
}