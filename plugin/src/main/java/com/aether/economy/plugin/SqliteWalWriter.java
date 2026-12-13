package com.aether.economy.plugin;

import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.plugin.LedgerPersistenceCodec.CoalesceBucket;
import com.aether.economy.plugin.LedgerPersistenceCodec.CoalesceKey;
import com.aether.economy.plugin.LedgerPersistenceCodec.FlushOp;
import com.aether.economy.plugin.LedgerPersistenceCodec.MacroKey;
import com.aether.economy.plugin.LedgerPersistenceCodec.PersistTransfer;
import com.aether.economy.plugin.LedgerPersistenceCodec.PlayerPrefOp;
import com.aether.economy.plugin.LedgerPersistenceCodec.TransactOp;
import com.aether.economy.plugin.LedgerPersistenceCodec.WriteOp;
import org.jetbrains.annotations.Nullable;

import java.math.BigInteger;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Asynchronous single-writer SQLite WAL Group-Commit coordinator for {@link SqliteLedger}.
 * Manages bounded admission backpressure, 20ms group commit batching, transient SQL retry,
 * isolated {@code transact()} dispatch, and deterministic shutdown checkpointing.
 */
final class SqliteWalWriter {

    private static final long GROUP_COMMIT_MS = 20L;
    private static final int MAX_BATCH_SIZE = 4_096;
    private static final long COALESCE_WINDOW_MS = 10_000L;
    private static final int MAX_RETRIES = 5;

    interface CommitHook {
        void onTransfersCommitted(List<PersistTransfer> transfers);
        void runTransact(TransactOp<?> op, Connection writeConnection, Map<MacroKey, BigInteger[]> macroHourlyCache);
        void onWriterClosed();
    }

    private final Logger logger;
    private final CommitHook commitHook;
    private final Connection writeConnection;
    private final SqliteWalBatchPersister persister;

    private final BlockingQueue<WriteOp> writeQueue;
    private final Semaphore slots;
    private final ReentrantReadWriteLock admission = new ReentrantReadWriteLock();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private volatile @Nullable Throwable writerFailure;
    private volatile long completedBatches;
    private @Nullable Thread writerThread;

    SqliteWalWriter(
            String jdbcUrl,
            int capacity,
            Supplier<CurrencyRegistry> registrySupplier,
            Logger logger,
            CommitHook commitHook
    ) throws SQLException {
        this.logger = logger;
        this.commitHook = commitHook;
        this.writeQueue = new LinkedBlockingQueue<>(capacity);
        this.slots = new Semaphore(capacity);

        Connection conn = LedgerSchema.openConnection(jdbcUrl, false);
        SqliteWalBatchPersister batchPersister = null;
        try {
            LedgerSchema.initSchema(conn);
            batchPersister = new SqliteWalBatchPersister(conn, registrySupplier);
        } catch (SQLException ex) {
            LedgerSchema.closeQuietly(batchPersister);
            LedgerSchema.closeQuietly(conn);
            throw ex;
        }
        this.writeConnection = conn;
        this.persister = batchPersister;
    }

    void start() {
        this.writerThread = Thread.ofPlatform()
                .daemon(true)
                .name("AetherEconomy-WAL-Writer")
                .start(() -> {
                    try {
                        writerLoop();
                    } finally {
                        commitHook.onWriterClosed();
                        closeWriteConnections();
                    }
                });
    }

    boolean isClosed() { return closed.get(); }

    boolean accepting() { return !closed.get() && writerFailure == null; }

    boolean isWriteAvailable() { return accepting() && slots.availablePermits() > 0; }

    @Nullable Throwable writerFailure() { return writerFailure; }

    boolean isWriterThread() { return Thread.currentThread() == writerThread; }

    boolean enqueue(WriteOp op) {
        admission.readLock().lock();
        try {
            if (!accepting() || !slots.tryAcquire()) return false;
            writeQueue.add(op);
            return true;
        } finally {
            admission.readLock().unlock();
        }
    }

    boolean tryAdmitTransfer(PersistTransfer write, Runnable publishUnderAdmission) {
        admission.readLock().lock();
        try {
            if (!accepting() || !slots.tryAcquire()) return false;
            publishUnderAdmission.run();
            writeQueue.add(write);
            return true;
        } finally {
            admission.readLock().unlock();
        }
    }

    void persistTransactWrites(List<PersistTransfer> writes, Map<MacroKey, BigInteger[]> macroHourlyCache) throws SQLException {
        Map<CoalesceKey, CoalesceBucket> audit = new HashMap<>();
        SqliteWalBatchPersister.foldAudit(writes, audit);
        persister.persistGroup(writes, List.of(), audit, macroHourlyCache, true);
    }

    void rollbackQuietly() {
        try {
            writeConnection.rollback();
        } catch (SQLException ignored) {
        }
    }

    void close() {
        admission.writeLock().lock();
        try {
            if (!closed.compareAndSet(false, true)) return;
        } finally {
            admission.writeLock().unlock();
        }
        Thread thread = this.writerThread;
        if (thread == null) {
            commitHook.onWriterClosed();
            closeWriteConnections();
            return;
        }
        if (Thread.currentThread() == thread) return;
        long start = System.nanoTime();
        long lastProgress = start;
        long observed = completedBatches;
        try {
            while (thread.isAlive()) {
                thread.join(250);
                long now = System.nanoTime();
                if (observed != completedBatches) {
                    observed = completedBatches;
                    lastProgress = now;
                }
                if (now - lastProgress >= TimeUnit.SECONDS.toNanos(10)
                        || now - start >= TimeUnit.SECONDS.toNanos(60)) break;
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted during ledger drain", interrupted);
        }
        if (thread.isAlive()) {
            throw new IllegalStateException("Ledger drain timed out with " + writeQueue.size() + " queued operations");
        }
    }

    void closeWriteConnections() {
        LedgerSchema.closeQuietly(persister);
        LedgerSchema.closeQuietly(writeConnection);
    }

    private void writerLoop() {
        List<WriteOp> batch = new ArrayList<>(512);
        Map<CoalesceKey, CoalesceBucket> coalesceMap = new HashMap<>();
        Map<MacroKey, BigInteger[]> macroHourlyCache = new HashMap<>();
        long lastCoalesceFlushMs = System.currentTimeMillis();

        while (!closed.get() || !writeQueue.isEmpty()) {
            try {
                WriteOp first = writeQueue.poll(GROUP_COMMIT_MS, TimeUnit.MILLISECONDS);
                long now = System.currentTimeMillis();
                if (first == null) {
                    if (!coalesceMap.isEmpty() && (now - lastCoalesceFlushMs) >= COALESCE_WINDOW_MS) {
                        persister.persistGroup(List.of(), List.of(), coalesceMap, macroHourlyCache, true);
                        lastCoalesceFlushMs = now;
                    }
                    continue;
                }
                batch.clear();
                batch.add(first);
                if (first instanceof PersistTransfer pt && pt.durableFuture() == null) {
                    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(GROUP_COMMIT_MS);
                    while (batch.size() < MAX_BATCH_SIZE) {
                        long rem = deadline - System.nanoTime();
                        if (rem <= 0L) break;
                        WriteOp next = writeQueue.poll(rem, TimeUnit.NANOSECONDS);
                        if (next == null) break;
                        batch.add(next);
                        if (!(next instanceof PersistTransfer nextPt) || nextPt.durableFuture() != null) break;
                    }
                } else {
                    writeQueue.drainTo(batch, MAX_BATCH_SIZE - 1);
                }

                slots.release(batch.size());
                boolean forceCoalesce = closed.get() || (now - lastCoalesceFlushMs) >= COALESCE_WINDOW_MS;
                for (WriteOp op : batch) {
                    if (op instanceof FlushOp || op instanceof TransactOp<?>) {
                        forceCoalesce = true;
                        break;
                    }
                }
                try {
                    if (writerFailure != null) throw new IllegalStateException("Writer failed", writerFailure);
                    processBatchWithRetry(batch, coalesceMap, macroHourlyCache, forceCoalesce);
                    completedBatches++;
                } catch (Throwable failure) {
                    if (writerFailure == null) {
                        writerFailure = failure;
                        logger.log(Level.SEVERE, "WAL persistence failed, rejecting further writes", failure);
                    }
                    for (WriteOp op : batch) {
                        switch (op) {
                            case PersistTransfer pt -> {
                                if (pt.durableFuture() != null) pt.durableFuture().completeExceptionally(writerFailure);
                            }
                            case TransactOp<?> tx -> tx.future().completeExceptionally(writerFailure);
                            case FlushOp flush -> flush.done().completeExceptionally(writerFailure);
                            case PlayerPrefOp ignored -> {}
                        }
                    }
                }
                if (forceCoalesce) lastCoalesceFlushMs = System.currentTimeMillis();
            } catch (InterruptedException ie) {
                if (closed.get()) break;
            } catch (Throwable unexpected) {
                logger.log(Level.SEVERE, "Unexpected error in AetherEconomy WAL writer loop", unexpected);
            }
        }

        try {
            if (!coalesceMap.isEmpty()) {
                persister.persistGroup(List.of(), List.of(), coalesceMap, macroHourlyCache, true);
            }
            writeConnection.setAutoCommit(true);
            try (var st = writeConnection.createStatement()) {
                st.execute("PRAGMA wal_checkpoint(TRUNCATE)");
                st.execute("PRAGMA optimize");
            }
        } catch (SQLException ex) {
            logger.log(Level.WARNING, "Failed final WAL checkpoint on shutdown", ex);
        }
    }

    private void processBatchWithRetry(
            List<WriteOp> batch,
            Map<CoalesceKey, CoalesceBucket> coalesceMap,
            Map<MacroKey, BigInteger[]> macroHourlyCache,
            boolean flushCoalesce
    ) {
        List<PersistTransfer> transfers = new ArrayList<>();
        List<PlayerPrefOp> prefs = new ArrayList<>();
        List<FlushOp> flushes = new ArrayList<>();
        List<TransactOp<?>> transacts = new ArrayList<>();

        for (WriteOp op : batch) {
            switch (op) {
                case PersistTransfer pt -> transfers.add(pt);
                case PlayerPrefOp po -> prefs.add(po);
                case FlushOp fo -> flushes.add(fo);
                case TransactOp<?> to -> transacts.add(to);
            }
        }

        SqliteWalBatchPersister.foldAudit(transfers, coalesceMap);

        if (!transfers.isEmpty() || !prefs.isEmpty() || (flushCoalesce && !coalesceMap.isEmpty())) {
            SQLException lastErr = null;
            boolean ok = false;
            for (int attempt = 0; attempt <= MAX_RETRIES; attempt++) {
                try {
                    persister.persistGroup(transfers, prefs, coalesceMap, macroHourlyCache, flushCoalesce);
                    ok = true;
                    break;
                } catch (SQLException ex) {
                    lastErr = ex;
                    rollbackQuietly();
                    if (attempt < MAX_RETRIES) sleepBackoff(attempt);
                }
            }
            if (ok) {
                commitHook.onTransfersCommitted(transfers);
                for (PersistTransfer pt : transfers) {
                    if (pt.durableFuture() != null) pt.durableFuture().complete(pt.receipt());
                }
            } else {
                throw new IllegalStateException("WAL retries exhausted", lastErr);
            }
        }

        for (TransactOp<?> to : transacts) {
            commitHook.runTransact(to, writeConnection, macroHourlyCache);
        }
        for (FlushOp fo : flushes) {
            fo.done().complete(null);
        }
    }

    private static void sleepBackoff(int attempt) {
        try {
            Thread.sleep(25L << Math.min(attempt, 5));
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }
}
