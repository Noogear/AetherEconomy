package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.AccountType;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyError;
import com.aether.economy.ledger.EconomyLedgerService;
import com.aether.economy.ledger.IslandRoutingPolicyProvider;
import com.aether.economy.ledger.LedgerRejected;
import com.aether.economy.ledger.LedgerWork;
import com.aether.economy.ledger.MacroSnapshot;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.ledger.TransferReceipt;
import com.aether.economy.plugin.LedgerPersistenceCodec.AccountState;
import com.aether.economy.plugin.LedgerPersistenceCodec.CachedTx;
import com.aether.economy.plugin.LedgerPersistenceCodec.FlushOp;
import com.aether.economy.plugin.LedgerPersistenceCodec.MacroKey;
import com.aether.economy.plugin.LedgerPersistenceCodec.PersistTransfer;
import com.aether.economy.plugin.LedgerPersistenceCodec.PlayerPrefOp;
import com.aether.economy.plugin.LedgerPersistenceCodec.TransactOp;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.logging.Logger;

/**
 * Single-JVM high-throughput multi-currency ACID hot-memory ledger backed by SQLite WAL Group Commit.
 *
 * <p>Coordinates striped account locks, lock-free {@link VarHandle} balance visibility, dirty offline
 * pinning, idempotency verification, and staged {@link #transact(LedgerWork)} commits while delegating
 * schema setup, metrics windows, read queries, and async WAL group-commit persistence to dedicated
 * package-private collaborators.
 */
public final class SqliteLedger implements EconomyLedgerService, AutoCloseable {

    private static final int LOCK_STRIPES = 256;
    private static final VarHandle BALANCE = MethodHandles.arrayElementVarHandle(long[].class);

    private final Path databasePath;
    private volatile CurrencyRegistry registry;

    private final ReentrantLock[] stripes = new ReentrantLock[LOCK_STRIPES];
    private final ReentrantLock[] txLocks = new ReentrantLock[LOCK_STRIPES];

    /** Resident accounts: online players, active islands, active escrows. */
    private final ConcurrentHashMap<AccountId, AccountState> residentBalances = new ConcurrentHashMap<>();
    /** Bounded LRU cache for cold offline / preloaded player accounts (never unbounded). */
    private final Cache<AccountId, AccountState> offlineCache = Caffeine.newBuilder().maximumSize(20_000).build();
    /** Dirty accounts pinned until their queued WAL batches commit (prevents eviction lost-update). */
    private final ConcurrentHashMap<AccountId, AccountState> pins = new ConcurrentHashMap<>();
    private final Set<UUID> onlinePlayers = ConcurrentHashMap.newKeySet();

    /** Bounded idempotency cache + pending pre-WAL map + lock-free persisted txId Bloom filter. */
    private final Cache<UUID, CachedTx> recentTxs = Caffeine.newBuilder()
            .maximumSize(65_536)
            .expireAfterWrite(Duration.ofMinutes(30))
            .build();
    private final ConcurrentHashMap<UUID, CachedTx> pendingTxs = new ConcurrentHashMap<>();
    private final TxIdBloomFilter persistedTxBloom = new TxIdBloomFilter();

    /** Player name & /pay toggle preferences cached in memory and persisted in SQLite. */
    private final ConcurrentHashMap<UUID, String> playerNames = new ConcurrentHashMap<>();
    private final Set<UUID> payBlockedPlayers = ConcurrentHashMap.newKeySet();

    private final LedgerMetricsWindow metrics;
    private final LedgerQueryHelper queryHelper;
    private final PreparedStatement psReadIdempotency;
    private final SqliteWalWriter walWriter;

    private volatile @Nullable IslandRoutingPolicyProvider routingPolicy;

    public SqliteLedger(Path databasePath, CurrencyRegistry registry, Logger logger) throws IOException, SQLException {
        this(databasePath, registry, logger, 131_072);
    }

    SqliteLedger(Path databasePath, CurrencyRegistry registry, Logger logger, int capacity) throws IOException, SQLException {
        this.databasePath = Objects.requireNonNull(databasePath, "databasePath");
        this.registry = Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(logger, "logger");
        for (int i = 0; i < LOCK_STRIPES; i++) {
            txLocks[i] = new ReentrantLock();
            stripes[i] = new ReentrantLock();
        }
        this.metrics = new LedgerMetricsWindow(registry.size());

        if (databasePath.getParent() != null) {
            Files.createDirectories(databasePath.getParent());
        }
        String jdbcUrl = "jdbc:sqlite:" + databasePath.toAbsolutePath();

        SqliteWalWriter writer = new SqliteWalWriter(jdbcUrl, capacity, this::currencies, logger, new SqliteWalWriter.CommitHook() {
            @Override
            public void onTransfersCommitted(List<PersistTransfer> transfers) {
                committed(transfers);
            }

            @Override
            public void runTransact(TransactOp<?> op, Connection writeConnection, Map<MacroKey, BigInteger[]> macroHourlyCache) {
                runTransactOp(op, writeConnection, macroHourlyCache);
            }

            @Override
            public void onWriterClosed() {
                queryHelper.close(psReadIdempotency);
            }
        });
        LedgerQueryHelper helper = null;
        PreparedStatement readIdem = null;
        try {
            helper = new LedgerQueryHelper(jdbcUrl);
            readIdem = helper.prepareIdempotencyStatement();
            helper.bootstrapCountersAndPrefs(registry, metrics, persistedTxBloom, playerNames, payBlockedPlayers);
        } catch (SQLException ex) {
            if (helper != null) {
                helper.close(readIdem);
            } else {
                LedgerSchema.closeQuietly(readIdem);
            }
            writer.closeWriteConnections();
            throw ex;
        }
        this.queryHelper = helper;
        this.psReadIdempotency = readIdem;
        this.walWriter = writer;
        this.walWriter.start();
    }

    // ------------------------------------------------------------------ lifecycle, reload & player hooks

    /**
     * Atomically hot-reloads mutable currency formatting and limit metadata (displayName, symbol,
     * defaultBalanceMinor, maxBalanceMinor, payable, payTaxPpm, islandBankAllowed, vaultPrimary, expireCron)
     * while rejecting structural changes (currency additions/removals, ordinal shifts, or scale changes).
     */
    void updateCurrencySpecs(CurrencyRegistry updated) {
        Objects.requireNonNull(updated, "updated");
        CurrencyRegistry current = this.registry;
        if (updated.size() != current.size()) {
            throw new IllegalArgumentException("Cannot add or remove currencies during hot reload");
        }
        for (int i = 0; i < current.size(); i++) {
            CurrencySpec oldSpec = current.all().get(i);
            CurrencySpec newSpec = updated.all().get(i);
            if (!oldSpec.id().equals(newSpec.id())) {
                throw new IllegalArgumentException("Currency ordinal/key mismatch for " + oldSpec.id().key());
            }
            if (oldSpec.scale() != newSpec.scale()) {
                throw new IllegalArgumentException("Cannot change scale during hot reload for " + oldSpec.id().key());
            }
        }
        this.registry = updated;
    }

    public void preloadPlayer(UUID uuid, String name) {
        Objects.requireNonNull(uuid, "uuid");
        if (walWriter.isClosed()) return;
        if (name != null && !name.isBlank()) {
            playerNames.put(uuid, name);
        }
        AccountId account = AccountId.player(uuid);
        withAccountLock(account, () -> getOrLoadMutableLocked(account));
    }

    public void onPlayerJoin(UUID uuid, String name) {
        if (walWriter.isClosed()) return;
        if (name != null && !name.isBlank()) playerNames.put(uuid, name);
        AccountId account = AccountId.player(uuid);
        withAccountLock(account, () -> {
            onlinePlayers.add(uuid);
            AccountState state = getOrLoadMutableLocked(account);
            residentBalances.put(account, state);
            offlineCache.invalidate(account);
            return state;
        });
        enqueuePlayerPref(uuid, name, null);
    }

    <T> T withAccountLock(AccountId account, Supplier<T> work) {
        ReentrantLock lock = stripeFor(account);
        lock.lock();
        try {
            return work.get();
        } finally {
            lock.unlock();
        }
    }

    public void onPlayerQuit(UUID uuid) {
        AccountId account = AccountId.player(uuid);
        ReentrantLock lock = stripeFor(account);
        lock.lock();
        try {
            onlinePlayers.remove(uuid);
            AccountState current = residentBalances.remove(account);
            if (current != null) {
                offlineCache.put(account, current);
            }
        } finally {
            lock.unlock();
        }
    }

    public @Nullable String cachedPlayerName(UUID uuid) {
        return playerNames.get(uuid);
    }

    public boolean isPayBlocked(UUID uuid) {
        return payBlockedPlayers.contains(uuid);
    }

    public boolean togglePayBlocked(UUID uuid, String name) {
        return withAccountLock(AccountId.player(uuid), () -> {
            boolean blocked = !payBlockedPlayers.contains(uuid);
            enqueuePlayerPref(uuid, name, blocked);
            if (blocked) payBlockedPlayers.add(uuid);
            else payBlockedPlayers.remove(uuid);
            if (name != null && !name.isBlank()) playerNames.put(uuid, name);
            return blocked;
        });
    }

    // ------------------------------------------------------------------ EconomyLedgerService

    @Override
    public CurrencyRegistry currencies() {
        return registry;
    }

    @Override
    public void registerRoutingPolicy(@Nullable IslandRoutingPolicyProvider provider) {
        this.routingPolicy = provider;
    }

    @Override
    public @Nullable IslandRoutingPolicyProvider routingPolicy() {
        return routingPolicy;
    }

    @Override
    public long balanceMinor(AccountId account, CurrencyId currency) {
        Objects.requireNonNull(account, "account");
        CurrencySpec spec = registry.require(currency);
        if (!LedgerPersistenceCodec.isRealAccount(account.type())) {
            return 0L;
        }
        int ord = spec.id().ordinal();
        AccountState state = residentBalances.get(account);
        if (state == null) state = pins.get(account);
        if (state == null) state = offlineCache.getIfPresent(account);
        if (state == null) state = withAccountLock(account, () -> getOrLoadMutableLocked(account));
        return (long) BALANCE.getVolatile(state.balances, ord);
    }

    /** O(1) exact arbitrary-precision circulating supply (never overflows signed 64-bit). */
    public BigInteger exactCirculatingSupply(CurrencyId currency) {
        CurrencySpec spec = registry.require(currency);
        return metrics.exactCirculatingSupply(spec.id().ordinal());
    }

    @Override
    public TransferReceipt executeAtomic(MultiLegTransfer transfer) {
        return applyInMemory(transfer, null, null);
    }

    @Override
    public CompletionStage<TransferReceipt> submit(MultiLegTransfer transfer) {
        CompletableFuture<TransferReceipt> durable = new CompletableFuture<>();
        TransferReceipt immediate = applyInMemory(transfer, durable, null);
        if (!immediate.success() || durable.isDone()) {
            durable.complete(immediate);
        }
        return durable;
    }

    @Override
    public <T> CompletionStage<T> transact(LedgerWork<T> work) {
        Objects.requireNonNull(work, "work");
        if (walWriter.isClosed()) {
            return CompletableFuture.failedFuture(new IllegalStateException("Ledger is closed"));
        }
        CompletableFuture<T> future = new CompletableFuture<>();
        if (!walWriter.enqueue(new TransactOp<>(work, future))) {
            future.completeExceptionally(new IllegalStateException("Ledger unavailable", walWriter.writerFailure()));
        }
        return future;
    }

    @Override
    public MacroSnapshot macroSnapshot(CurrencyId currency) {
        CurrencySpec spec = registry.require(currency);
        return metrics.macroSnapshot(spec.id());
    }

    MacroSnapshot macroSnapshotAtHour(CurrencyId currency, long hour) {
        CurrencySpec spec = registry.require(currency);
        return metrics.macroSnapshotAtHour(spec.id(), hour);
    }

    /** Flushes all pending WAL writes synchronously; useful for graceful shutdown or tests. */
    public CompletableFuture<Void> flush() {
        CompletableFuture<Void> done = new CompletableFuture<>();
        if (!walWriter.enqueue(new FlushOp(done))) {
            done.completeExceptionally(new IllegalStateException("Ledger unavailable", walWriter.writerFailure()));
        }
        return done;
    }

    public boolean isWriteAvailable() {
        return walWriter.isWriteAvailable();
    }

    public Path databasePath() {
        return databasePath;
    }

    @Override
    public void close() {
        walWriter.close();
    }

    // ------------------------------------------------------------------ core atomic execution

    private TransferReceipt applyInMemory(MultiLegTransfer transfer,
                                          @Nullable CompletableFuture<TransferReceipt> durableFuture,
                                          @Nullable Transaction stage) {
        Objects.requireNonNull(transfer, "transfer");
        if (stage == null && !walWriter.accepting()) {
            return TransferReceipt.rejected(transfer.txId(), EconomyError.STORAGE_UNAVAILABLE);
        }

        CurrencyRegistry currentRegistry = this.registry;
        LedgerTransferPlanner.PrecheckResult precheck = LedgerTransferPlanner.precheck(transfer, currentRegistry);
        if (precheck.error() != null) {
            return TransferReceipt.rejected(transfer.txId(), precheck.error());
        }
        TreeSet<AccountId> uniqueRealAccounts = precheck.realAccounts();

        // 2. Idempotency check (fast memory cache + cold DB check)
        int fp = LedgerPersistenceCodec.fingerprint(transfer);
        int[] lockIndices = sortedUniqueStripes(uniqueRealAccounts);
        ReentrantLock txLock = txLocks[transfer.txId().hashCode() & (LOCK_STRIPES - 1)];
        if (stage == null) {
            for (int index : lockIndices) stripes[index].lock();
            txLock.lock();
        } else {
            for (int index : lockIndices) stage.hold(stripes[index]);
            stage.hold(txLock);
        }
        try {
            CachedTx lockedCached = stage == null ? null : stage.receipts.get(transfer.txId());
            CachedTx pending = pendingTxs.get(transfer.txId());
            if (lockedCached == null) lockedCached = pending;
            if (lockedCached == null) lockedCached = recentTxs.getIfPresent(transfer.txId());
            if (lockedCached == null && persistedTxBloom.mightContain(transfer.txId())) {
                lockedCached = queryHelper.lookupPersistedTx(transfer.txId(), psReadIdempotency);
                if (lockedCached != null) {
                    recentTxs.put(transfer.txId(), lockedCached);
                }
            }
            if (lockedCached != null) {
                TransferReceipt res = lockedCached.fingerprint() == fp
                        ? lockedCached.receipt()
                        : TransferReceipt.rejected(transfer.txId(), EconomyError.TRANSACTION_ID_CONFLICT);
                if (res.success() && pending != null) {
                    if (stage != null) throw new IllegalStateException("Transaction pending WAL commit");
                    if (durableFuture != null) {
                        flush().whenComplete((ignored, failure) -> {
                            if (failure == null) durableFuture.complete(res);
                            else durableFuture.completeExceptionally(failure);
                        });
                    }
                } else if (durableFuture != null) {
                    durableFuture.complete(res);
                }
                return res;
            }

            // 3. Load live balances for all involved real accounts & simulate legs
            Map<AccountId, AccountState> liveMap = new LinkedHashMap<>(uniqueRealAccounts.size() * 2);
            for (AccountId acc : uniqueRealAccounts) {
                liveMap.put(acc, stage == null ? getOrLoadMutableLocked(acc) : stage.account(acc));
            }
            LedgerTransferPlanner.EvaluationResult eval =
                    LedgerTransferPlanner.evaluate(transfer, currentRegistry, liveMap, durableFuture);
            if (eval.error() != null) {
                return TransferReceipt.rejected(transfer.txId(), eval.error());
            }

            PersistTransfer write = eval.write();
            TransferReceipt receipt = write.receipt();
            CachedTx cached = new CachedTx(fp, receipt);
            if (stage != null) {
                stage.writes.add(write);
                stage.receipts.put(transfer.txId(), cached);
                write.updatedRealAccounts().forEach((id, dirty) -> stage.working.put(id,
                        new AccountState(dirty.balances, 0L, null)));
            } else {
                boolean admitted = walWriter.tryAdmitTransfer(write, () -> {
                    write.updatedRealAccounts().forEach((id, dirty) -> {
                        AccountState state = liveMap.get(id);
                        state.pendingWrites++;
                        pins.put(id, state);
                    });
                    pendingTxs.put(transfer.txId(), cached);
                    publish(write, liveMap);
                });
                if (!admitted) {
                    return TransferReceipt.rejected(transfer.txId(), EconomyError.STORAGE_UNAVAILABLE);
                }
            }
            return receipt;
        } finally {
            if (stage == null) {
                txLock.unlock();
                for (int i = lockIndices.length - 1; i >= 0; i--) stripes[lockIndices[i]].unlock();
            }
        }
    }

    private void publish(PersistTransfer write, Map<AccountId, AccountState> accounts) {
        write.updatedRealAccounts().forEach((id, dirty) -> {
            AccountState state = accounts.get(id);
            for (int c = 0; c < dirty.balances.length; c++) {
                long next = dirty.balances[c];
                long before = state.balances[c];
                if (next == before) continue;
                metrics.addSupplyDelta(c, state.isPersisted(c) ? next - before : next);
                state.markPersisted(c);
                BALANCE.setRelease(state.balances, c, next);
            }
        });
        metrics.recordFlows(write.timestampMs(), write.transfer().channel().ordinal(),
                write.mintByCurrency(), write.sinkByCurrency(), write.p2pByCurrency());
    }

    private void committed(List<PersistTransfer> transfers) {
        var counts = new HashMap<AccountId, Integer>();
        for (var write : transfers) {
            cacheReceipt(write);
            for (AccountId account : write.updatedRealAccounts().keySet()) counts.merge(account, 1, Integer::sum);
        }
        counts.forEach((account, count) -> withAccountLock(account, () -> {
            AccountState state = pins.get(account);
            state.pendingWrites -= count;
            if (state.pendingWrites == 0) pins.remove(account, state);
            return null;
        }));
    }

    private void cacheReceipt(PersistTransfer write) {
        UUID id = write.transfer().txId();
        if (!write.transfer().coalesceAuditLog()) persistedTxBloom.add(id);
        recentTxs.put(id, new CachedTx(LedgerPersistenceCodec.fingerprint(write.transfer()), write.receipt()));
        pendingTxs.remove(id);
    }

    // ------------------------------------------------------------------ staged transact()

    private final class Transaction implements AutoCloseable {
        boolean active = true;
        final List<ReentrantLock> held = new ArrayList<>();
        final Map<AccountId, AccountState> originals = new HashMap<>();
        final Map<AccountId, AccountState> working = new HashMap<>();
        final Map<UUID, CachedTx> receipts = new HashMap<>();
        final List<PersistTransfer> writes = new ArrayList<>();

        void hold(ReentrantLock lock) {
            if (lock.isHeldByCurrentThread()) return;
            if (!lock.tryLock()) throw new IllegalStateException("Concurrent ledger update, retry transaction");
            held.add(lock);
        }

        AccountState account(AccountId id) {
            return working.computeIfAbsent(id, key -> {
                AccountState state = getOrLoadMutableLocked(key);
                if (state.pendingWrites != 0) throw new IllegalStateException("Pending WAL write, retry transaction");
                originals.put(key, state);
                return state;
            });
        }

        @Override
        public void close() {
            active = false;
            for (var lock : held.reversed()) lock.unlock();
        }
    }

    private <T> void runTransactOp(TransactOp<T> op, Connection writeConnection, Map<MacroKey, BigInteger[]> macroHourlyCache) {
        T result;
        try (Transaction stage = new Transaction()) {
            result = op.work().execute(writeConnection, transfer -> {
                if (!walWriter.isWriterThread() || !stage.active) {
                    throw new IllegalStateException("Transfer outside active LedgerWork");
                }
                TransferReceipt r = applyInMemory(transfer, null, stage);
                if (!r.success()) throw new LedgerRejected(r);
                return r;
            });
            walWriter.persistTransactWrites(stage.writes, macroHourlyCache);
            for (PersistTransfer write : stage.writes) {
                publish(write, stage.originals);
                if (!write.transfer().coalesceAuditLog()) persistedTxBloom.add(write.transfer().txId());
            }
            recentTxs.putAll(stage.receipts);
        } catch (Throwable ex) {
            walWriter.rollbackQuietly();
            op.future().completeExceptionally(ex);
            return;
        }
        op.future().complete(result);
    }

    // ------------------------------------------------------------------ internal helpers

    private AccountState getOrLoadMutableLocked(AccountId account) {
        AccountState existing = pins.get(account);
        if (existing == null) existing = residentBalances.get(account);
        if (existing != null) return existing;
        boolean resident = shouldStayResident(account);
        existing = resident ? offlineCache.asMap().remove(account) : offlineCache.getIfPresent(account);
        if (existing != null) {
            if (resident) {
                residentBalances.put(account, existing);
            }
            return existing;
        }
        AccountState loaded = queryHelper.loadOrCreateBalances(account, stripeIndex(account), registry);
        if (resident) {
            residentBalances.put(account, loaded);
        } else {
            offlineCache.put(account, loaded);
        }
        return loaded;
    }

    private void enqueuePlayerPref(UUID uuid, String name, @Nullable Boolean payBlocked) {
        if (!walWriter.enqueue(new PlayerPrefOp(uuid, name == null ? "" : name, payBlocked, System.currentTimeMillis()))) {
            throw new IllegalStateException("Ledger unavailable", walWriter.writerFailure());
        }
    }

    private boolean shouldStayResident(AccountId account) {
        if (account.type() == AccountType.ISLAND || account.type() == AccountType.ESCROW) {
            return true;
        }
        if (account.type() == AccountType.PLAYER) {
            try {
                return onlinePlayers.contains(UUID.fromString(account.ownerKey()));
            } catch (IllegalArgumentException ignored) {
                return false;
            }
        }
        return false;
    }

    private ReentrantLock stripeFor(AccountId account) {
        return stripes[stripeIndex(account)];
    }

    private static int stripeIndex(AccountId account) {
        return (account.hashCode() & 0x7fffffff) % LOCK_STRIPES;
    }

    private static int[] sortedUniqueStripes(TreeSet<AccountId> accounts) {
        int[] raw = new int[accounts.size()];
        int n = 0;
        for (AccountId acc : accounts) {
            raw[n++] = stripeIndex(acc);
        }
        Arrays.sort(raw);
        int unique = 0;
        for (int i = 0; i < n; i++) {
            if (i == 0 || raw[i] != raw[i - 1]) {
                raw[unique++] = raw[i];
            }
        }
        return unique == n ? raw : Arrays.copyOf(raw, unique);
    }
}
