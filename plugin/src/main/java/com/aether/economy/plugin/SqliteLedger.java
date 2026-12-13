package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.AccountType;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyError;
import com.aether.economy.ledger.EconomyLedgerService;
import com.aether.economy.ledger.IslandRoutingPolicyProvider;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.LedgerWork;
import com.aether.economy.ledger.MacroSnapshot;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.ledger.TransferReceipt;
import com.aether.economy.ledger.TxChannel;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.Semaphore;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Single-JVM high-throughput multi-currency ACID hot-memory ledger backed by SQLite WAL Group Commit.
 *
 * <p>Key invariants:
 * <ul>
 *   <li>Striped locks (256 {@link ReentrantLock}s acquired in ascending stripe order) commit
 *       multi-leg transfers atomically into the hot memory ledger without waiting for fsync.</li>
 *   <li>Virtual {@link AccountType#SYSTEM_MINT} and {@link AccountType#TAX_SINK} accounts are NEVER
 *       accumulated as 64-bit balances in {@code aethereco_accounts} (eliminating 64-bit overflow bricking
 *       and hot-row write amplification); issuance, sinks, and P2P volume feed O(1) memory counters and
 *       {@code aethereco_macro_hourly}.</li>
 *   <li>Capacity caps only guard positive net deltas so over-cap accounts can always spend/withdraw.</li>
 *   <li>Cold offline player accounts load lazily via a bounded 20,000-entry Caffeine LRU cache.</li>
 *   <li>Async daemon WAL writer uses {@code PRAGMA synchronous=NORMAL}, 20ms group commit, deduplicated
 *       account upserts, 10-second {@code coalesceAuditLog} aggregation, transient SQL retry, and clean
 *       {@code wal_checkpoint(TRUNCATE)} on shutdown.</li>
 * </ul>
 */
public final class SqliteLedger implements EconomyLedgerService, AutoCloseable {

    private static final int LOCK_STRIPES = 256;
    private static final long GROUP_COMMIT_MS = 20L;
    private static final int MAX_BATCH_SIZE = 4_096;
    private static final long COALESCE_WINDOW_MS = 10_000L;
    private static final int MAX_RETRIES = 5;

    private final Path databasePath;
    private final String jdbcUrl;
    private final CurrencyRegistry registry;
    private final Logger logger;

    private final ReentrantLock[] stripes = new ReentrantLock[LOCK_STRIPES];
    /** Resident accounts: online players, active islands, active escrows. */
    private final ConcurrentHashMap<AccountId, AccountState> residentBalances = new ConcurrentHashMap<>();
    /** Bounded LRU cache for cold offline / preloaded player accounts (never unbounded). */
    private final Cache<AccountId, AccountState> offlineCache = Caffeine.newBuilder().maximumSize(20_000).build();
    private final Set<UUID> onlinePlayers = ConcurrentHashMap.newKeySet();

    /** Bounded idempotency cache for hot duplicate txId detection. */
    private final Cache<UUID, CachedTx> recentTxs = Caffeine.newBuilder()
            .maximumSize(65_536)
            .expireAfterWrite(Duration.ofMinutes(30))
            .build();
    /**
     * Lock-free scalable Bloom filter covering all persisted non-coalesced {@code tx_id} rows
     * (bootstrapped on startup + updated after commit) so fresh transactions skip
     * synchronous SQLite idempotency lookups inside the striped lock with zero false negatives.
     */
    private final TxIdBloomFilter persistedTxBloom = new TxIdBloomFilter();

    /** Player name & /pay toggle preferences cached in memory and persisted in SQLite. */
    private final ConcurrentHashMap<UUID, String> playerNames = new ConcurrentHashMap<>();
    private final Set<UUID> payBlockedPlayers = ConcurrentHashMap.newKeySet();

    /** O(1) exact arbitrary-precision circulating supply and 24h flow counters per currency ordinal. */
    private final ExactSupplyCounter[] circulatingSupply;
    private final HourlyFlows[][] flows;

    private volatile @Nullable IslandRoutingPolicyProvider routingPolicy;

    private final Connection writeConnection;
    private final Connection readConnection;
    private final PreparedStatement psUpsertAccount;
    private final PreparedStatement psInsertIdempotency;
    private final PreparedStatement psInsertAudit;
    private final PreparedStatement psSelectMacroHourly;
    private final PreparedStatement psUpsertMacroHourly;
    private final PreparedStatement psUpsertPlayerName;
    private final PreparedStatement psUpsertPlayerPref;
    private final AccountReader[] readers = new AccountReader[4];

    private record AccountReader(Connection connection, PreparedStatement statement) implements AutoCloseable {
        @Override public synchronized void close() {
            closeQuietly(statement);
            closeQuietly(connection);
        }
    }
    private final PreparedStatement psReadIdempotency;
    private final Object readLock = new Object();
    private static final VarHandle BALANCE = MethodHandles.arrayElementVarHandle(long[].class);
    private final BlockingQueue<WriteOp> writeQueue;
    private final Semaphore slots;
    private final java.util.concurrent.locks.ReentrantReadWriteLock admission =
            new java.util.concurrent.locks.ReentrantReadWriteLock();
    private volatile Throwable writerFailure;
    private volatile long completedBatches;
    // A quit can demote even an online account before the writer commits.
    private final ConcurrentHashMap<AccountId, AccountState> pins = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<UUID, CachedTx> pendingTxs = new ConcurrentHashMap<>();
    private final ReentrantLock[] txLocks = new ReentrantLock[LOCK_STRIPES];
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Thread writerThread;

    private static final class AccountState {
        final long[] balances;
        int pendingWrites;
        long persistedMask;
        boolean @Nullable [] extraPersisted;

        AccountState(long[] balances, long persistedMask, boolean @Nullable [] extraPersisted) {
            this.balances = balances;
            this.persistedMask = persistedMask;
            this.extraPersisted = extraPersisted;
        }

        boolean isPersisted(int ordinal) {
            if (ordinal < 64) return (persistedMask & (1L << ordinal)) != 0L;
            return extraPersisted != null && extraPersisted[ordinal - 64];
        }

        void markPersisted(int ordinal) {
            if (ordinal < 64) {
                persistedMask |= (1L << ordinal);
            } else {
                if (extraPersisted == null) {
                    extraPersisted = new boolean[balances.length - 64];
                }
                extraPersisted[ordinal - 64] = true;
            }
        }
    }

    private static final class AccountDirty {
        long[] balances;
        long dirtyMask;
        boolean @Nullable [] extraDirty;

        AccountDirty(long[] balances, long dirtyMask, boolean @Nullable [] extraDirty) {
            this.balances = balances;
            this.dirtyMask = dirtyMask;
            this.extraDirty = extraDirty;
        }

        void mergeFrom(AccountDirty newer) {
            this.balances = newer.balances;
            this.dirtyMask |= newer.dirtyMask;
            if (newer.extraDirty != null) {
                if (this.extraDirty == null) {
                    this.extraDirty = newer.extraDirty.clone();
                } else {
                    for (int i = 0; i < newer.extraDirty.length; i++) {
                        this.extraDirty[i] |= newer.extraDirty[i];
                    }
                }
            }
        }
    }

    private record CachedTx(int fingerprint, TransferReceipt receipt) {}

    private record MacroKey(String currency, long hour, int channel) {}

    private sealed interface WriteOp permits PersistTransfer, TransactOp, FlushOp, PlayerPrefOp {}

    private record PersistTransfer(
            MultiLegTransfer transfer,
            long timestampMs,
            Map<AccountId, AccountDirty> updatedRealAccounts,
            long[] mintByCurrency,
            long[] sinkByCurrency,
            long[] p2pByCurrency,
            @Nullable CompletableFuture<TransferReceipt> durableFuture,
            TransferReceipt receipt
    ) implements WriteOp {}

    private record TransactOp<T>(LedgerWork<T> work, CompletableFuture<T> future) implements WriteOp {}

    private record FlushOp(CompletableFuture<Void> done) implements WriteOp {}

    private record PlayerPrefOp(UUID uuid, String name, @Nullable Boolean payBlocked, long updatedAtMs) implements WriteOp {}

    private record CoalesceKey(AccountId account, int currencyOrdinal, TxChannel channel) {}

    private static final class CoalesceBucket {
        long deltaMinor;
        long lastBalanceAfter;
        long lastTsMs;
        int count;
        UUID lastTxId;
        @Nullable UUID actorUuid;
    }

    public SqliteLedger(Path databasePath, CurrencyRegistry registry, Logger logger) throws IOException, SQLException {
        this(databasePath, registry, logger, 131_072);
    }

    SqliteLedger(Path databasePath, CurrencyRegistry registry, Logger logger, int capacity) throws IOException, SQLException {
        this.writeQueue = new LinkedBlockingQueue<>(capacity);
        this.slots = new Semaphore(capacity);
        this.databasePath = Objects.requireNonNull(databasePath, "databasePath");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.logger = Objects.requireNonNull(logger, "logger");
        for (int i = 0; i < LOCK_STRIPES; i++) {
            txLocks[i] = new ReentrantLock();
            stripes[i] = new ReentrantLock();
        }
        int curCount = registry.size();
        int chanCount = TxChannel.values().length;
        this.circulatingSupply = new ExactSupplyCounter[curCount];
        this.flows = new HourlyFlows[curCount][chanCount];
        for (int c = 0; c < curCount; c++) {
            circulatingSupply[c] = new ExactSupplyCounter();
            Arrays.setAll(flows[c], _ -> new HourlyFlows());
        }

        if (databasePath.getParent() != null) {
            Files.createDirectories(databasePath.getParent());
        }
        this.jdbcUrl = "jdbc:sqlite:" + databasePath.toAbsolutePath();
        this.writeConnection = openConnection(false);
        this.readConnection = openConnection(true);
        PreparedStatement upsertAccount = null;
        PreparedStatement insertIdem = null;
        PreparedStatement insertAudit = null;
        PreparedStatement selectMacro = null;
        PreparedStatement upsertMacro = null;
        PreparedStatement upsertName = null;
        PreparedStatement upsertPref = null;
        PreparedStatement readIdem = null;
        try {
            initSchema();
            upsertAccount = writeConnection.prepareStatement("""
                    INSERT INTO aethereco_accounts (account_type, owner_key, currency_key, balance_minor, updated_at_ms)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(account_type, owner_key, currency_key)
                    DO UPDATE SET balance_minor = excluded.balance_minor, updated_at_ms = excluded.updated_at_ms
                    """);
            insertIdem = writeConnection.prepareStatement("""
                    INSERT OR IGNORE INTO aethereco_tx_idempotency (tx_id, fingerprint, post_balances, ts_ms)
                    VALUES (?, ?, ?, ?)
                    """);
            insertAudit = writeConnection.prepareStatement("""
                    INSERT INTO aethereco_ledger
                    (tx_id, ts_ms, channel, account_type, owner_key, currency_key, delta_minor, balance_after, actor_uuid, note)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """);
            selectMacro = writeConnection.prepareStatement("""
                    SELECT mint_minor, sink_minor, p2p_volume_minor FROM aethereco_macro_hourly
                    WHERE currency_key = ? AND bucket_hour = ? AND channel = ?
                    """);
            upsertMacro = writeConnection.prepareStatement("""
                    INSERT INTO aethereco_macro_hourly (currency_key, bucket_hour, channel, mint_minor, sink_minor, p2p_volume_minor)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(currency_key, bucket_hour, channel) DO UPDATE SET
                        mint_minor = excluded.mint_minor,
                        sink_minor = excluded.sink_minor,
                        p2p_volume_minor = excluded.p2p_volume_minor
                    """);
            upsertName = writeConnection.prepareStatement("""
                    INSERT INTO aethereco_player_prefs (player_uuid, player_name, pay_blocked, updated_at_ms)
                    VALUES (?, ?, 0, ?)
                    ON CONFLICT(player_uuid) DO UPDATE SET player_name = excluded.player_name, updated_at_ms = excluded.updated_at_ms
                    """);
            upsertPref = writeConnection.prepareStatement("""
                    INSERT INTO aethereco_player_prefs (player_uuid, player_name, pay_blocked, updated_at_ms)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(player_uuid) DO UPDATE SET player_name = excluded.player_name,
                        pay_blocked = excluded.pay_blocked, updated_at_ms = excluded.updated_at_ms
                    """);
            for (int i = 0; i < readers.length; i++) {
                Connection connection = openConnection(true);
                try {
                    readers[i] = new AccountReader(connection, connection.prepareStatement(
                            "SELECT currency_key, balance_minor FROM aethereco_accounts WHERE account_type = ? AND owner_key = ?"));
                } catch (SQLException failure) {
                    closeQuietly(connection);
                    throw failure;
                }
            }
            readIdem = readConnection.prepareStatement(
                    "SELECT fingerprint, post_balances FROM aethereco_tx_idempotency WHERE tx_id = ?");
            bootstrapCountersAndPrefs();
        } catch (SQLException ex) {
            closeQuietly(readIdem);
            for (var reader : readers) closeQuietly(reader);
            closeQuietly(upsertPref);
            closeQuietly(upsertName);
            closeQuietly(upsertMacro);
            closeQuietly(selectMacro);
            closeQuietly(insertAudit);
            closeQuietly(insertIdem);
            closeQuietly(upsertAccount);
            closeQuietly(readConnection);
            closeQuietly(writeConnection);
            throw ex;
        }
        this.psUpsertAccount = upsertAccount;
        this.psInsertIdempotency = insertIdem;
        this.psInsertAudit = insertAudit;
        this.psSelectMacroHourly = selectMacro;
        this.psUpsertMacroHourly = upsertMacro;
        this.psUpsertPlayerName = upsertName;
        this.psUpsertPlayerPref = upsertPref;
        this.psReadIdempotency = readIdem;
        this.writerThread = Thread.ofPlatform()
                .daemon(true)
                .name("AetherEconomy-WAL-Writer")
                .start(() -> {
                    try {
                        writerLoop();
                    } finally {
                        closeConnections();
                    }
                });
    }

    private Connection openConnection(boolean readOnly) throws SQLException {
        Connection conn;
        if (readOnly) {
            conn = DriverManager.getConnection(jdbcUrl);
        } else {
            Properties props = new Properties();
            props.setProperty("transaction_mode", "IMMEDIATE");
            conn = DriverManager.getConnection(jdbcUrl, props);
        }
        try (var st = conn.createStatement()) {
            st.execute("PRAGMA journal_mode=WAL");
            st.execute("PRAGMA busy_timeout=5000");
            st.execute("PRAGMA temp_store=MEMORY");
            st.execute("PRAGMA mmap_size=268435456");
            st.execute("PRAGMA cache_size=" + (readOnly ? -32768 : -65536));
            if (readOnly) {
                st.execute("PRAGMA query_only=ON");
            } else {
                st.execute("PRAGMA synchronous=NORMAL");
                st.execute("PRAGMA wal_autocheckpoint=4000");
                st.execute("PRAGMA journal_size_limit=67108864");
            }
        }
        if (!readOnly) {
            conn.setAutoCommit(false);
        }
        return conn;
    }

    private void initSchema() throws SQLException {
        try (var st = writeConnection.createStatement()) {
            st.execute("""
                    CREATE TABLE IF NOT EXISTS aethereco_accounts (
                        account_type  INTEGER NOT NULL,
                        owner_key     BLOB    NOT NULL,
                        currency_key  TEXT    NOT NULL,
                        balance_minor INTEGER NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        PRIMARY KEY (account_type, owner_key, currency_key)
                    ) WITHOUT ROWID
                    """);
            st.execute("CREATE INDEX IF NOT EXISTS idx_eco_baltop ON aethereco_accounts (account_type, currency_key, balance_minor DESC)");
            st.execute("""
                    CREATE TABLE IF NOT EXISTS aethereco_ledger (
                        seq_id        INTEGER PRIMARY KEY AUTOINCREMENT,
                        tx_id         BLOB    NOT NULL,
                        ts_ms         INTEGER NOT NULL,
                        channel       INTEGER NOT NULL,
                        account_type  INTEGER NOT NULL,
                        owner_key     BLOB    NOT NULL,
                        currency_key  TEXT    NOT NULL,
                        delta_minor   INTEGER NOT NULL,
                        balance_after INTEGER NOT NULL,
                        actor_uuid    BLOB,
                        note          TEXT
                    )
                    """);
            st.execute("CREATE INDEX IF NOT EXISTS idx_ledger_owner_ts ON aethereco_ledger (account_type, owner_key, ts_ms DESC)");
            st.execute("CREATE INDEX IF NOT EXISTS idx_ledger_ts ON aethereco_ledger (ts_ms DESC)");
            st.execute("""
                    CREATE TABLE IF NOT EXISTS aethereco_macro_hourly (
                        currency_key     TEXT    NOT NULL,
                        bucket_hour      INTEGER NOT NULL,
                        channel          INTEGER NOT NULL,
                        mint_minor       TEXT    NOT NULL DEFAULT '0',
                        sink_minor       TEXT    NOT NULL DEFAULT '0',
                        p2p_volume_minor TEXT    NOT NULL DEFAULT '0',
                        PRIMARY KEY (currency_key, bucket_hour, channel)
                    ) WITHOUT ROWID
                    """);
            st.execute("""
                    CREATE TABLE IF NOT EXISTS aethereco_tx_idempotency (
                        tx_id         BLOB    PRIMARY KEY,
                        fingerprint   INTEGER NOT NULL,
                        post_balances BLOB    NOT NULL,
                        ts_ms         INTEGER NOT NULL
                    ) WITHOUT ROWID
                    """);
            st.execute("""
                    CREATE TABLE IF NOT EXISTS aethereco_player_prefs (
                        player_uuid   BLOB    PRIMARY KEY,
                        player_name   TEXT    NOT NULL,
                        pay_blocked   INTEGER NOT NULL DEFAULT 0,
                        updated_at_ms INTEGER NOT NULL
                    ) WITHOUT ROWID
                    """);
            st.execute("PRAGMA user_version = " + SqliteKeyCodec.SCHEMA_VERSION);
            writeConnection.commit();
        }
    }

    private void bootstrapCountersAndPrefs() throws SQLException {
        // Compute exact circulating M2 (PLAYER + ISLAND + ESCROW) via 3-limb bit-split SUM inside SQLite
        // to avoid both SQLite 64-bit SUM() integer overflow and streaming all accounts over JNI.
        try (var st = readConnection.createStatement();
             var rs = st.executeQuery("""
                     SELECT currency_key,
                            COALESCE(SUM(balance_minor & 16777215), 0),
                            COALESCE(SUM((balance_minor >> 24) & 1048575), 0),
                            COALESCE(SUM(balance_minor >> 44), 0)
                     FROM aethereco_accounts
                     WHERE account_type IN (0, 1, 2)
                     GROUP BY currency_key
                     """)) {
            while (rs.next()) {
                var specOpt = registry.find(rs.getString(1));
                if (specOpt.isPresent()) {
                    BigInteger exact = SqliteKeyCodec.exactSumFromLimbs(rs.getLong(2), rs.getLong(3), rs.getLong(4));
                    circulatingSupply[specOpt.get().id().ordinal()].setExact(exact);
                }
            }
        }
        // Load last 24h macro hourly aggregates into O(1) counters
        long minHour = (System.currentTimeMillis() / 3_600_000L) - 23L;
        try (var ps = readConnection.prepareStatement("""
                SELECT currency_key, channel, mint_minor, sink_minor, p2p_volume_minor, bucket_hour
                FROM aethereco_macro_hourly
                WHERE bucket_hour >= ?
                """)) {
            ps.setLong(1, minHour);
            try (var rs = ps.executeQuery()) {
                TxChannel[] channels = TxChannel.values();
                while (rs.next()) {
                    var specOpt = registry.find(rs.getString(1));
                    int ch = rs.getInt(2);
                    if (specOpt.isPresent() && ch >= 0 && ch < channels.length) {
                        int c = specOpt.get().id().ordinal();
                        flows[c][ch].add(rs.getLong(6), clampedLong(rs.getString(3)),
                                clampedLong(rs.getString(4)), clampedLong(rs.getString(5)));
                    }
                }
            }
        }
        // Populate txId Bloom filter so new transfers skip synchronous SQLite idempotency lookups
        long persistedTxCount = 0L;
        try (var st = readConnection.createStatement();
             var rs = st.executeQuery("SELECT COUNT(*) FROM aethereco_tx_idempotency")) {
            if (rs.next()) {
                persistedTxCount = rs.getLong(1);
            }
        }
        if (persistedTxCount > 0L) {
            persistedTxBloom.preallocate(persistedTxCount);
            if (!persistedTxBloom.isOverflowed()) {
                try (var st = readConnection.createStatement();
                     var rs = st.executeQuery("SELECT tx_id FROM aethereco_tx_idempotency")) {
                    while (rs.next()) {
                        UUID txId = SqliteKeyCodec.readUuid(rs, 1);
                        if (txId != null) {
                            persistedTxBloom.add(txId);
                        }
                    }
                }
            }
        }
        // Load player names and pay-toggle preferences (tiny metadata)
        try (var st = readConnection.createStatement();
             var rs = st.executeQuery("SELECT player_uuid, player_name, pay_blocked FROM aethereco_player_prefs")) {
            while (rs.next()) {
                UUID uuid = SqliteKeyCodec.readUuid(rs, 1);
                if (uuid == null) continue;
                String name = rs.getString(2);
                if (name != null && !name.isBlank()) {
                    playerNames.put(uuid, name);
                }
                if (rs.getInt(3) != 0) {
                    payBlockedPlayers.add(uuid);
                }
            }
        }
    }

    // ------------------------------------------------------------------ lifecycle & player hooks

    /**
     * Asynchronously warms a player's balances into the bounded {@code offlineCache} during
     * {@code AsyncPlayerPreLoginEvent} so {@link #onPlayerJoin(UUID, String)} does zero SQL on
     * the main/region thread. Never leaks memory if the player disconnects before join completes,
     * and never overwrites a newer in-memory state mutated by a concurrent offline transfer.
     */
    public void preloadPlayer(UUID uuid, String name) {
        Objects.requireNonNull(uuid, "uuid");
        if (closed.get()) return;
        if (name != null && !name.isBlank()) {
            playerNames.put(uuid, name);
        }
        AccountId account = AccountId.player(uuid);
        withAccountLock(account, () -> getOrLoadMutableLocked(account));
    }

    public void onPlayerJoin(UUID uuid, String name) {
        if (closed.get()) return;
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

    <T> T withAccountLock(AccountId account, java.util.function.Supplier<T> work) {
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
        if (!isRealAccount(account.type())) {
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
        return circulatingSupply[spec.id().ordinal()].toBigInteger();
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
        if (closed.get()) {
            return CompletableFuture.failedFuture(new IllegalStateException("Ledger is closed"));
        }
        CompletableFuture<T> future = new CompletableFuture<>();
        if (!enqueue(new TransactOp<>(work, future))) {
            future.completeExceptionally(new IllegalStateException("Ledger unavailable", writerFailure));
        }
        return future;
    }

    @Override
    public MacroSnapshot macroSnapshot(CurrencyId currency) {
        CurrencySpec spec = registry.require(currency);
        int c = spec.id().ordinal();
        long mintTotal = 0L;
        long sinkTotal = 0L;
        long p2pTotal = 0L;
        TxChannel[] allChannels = TxChannel.values();
        EnumMap<TxChannel, MacroSnapshot.ChannelFlow> byChan = new EnumMap<>(TxChannel.class);
        long hour = System.currentTimeMillis() / 3_600_000L;
        for (int i = 0; i < allChannels.length; i++) {
            var flow = flows[c][i].snapshot(hour);
            long m = flow.mintMinor();
            long s = flow.sinkMinor();
            long p = flow.p2pMinor();
            if (m != 0L || s != 0L || p != 0L) {
                mintTotal = saturatingAdd(mintTotal, m);
                sinkTotal = saturatingAdd(sinkTotal, s);
                p2pTotal = saturatingAdd(p2pTotal, p);
                byChan.put(allChannels[i], flow);
            }
        }
        return new MacroSnapshot(spec.id(), circulatingSupply[c].toClampedLong(), mintTotal, sinkTotal, p2pTotal, byChan);
    }

    /** Flushes all pending WAL writes synchronously; useful for graceful shutdown or tests. */
    public CompletableFuture<Void> flush() {
        CompletableFuture<Void> done = new CompletableFuture<>();
        if (!enqueue(new FlushOp(done))) {
            done.completeExceptionally(new IllegalStateException("Ledger unavailable", writerFailure));
        }
        return done;
    }

    // ------------------------------------------------------------------ core atomic execution

    private TransferReceipt applyInMemory(MultiLegTransfer transfer,
                                          @Nullable CompletableFuture<TransferReceipt> durableFuture,
                                          @Nullable Transaction stage) {
        Objects.requireNonNull(transfer, "transfer");
        if (stage == null && !accepting()) {
            return TransferReceipt.rejected(transfer.txId(), EconomyError.STORAGE_UNAVAILABLE);
        }

        int curCount = registry.size();
        // 1. Validate currencies & double-entry balance per currency FIRST, then policy constraints
        long[] sumByCurrency = new long[curCount];
        TreeSet<AccountId> uniqueRealAccounts = new TreeSet<>();
        boolean islandCurrencyDisabled = false;
        for (LedgerLeg leg : transfer.legs()) {
            CurrencySpec spec;
            try {
                spec = registry.require(leg.currency());
            } catch (IllegalArgumentException ex) {
                return TransferReceipt.rejected(transfer.txId(), EconomyError.UNKNOWN_CURRENCY);
            }
            if (leg.account().type() == AccountType.ISLAND && !spec.islandBankAllowed()) {
                islandCurrencyDisabled = true;
            }
            try {
                sumByCurrency[spec.id().ordinal()] = Math.addExact(sumByCurrency[spec.id().ordinal()], leg.deltaMinor());
            } catch (ArithmeticException overflow) {
                return TransferReceipt.rejected(transfer.txId(), EconomyError.OVERFLOW);
            }
            if (isRealAccount(leg.account().type())) {
                uniqueRealAccounts.add(leg.account());
            }
        }
        for (long sum : sumByCurrency) {
            if (sum != 0L) {
                return TransferReceipt.rejected(transfer.txId(), EconomyError.UNBALANCED);
            }
        }
        if (islandCurrencyDisabled) {
            return TransferReceipt.rejected(transfer.txId(), EconomyError.ISLAND_CURRENCY_DISABLED);
        }

        // 2. Idempotency check (fast memory cache + cold DB check)
        int fp = fingerprint(transfer);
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
                lockedCached = lookupPersistedTx(transfer.txId());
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

            // 4. Load live balances for all involved real accounts & validate every leg
            Map<AccountId, AccountState> liveMap = new LinkedHashMap<>(uniqueRealAccounts.size() * 2);
            Map<AccountId, long[]> workingMap = new LinkedHashMap<>(uniqueRealAccounts.size() * 2);
            for (AccountId acc : uniqueRealAccounts) {
                AccountState live = stage == null ? getOrLoadMutableLocked(acc) : stage.account(acc);
                liveMap.put(acc, live);
                workingMap.put(acc, live.balances.clone());
            }

            // Track net delta per (realAccount, currency) and strict leg-by-leg cap/floor rules
            long[] postBalances = new long[transfer.legs().size()];
            long[] mintByCur = new long[curCount];
            long[] sinkByCur = new long[curCount];
            long[] p2pByCur = new long[curCount];

            for (int i = 0; i < transfer.legs().size(); i++) {
                LedgerLeg leg = transfer.legs().get(i);
                CurrencySpec spec = registry.require(leg.currency());
                int c = spec.id().ordinal();
                AccountId acc = leg.account();
                if (!isRealAccount(acc.type())) {
                    // Virtual SYSTEM_MINT / TAX_SINK: track flow without 64-bit cumulative balance bricking
                    if (acc.type() == AccountType.SYSTEM_MINT && leg.deltaMinor() < 0L) {
                        mintByCur[c] = saturatingAdd(mintByCur[c], -leg.deltaMinor());
                    } else if (acc.type() == AccountType.TAX_SINK && leg.deltaMinor() > 0L) {
                        sinkByCur[c] = saturatingAdd(sinkByCur[c], leg.deltaMinor());
                    }
                    postBalances[i] = 0L;
                    continue;
                }
                long[] working = workingMap.get(acc);
                long before = working[c];
                long after;
                try {
                    after = Math.addExact(before, leg.deltaMinor());
                } catch (ArithmeticException overflow) {
                    return TransferReceipt.rejected(transfer.txId(), EconomyError.OVERFLOW);
                }
                if (after < 0L) {
                    return TransferReceipt.rejected(transfer.txId(), EconomyError.INSUFFICIENT_FUNDS);
                }
                // Capacity check ONLY on positive net delta so over-cap accounts can ALWAYS withdraw/spend!
                if (leg.deltaMinor() > 0L) {
                    long legCap = leg.maxCapMinor() > 0L ? leg.maxCapMinor() : Long.MAX_VALUE;
                    long effectiveCap = Math.min(spec.maxBalanceMinor(), legCap);
                    if (after > effectiveCap) {
                        return TransferReceipt.rejected(transfer.txId(), EconomyError.CAPACITY);
                    }
                }
                working[c] = after;
                postBalances[i] = after;
            }

            // Compute pure P2P volume (transfers between PLAYER/ISLAND/ESCROW without mint/sink)
            for (int c = 0; c < curCount; c++) {
                if (mintByCur[c] == 0L && sinkByCur[c] == 0L) {
                    long posReal = 0L;
                    for (LedgerLeg leg : transfer.legs()) {
                        if (leg.currency().ordinal() == c && isRealAccount(leg.account().type()) && leg.deltaMinor() > 0L) {
                            posReal = saturatingAdd(posReal, leg.deltaMinor());
                        }
                    }
                    p2pByCur[c] = posReal;
                }
            }

            // Capture the dirty currencies without mutating the live accounts.
            Map<AccountId, AccountDirty> snapshotsForDisk = new HashMap<>(workingMap.size() * 2);
            for (var entry : workingMap.entrySet()) {
                AccountId acc = entry.getKey();
                long[] next = entry.getValue();
                long[] live = liveMap.get(acc).balances;
                long dirtyMask = 0L;
                boolean[] extraDirty = null;
                for (int c = 0; c < curCount; c++) {
                    if (next[c] != live[c]) {
                        if (c < 64) {
                            dirtyMask |= (1L << c);
                        } else {
                            if (extraDirty == null) {
                                extraDirty = new boolean[curCount - 64];
                            }
                            extraDirty[c - 64] = true;
                        }
                    }
                }
                if (dirtyMask != 0L || extraDirty != null) {
                    snapshotsForDisk.put(acc, new AccountDirty(next, dirtyMask, extraDirty));
                }
            }

            TransferReceipt receipt = TransferReceipt.ok(transfer.txId(), postBalances);
            PersistTransfer write = new PersistTransfer(transfer, System.currentTimeMillis(), snapshotsForDisk,
                    mintByCur, sinkByCur, p2pByCur, durableFuture, receipt);
            CachedTx cached = new CachedTx(fp, receipt);
            if (stage != null) {
                stage.writes.add(write);
                stage.receipts.put(transfer.txId(), cached);
                snapshotsForDisk.forEach((id, dirty) -> stage.working.put(id,
                        new AccountState(dirty.balances, 0L, null)));
            } else {
                admission.readLock().lock();
                try {
                    if (!accepting() || !slots.tryAcquire()) {
                        return TransferReceipt.rejected(transfer.txId(), EconomyError.STORAGE_UNAVAILABLE);
                    }
                    snapshotsForDisk.forEach((id, dirty) -> {
                        AccountState state = liveMap.get(id);
                        state.pendingWrites++;
                        pins.put(id, state);
                    });
                    pendingTxs.put(transfer.txId(), cached);
                    publish(write, liveMap);
                    writeQueue.add(write);
                } finally {
                    admission.readLock().unlock();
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
                circulatingSupply[c].add(state.isPersisted(c) ? next - before : next);
                state.markPersisted(c);
                BALANCE.setRelease(state.balances, c, next);
            }
        });
        int channel = write.transfer().channel().ordinal();
        for (int i = 0; i < flows.length; i++) {
            long m = write.mintByCurrency()[i], s = write.sinkByCurrency()[i], v = write.p2pByCurrency()[i];
            if ((m | s | v) != 0) flows[i][channel].add(write.timestampMs() / 3_600_000L, m, s, v);
        }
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
        recentTxs.put(id, new CachedTx(fingerprint(write.transfer()), write.receipt()));
        pendingTxs.remove(id);
    }

    public boolean isWriteAvailable() {
        return accepting() && slots.availablePermits() > 0;
    }

    private boolean accepting() {
        return !closed.get() && writerFailure == null;
    }

    private boolean enqueue(WriteOp op) {
        admission.readLock().lock();
        try {
            if (!accepting() || !slots.tryAcquire()) return false;
            writeQueue.add(op);
            return true;
        } finally {
            admission.readLock().unlock();
        }
    }

    // ------------------------------------------------------------------ WAL Group-Commit Writer Thread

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
                        flushCoalescedBuckets(coalesceMap, macroHourlyCache);
                        lastCoalesceFlushMs = now;
                    }
                    continue;
                }
                batch.clear();
                batch.add(first);
                // Group-commit window: allow concurrent callers to batch into 1 fsync if no urgent sync op
                if (first instanceof PersistTransfer pt && pt.durableFuture() == null) {
                    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(GROUP_COMMIT_MS);
                    while (batch.size() < MAX_BATCH_SIZE) {
                        long rem = deadline - System.nanoTime();
                        if (rem <= 0L) break;
                        WriteOp next = writeQueue.poll(rem, TimeUnit.NANOSECONDS);
                        if (next == null) break;
                        batch.add(next);
                        if (!(next instanceof PersistTransfer nextPt) || nextPt.durableFuture() != null) {
                            break;
                        }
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
                if (forceCoalesce) {
                    lastCoalesceFlushMs = System.currentTimeMillis();
                }
            } catch (InterruptedException ie) {
                if (closed.get()) break;
            } catch (Throwable unexpected) {
                logger.log(Level.SEVERE, "Unexpected error in AetherEconomy WAL writer loop", unexpected);
            }
        }

        // Final shutdown drain of coalesced audit buckets + WAL checkpoint
        try {
            if (!coalesceMap.isEmpty()) {
                flushCoalescedBuckets(coalesceMap, macroHourlyCache);
            }
            // Exit autoCommit=false (BEGIN IMMEDIATE) before running WAL checkpoint, otherwise SQLite returns SQLITE_LOCKED.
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
        // Split out TransactOps so custom SQL work runs isolated in its own transaction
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

        // Fold coalesced audit transfers ONCE outside the retry loop so SQL retries never double-count.
        foldAudit(transfers, coalesceMap);

        if (!transfers.isEmpty() || !prefs.isEmpty() || (flushCoalesce && !coalesceMap.isEmpty())) {
            SQLException lastErr = null;
            boolean ok = false;
            for (int attempt = 0; attempt <= MAX_RETRIES; attempt++) {
                try {
                    persistGroup(transfers, prefs, coalesceMap, macroHourlyCache, flushCoalesce);
                    ok = true;
                    break;
                } catch (SQLException ex) {
                    lastErr = ex;
                    rollbackQuietly();
                    if (attempt < MAX_RETRIES) {
                        sleepBackoff(attempt);
                    }
                }
            }
            if (ok) {
                committed(transfers);
                for (PersistTransfer pt : transfers) {
                    if (pt.durableFuture() != null) {
                        pt.durableFuture().complete(pt.receipt());
                    }
                }
            } else {
                throw new IllegalStateException("WAL retries exhausted", lastErr);
            }
        }

        for (TransactOp<?> to : transacts) {
            runTransactOp(to, macroHourlyCache);
        }
        for (FlushOp fo : flushes) {
            fo.done().complete(null);
        }
    }

    private static void foldAudit(List<PersistTransfer> transfers, Map<CoalesceKey, CoalesceBucket> coalesceMap) {
        for (PersistTransfer pt : transfers) {
            MultiLegTransfer tx = pt.transfer();
            if (!tx.coalesceAuditLog()) continue;
            long[] posts = pt.receipt().postBalancesMinor();
            for (int i = 0; i < tx.legs().size(); i++) {
                LedgerLeg leg = tx.legs().get(i);
                CoalesceKey ck = new CoalesceKey(leg.account(), leg.currency().ordinal(), tx.channel());
                CoalesceBucket b = coalesceMap.computeIfAbsent(ck, _ -> new CoalesceBucket());
                b.deltaMinor += leg.deltaMinor();
                b.lastBalanceAfter = posts[i];
                b.lastTsMs = pt.timestampMs();
                b.count++;
                b.lastTxId = tx.txId();
                b.actorUuid = tx.actorUuid();
            }
        }
    }

    private void persistGroup(
            List<PersistTransfer> transfers,
            List<PlayerPrefOp> prefs,
            Map<CoalesceKey, CoalesceBucket> coalesceMap,
            Map<MacroKey, BigInteger[]> macroHourlyCache,
            boolean flushCoalesce
    ) throws SQLException {
        List<CurrencySpec> specs = registry.all();

        // 1. Deduplicate account balance upserts across the entire batch & write ONLY dirty currencies
        Map<AccountId, AccountDirty> dedupAccounts = new LinkedHashMap<>();
        long maxTs = System.currentTimeMillis();
        for (PersistTransfer pt : transfers) {
            for (var entry : pt.updatedRealAccounts().entrySet()) {
                AccountId acc = entry.getKey();
                AccountDirty dirty = entry.getValue();
                AccountDirty existing = dedupAccounts.get(acc);
                if (existing == null) {
                    dedupAccounts.put(acc, new AccountDirty(
                            dirty.balances, dirty.dirtyMask,
                            dirty.extraDirty != null ? dirty.extraDirty.clone() : null));
                } else {
                    existing.mergeFrom(dirty);
                }
            }
            if (pt.timestampMs() > maxTs) maxTs = pt.timestampMs();
        }
        if (!dedupAccounts.isEmpty()) {
            psUpsertAccount.clearBatch();
            try {
                boolean anyAccount = false;
                for (var entry : dedupAccounts.entrySet()) {
                    AccountId acc = entry.getKey();
                    AccountDirty dirty = entry.getValue();
                    long mask = dirty.dirtyMask;
                    while (mask != 0L) {
                        int c = Long.numberOfTrailingZeros(mask);
                        mask &= mask - 1L;
                        bindAccountUpsert(psUpsertAccount, acc, specs.get(c).id().key(), dirty.balances[c], maxTs);
                        psUpsertAccount.addBatch();
                        anyAccount = true;
                    }
                    if (dirty.extraDirty != null) {
                        for (int i = 0; i < dirty.extraDirty.length; i++) {
                            if (dirty.extraDirty[i]) {
                                int c = 64 + i;
                                bindAccountUpsert(psUpsertAccount, acc, specs.get(c).id().key(), dirty.balances[c], maxTs);
                                psUpsertAccount.addBatch();
                                anyAccount = true;
                            }
                        }
                    }
                }
                if (anyAccount) psUpsertAccount.executeBatch();
            } finally {
                clearBatchQuietly(psUpsertAccount);
            }
        }

        // 2. Persist idempotency receipts (for non-coalesced transfers)
        if (!transfers.isEmpty()) {
            psInsertIdempotency.clearBatch();
            try {
                boolean any = false;
                for (PersistTransfer pt : transfers) {
                    if (!pt.transfer().coalesceAuditLog()) {
                        SqliteKeyCodec.bindUuid(psInsertIdempotency, 1, pt.transfer().txId());
                        psInsertIdempotency.setInt(2, fingerprint(pt.transfer()));
                        SqliteKeyCodec.bindLongArray(psInsertIdempotency, 3, pt.receipt().postBalancesMinor());
                        psInsertIdempotency.setLong(4, pt.timestampMs());
                        psInsertIdempotency.addBatch();
                        any = true;
                    }
                }
                if (any) psInsertIdempotency.executeBatch();
            } finally {
                clearBatchQuietly(psInsertIdempotency);
            }
        }

        // 3. Persist audit ledger rows (immediate + 10s coalesced when flushCoalesce is true)
        psInsertAudit.clearBatch();
        try {
            boolean anyAudit = false;
            for (PersistTransfer pt : transfers) {
                MultiLegTransfer tx = pt.transfer();
                if (tx.coalesceAuditLog()) continue;
                long[] posts = pt.receipt().postBalancesMinor();
                for (int i = 0; i < tx.legs().size(); i++) {
                    LedgerLeg leg = tx.legs().get(i);
                    bindAuditRow(psInsertAudit, tx.txId(), pt.timestampMs(), tx.channel().ordinal(),
                            leg.account(), leg.currency().key(), leg.deltaMinor(), posts[i],
                            tx.actorUuid(), tx.note());
                    psInsertAudit.addBatch();
                    anyAudit = true;
                }
            }
            if (flushCoalesce && !coalesceMap.isEmpty()) {
                for (var entry : coalesceMap.entrySet()) {
                    CoalesceKey ck = entry.getKey();
                    CoalesceBucket b = entry.getValue();
                    if (b.deltaMinor == 0L) continue;
                    bindAuditRow(psInsertAudit, b.lastTxId, b.lastTsMs, ck.channel().ordinal(),
                            ck.account(), specs.get(ck.currencyOrdinal()).id().key(), b.deltaMinor,
                            b.lastBalanceAfter, b.actorUuid, "coalesced:" + b.count);
                    psInsertAudit.addBatch();
                    anyAudit = true;
                }
            }
            if (anyAudit) psInsertAudit.executeBatch();
        } finally {
            clearBatchQuietly(psInsertAudit);
        }

        // 4. Update aethereco_macro_hourly using single-writer in-memory cache (SELECT only on cold cache miss)
        Map<MacroKey, BigInteger[]> pendingMacroUpdates = null;
        long maxHour = 0L;
        if (!transfers.isEmpty()) {
            Map<MacroKey, BigInteger[]> macroAgg = new HashMap<>();
            for (PersistTransfer pt : transfers) {
                long hour = pt.timestampMs() / 3_600_000L;
                if (hour > maxHour) maxHour = hour;
                int ch = pt.transfer().channel().ordinal();
                for (int c = 0; c < specs.size(); c++) {
                    long m = pt.mintByCurrency()[c];
                    long s = pt.sinkByCurrency()[c];
                    long p = pt.p2pByCurrency()[c];
                    if (m != 0L || s != 0L || p != 0L) {
                        var arr = macroAgg.computeIfAbsent(new MacroKey(specs.get(c).id().key(), hour, ch),
                                _ -> new BigInteger[]{BigInteger.ZERO, BigInteger.ZERO, BigInteger.ZERO});
                        if (m != 0L) arr[0] = arr[0].add(BigInteger.valueOf(m));
                        if (s != 0L) arr[1] = arr[1].add(BigInteger.valueOf(s));
                        if (p != 0L) arr[2] = arr[2].add(BigInteger.valueOf(p));
                    }
                }
            }
            if (!macroAgg.isEmpty()) {
                pendingMacroUpdates = new HashMap<>(macroAgg.size() * 2);
                psUpsertMacroHourly.clearBatch();
                try {
                    for (var entry : macroAgg.entrySet()) {
                        MacroKey k = entry.getKey();
                        BigInteger[] delta = entry.getValue();
                        BigInteger[] cur = macroHourlyCache.get(k);
                        if (cur == null) {
                            BigInteger curM = BigInteger.ZERO;
                            BigInteger curS = BigInteger.ZERO;
                            BigInteger curP = BigInteger.ZERO;
                            psSelectMacroHourly.setString(1, k.currency());
                            psSelectMacroHourly.setLong(2, k.hour());
                            psSelectMacroHourly.setInt(3, k.channel());
                            try (var rs = psSelectMacroHourly.executeQuery()) {
                                if (rs.next()) {
                                    curM = parseBigInt(rs.getString(1));
                                    curS = parseBigInt(rs.getString(2));
                                    curP = parseBigInt(rs.getString(3));
                                }
                            }
                            cur = new BigInteger[]{curM, curS, curP};
                        }
                        BigInteger[] next = new BigInteger[]{
                                cur[0].add(delta[0]),
                                cur[1].add(delta[1]),
                                cur[2].add(delta[2])
                        };
                        pendingMacroUpdates.put(k, next);
                        psUpsertMacroHourly.setString(1, k.currency());
                        psUpsertMacroHourly.setLong(2, k.hour());
                        psUpsertMacroHourly.setInt(3, k.channel());
                        psUpsertMacroHourly.setString(4, next[0].toString());
                        psUpsertMacroHourly.setString(5, next[1].toString());
                        psUpsertMacroHourly.setString(6, next[2].toString());
                        psUpsertMacroHourly.addBatch();
                    }
                    psUpsertMacroHourly.executeBatch();
                } finally {
                    clearBatchQuietly(psUpsertMacroHourly);
                }
            }
        }

        // 5. Player preference ops (reused PreparedStatements + binary UUID keys)
        if (!prefs.isEmpty()) {
            psUpsertPlayerName.clearBatch();
            psUpsertPlayerPref.clearBatch();
            try {
                boolean anyName = false;
                boolean anyPref = false;
                for (PlayerPrefOp po : prefs) {
                    if (po.payBlocked() == null) {
                        SqliteKeyCodec.bindUuid(psUpsertPlayerName, 1, po.uuid());
                        psUpsertPlayerName.setString(2, po.name());
                        psUpsertPlayerName.setLong(3, po.updatedAtMs());
                        psUpsertPlayerName.addBatch();
                        anyName = true;
                    } else {
                        SqliteKeyCodec.bindUuid(psUpsertPlayerPref, 1, po.uuid());
                        psUpsertPlayerPref.setString(2, po.name());
                        psUpsertPlayerPref.setInt(3, po.payBlocked() ? 1 : 0);
                        psUpsertPlayerPref.setLong(4, po.updatedAtMs());
                        psUpsertPlayerPref.addBatch();
                        anyPref = true;
                    }
                }
                if (anyName) psUpsertPlayerName.executeBatch();
                if (anyPref) psUpsertPlayerPref.executeBatch();
            } finally {
                clearBatchQuietly(psUpsertPlayerName);
                clearBatchQuietly(psUpsertPlayerPref);
            }
        }

        writeConnection.commit();
        // Publish in-memory writer caches ONLY after durable SQLite commit succeeds
        if (pendingMacroUpdates != null) {
            macroHourlyCache.putAll(pendingMacroUpdates);
            if (macroHourlyCache.size() > 64) {
                long keepFromHour = maxHour - 2L;
                macroHourlyCache.keySet().removeIf(k -> k.hour() < keepFromHour);
            }
        }
        if (flushCoalesce) {
            coalesceMap.clear();
        }
    }

    private void flushCoalescedBuckets(
            Map<CoalesceKey, CoalesceBucket> coalesceMap,
            Map<MacroKey, BigInteger[]> macroHourlyCache
    ) throws SQLException {
        persistGroup(List.of(), List.of(), coalesceMap, macroHourlyCache, true);
    }

    // LedgerWork discovers accounts dynamically. Never wait for a second stripe while
    // holding another in an unknown order. Abort on contention instead of deadlocking.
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
                // A later WAL batch must never overwrite this transaction with an older balance.
                if (state.pendingWrites != 0) throw new IllegalStateException("Pending WAL write, retry transaction");
                originals.put(key, state);
                return state;
            });
        }

        @Override public void close() {
            active = false;
            for (var lock : held.reversed()) lock.unlock();
        }
    }

    private <T> void runTransactOp(TransactOp<T> op, Map<MacroKey, BigInteger[]> macroHourlyCache) {
        T result;
        try (Transaction stage = new Transaction()) {
            result = op.work().execute(writeConnection, transfer -> {
                if (Thread.currentThread() != writerThread || !stage.active) {
                    throw new IllegalStateException("Transfer outside active LedgerWork");
                }
                TransferReceipt r = applyInMemory(transfer, null, stage);
                if (!r.success()) throw new com.aether.economy.ledger.LedgerRejected(r);
                return r;
            });
            Map<CoalesceKey, CoalesceBucket> audit = new HashMap<>();
            foldAudit(stage.writes, audit);
            persistGroup(stage.writes, List.of(), audit, macroHourlyCache, true);
            for (PersistTransfer write : stage.writes) {
                publish(write, stage.originals);
                if (!write.transfer().coalesceAuditLog()) persistedTxBloom.add(write.transfer().txId());
            }
            recentTxs.putAll(stage.receipts);
        } catch (Throwable ex) {
            rollbackQuietly();
            op.future().completeExceptionally(ex);
            return;
        }
        op.future().complete(result);
    }

    // ------------------------------------------------------------------ helpers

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
        AccountState loaded = loadOrCreateBalances(account);
        if (resident) {
            residentBalances.put(account, loaded);
        } else {
            offlineCache.put(account, loaded);
        }
        return loaded;
    }

    private AccountState loadOrCreateBalances(AccountId account) {
        int size = registry.size();
        long[] balances = new long[size];
        long persistedMask = 0L;
        boolean[] extraPersisted = null;
        AccountReader reader = readers[stripeIndex(account) % readers.length];
        synchronized (reader) {
            PreparedStatement psReadAccount = reader.statement();
            try {
                psReadAccount.setInt(1, account.type().ordinal());
                SqliteKeyCodec.bindOwnerKey(psReadAccount, 2, account.ownerKey());
                try (var rs = psReadAccount.executeQuery()) {
                    while (rs.next()) {
                        var specOpt = registry.find(rs.getString(1));
                        if (specOpt.isPresent()) {
                            int idx = specOpt.get().id().ordinal();
                            balances[idx] = rs.getLong(2);
                            if (idx < 64) {
                                persistedMask |= (1L << idx);
                            } else {
                                if (extraPersisted == null) extraPersisted = new boolean[size - 64];
                                extraPersisted[idx - 64] = true;
                            }
                        }
                    }
                }
            } catch (SQLException ex) {
                throw new IllegalStateException("Failed to load account " + account, ex);
            }
        }
        AccountState state = new AccountState(balances, persistedMask, extraPersisted);
        if (account.type() == AccountType.PLAYER) {
            List<CurrencySpec> specs = registry.all();
            for (int c = 0; c < size; c++) {
                if (!state.isPersisted(c) && specs.get(c).defaultBalanceMinor() > 0L) {
                    balances[c] = specs.get(c).defaultBalanceMinor();
                }
            }
        }
        return state;
    }

    private @Nullable CachedTx lookupPersistedTx(UUID txId) {
        synchronized (readLock) {
            try {
                SqliteKeyCodec.bindUuid(psReadIdempotency, 1, txId);
                try (var rs = psReadIdempotency.executeQuery()) {
                    if (rs.next()) {
                        int fp = rs.getInt(1);
                        long[] posts = SqliteKeyCodec.readLongArray(rs, 2);
                        return new CachedTx(fp, TransferReceipt.ok(txId, posts));
                    }
                }
            } catch (SQLException ex) {
                throw new IllegalStateException("Cannot verify transaction " + txId, ex);
            }
        }
        return null;
    }

    private void enqueuePlayerPref(UUID uuid, String name, @Nullable Boolean payBlocked) {
        if (!enqueue(new PlayerPrefOp(uuid, name == null ? "" : name, payBlocked, System.currentTimeMillis()))) {
            throw new IllegalStateException("Ledger unavailable", writerFailure);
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

    private static boolean isRealAccount(AccountType type) {
        return type == AccountType.PLAYER || type == AccountType.ISLAND || type == AccountType.ESCROW;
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

    private static int fingerprint(MultiLegTransfer tx) {
        int h = tx.channel().ordinal() * 31 + tx.sourcePlugin().hashCode();
        for (LedgerLeg leg : tx.legs()) {
            h = h * 31 + leg.account().hashCode();
            h = h * 31 + leg.currency().ordinal();
            h = h * 31 + Long.hashCode(leg.deltaMinor());
        }
        return h;
    }

    private void bindAccountUpsert(PreparedStatement ps, AccountId acc, String currencyKey,
                                   long balanceMinor, long updatedAtMs) throws SQLException {
        ps.setInt(1, acc.type().ordinal());
        SqliteKeyCodec.bindOwnerKey(ps, 2, acc.ownerKey());
        ps.setString(3, currencyKey);
        ps.setLong(4, balanceMinor);
        ps.setLong(5, updatedAtMs);
    }

    private void bindAuditRow(PreparedStatement ps, UUID txId, long tsMs, int channel,
                              AccountId account, String currencyKey, long delta, long post,
                              @Nullable UUID actorUuid, @Nullable String note) throws SQLException {
        SqliteKeyCodec.bindUuid(ps, 1, txId);
        ps.setLong(2, tsMs);
        ps.setInt(3, channel);
        ps.setInt(4, account.type().ordinal());
        SqliteKeyCodec.bindOwnerKey(ps, 5, account.ownerKey());
        ps.setString(6, currencyKey);
        ps.setLong(7, delta);
        ps.setLong(8, post);
        SqliteKeyCodec.bindNullableUuid(ps, 9, actorUuid);
        if (note != null) ps.setString(10, note);
        else ps.setNull(10, Types.VARCHAR);
    }

    private static void clearBatchQuietly(PreparedStatement ps) {
        try {
            ps.clearBatch();
        } catch (SQLException ignored) {
        }
    }

    private static long saturatingAdd(long a, long b) {
        long r = a + b;
        return ((a ^ r) & (b ^ r)) < 0 ? Long.MAX_VALUE : r;
    }

    private static java.math.BigInteger parseBigInt(@Nullable String text) {
        if (text == null || text.isBlank()) return java.math.BigInteger.ZERO;
        try {
            return new java.math.BigInteger(text.trim());
        } catch (NumberFormatException ex) {
            return java.math.BigInteger.ZERO;
        }
    }

    private static long clampedLong(@Nullable String text) {
        var bi = parseBigInt(text);
        if (bi.compareTo(java.math.BigInteger.valueOf(Long.MAX_VALUE)) >= 0) return Long.MAX_VALUE;
        if (bi.compareTo(java.math.BigInteger.valueOf(Long.MIN_VALUE)) <= 0) return Long.MIN_VALUE;
        return bi.longValue();
    }

    private void rollbackQuietly() {
        try {
            writeConnection.rollback();
        } catch (SQLException ignored) {
        }
    }

    private static void sleepBackoff(int attempt) {
        try {
            Thread.sleep(25L << Math.min(attempt, 5));
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }

    private static void closeQuietly(@Nullable AutoCloseable resource) {
        if (resource == null) return;
        try {
            resource.close();
        } catch (Exception ignored) {
        }
    }

    public Path databasePath() {
        return databasePath;
    }

    @Override
    public void close() {
        admission.writeLock().lock();
        try {
            if (!closed.compareAndSet(false, true)) return;
        } finally {
            admission.writeLock().unlock();
        }
        if (Thread.currentThread() == writerThread) return;
        // Large accepted bursts may need multiple group commits. Allow continued progress
        // while bounding both a stalled writer and the total shutdown duration.
        long start = System.nanoTime();
        long lastProgress = start;
        long observed = completedBatches;
        try {
            while (writerThread.isAlive()) {
                writerThread.join(250);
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
        if (writerThread.isAlive()) {
            throw new IllegalStateException("Ledger drain timed out with " + writeQueue.size() + " queued operations");
        }
    }

    private void closeConnections() {
        synchronized (readLock) {
            closeQuietly(psReadIdempotency);
            for (var reader : readers) closeQuietly(reader);
            closeQuietly(readConnection);
        }
        closeQuietly(psUpsertPlayerPref);
        closeQuietly(psUpsertPlayerName);
        closeQuietly(psUpsertMacroHourly);
        closeQuietly(psSelectMacroHourly);
        closeQuietly(psInsertAudit);
        closeQuietly(psInsertIdempotency);
        closeQuietly(psUpsertAccount);
        closeQuietly(writeConnection);
    }
}
