package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.AccountType;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyReports;
import com.aether.economy.ledger.TxChannel;
import org.jetbrains.annotations.Nullable;

import java.math.BigInteger;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * High-performance SQLite WAL reporting engine with a persistent read-only connection,
 * 30-second cached leaderboard snapshots with player name resolution, and O(hours) macro queries
 * backed by {@code aethereco_macro_hourly}.
 */
public final class SqliteEconomyReports implements EconomyReports, AutoCloseable {

    private static final int PAGE_SIZE = 10;
    private static final long BALTOP_CACHE_TTL_MS = 30_000L;
    private static final int BALTOP_MAX_ENTRIES = 1_000;

    private final Path databasePath;
    private volatile CurrencyRegistry currencies;
    private final @Nullable SqliteLedger ledger;
    private final ExecutorService reader;
    private final Connection readConnection;
    private final PreparedStatement psSupplyLimbs;
    private final PreparedStatement psMacroHourly;
    private final PreparedStatement psLeaderboard;
    private final PreparedStatement psHistory;
    private final ConcurrentHashMap<Integer, CachedLeaderboard> leaderboardCache = new ConcurrentHashMap<>();

    private final ConcurrentHashMap<Integer, CompletableFuture<List<Balance>>> refreshes = new ConcurrentHashMap<>();

    private record CachedLeaderboard(long expiresAtMs, List<Balance> entries) {}

    public SqliteEconomyReports(Path databasePath, CurrencyRegistry currencies) {
        this(databasePath, currencies, null);
    }

    public SqliteEconomyReports(Path databasePath, CurrencyRegistry currencies, @Nullable SqliteLedger ledger) {
        this.databasePath = Objects.requireNonNull(databasePath, "databasePath");
        this.currencies = Objects.requireNonNull(currencies, "currencies");
        this.ledger = ledger;
        this.reader = Executors.newSingleThreadExecutor(
                Thread.ofPlatform().daemon(true).name("AetherEconomy-Reports").factory());
        Connection conn = null;
        PreparedStatement supplyLimbs = null;
        PreparedStatement macroHourly = null;
        PreparedStatement leaderboard = null;
        PreparedStatement history = null;
        try {
            conn = openReadOnly(databasePath);
            supplyLimbs = conn.prepareStatement("""
                    SELECT COALESCE(SUM(balance_minor & 16777215), 0),
                           COALESCE(SUM((balance_minor >> 24) & 1048575), 0),
                           COALESCE(SUM(balance_minor >> 44), 0)
                    FROM aethereco_accounts
                    WHERE account_type IN (0, 1, 2) AND currency_key = ?
                    """);
            macroHourly = conn.prepareStatement("""
                    SELECT channel, mint_minor, sink_minor, p2p_volume_minor
                    FROM aethereco_macro_hourly
                    WHERE currency_key = ? AND bucket_hour >= ?
                    """);
            leaderboard = conn.prepareStatement("""
                    SELECT a.owner_key, a.balance_minor, p.player_name
                    FROM aethereco_accounts a
                    LEFT JOIN aethereco_player_prefs p ON p.player_uuid = a.owner_key
                    WHERE a.account_type = ? AND a.currency_key = ? AND a.balance_minor > 0
                    ORDER BY a.balance_minor DESC, a.owner_key ASC
                    LIMIT ?
                    """);
            history = conn.prepareStatement("""
                    SELECT seq_id, tx_id, ts_ms, channel, account_type, owner_key, currency_key,
                           delta_minor, balance_after, actor_uuid, note
                    FROM aethereco_ledger
                    WHERE account_type = ? AND owner_key = ?
                    ORDER BY ts_ms DESC, seq_id DESC
                    LIMIT ? OFFSET ?
                    """);
        } catch (SQLException ex) {
            closeQuietly(history);
            closeQuietly(leaderboard);
            closeQuietly(macroHourly);
            closeQuietly(supplyLimbs);
            closeQuietly(conn);
            this.reader.shutdownNow();
            throw new IllegalStateException("Failed to open read-only economy report connection", ex);
        }
        this.readConnection = conn;
        this.psSupplyLimbs = supplyLimbs;
        this.psMacroHourly = macroHourly;
        this.psLeaderboard = leaderboard;
        this.psHistory = history;
    }

    private static Connection openReadOnly(Path databasePath) throws SQLException {
        Connection conn = DriverManager.getConnection("jdbc:sqlite:" + databasePath.toAbsolutePath());
        try (var st = conn.createStatement()) {
            st.execute("PRAGMA busy_timeout=5000");
            st.execute("PRAGMA temp_store=MEMORY");
            st.execute("PRAGMA mmap_size=268435456");
            st.execute("PRAGMA cache_size=-32768");
            st.execute("PRAGMA query_only=ON");
        }
        return conn;
    }

    void updateCurrencies(CurrencyRegistry updated) {
        this.currencies = Objects.requireNonNull(updated, "updated");
    }

    private CurrencyRegistry activeCurrencies() {
        return ledger != null ? ledger.currencies() : currencies;
    }

    public @Nullable Balance topCached(CurrencyId currency, int rankOneBased) {
        if (rankOneBased < 1) return null;
        CachedLeaderboard cached = leaderboardCache.get(currency.ordinal());
        if (cached == null || System.currentTimeMillis() > cached.expiresAtMs()) {
            if (!refreshes.containsKey(currency.ordinal())) leaderboard(currency, 1);
            if (cached == null) return null;
        }
        int idx = rankOneBased - 1;
        return idx < cached.entries().size() ? cached.entries().get(idx) : null;
    }

    @Override
    public CompletionStage<Snapshot> snapshot(CurrencyId currency, Instant since) {
        CurrencySpec spec = activeCurrencies().require(currency);
        long minHour = Math.max(0L, since.toEpochMilli() / 3_600_000L);
        return CompletableFuture.supplyAsync(() -> querySnapshot(spec, minHour), reader);
    }

    @Override
    public CompletionStage<List<Balance>> leaderboard(CurrencyId currency, int page) {
        CurrencySpec spec = activeCurrencies().require(currency);
        int safePage = Math.max(1, page);
        CachedLeaderboard cached = leaderboardCache.get(spec.id().ordinal());
        long now = System.currentTimeMillis();
        if (cached != null && now < cached.expiresAtMs()) {
            return CompletableFuture.completedFuture(slicePage(cached.entries(), safePage));
        }
        int key = spec.id().ordinal();
        var pending = refreshes.computeIfAbsent(key, ignored -> CompletableFuture.supplyAsync(() -> {
            CachedLeaderboard current = leaderboardCache.get(key);
            if (current != null && System.currentTimeMillis() < current.expiresAtMs()) return current.entries();
            List<Balance> fresh = queryLeaderboard(spec);
            leaderboardCache.put(key, new CachedLeaderboard(System.currentTimeMillis() + BALTOP_CACHE_TTL_MS, fresh));
            return fresh;
        }, reader));
        pending.whenComplete((result, failure) -> refreshes.remove(key, pending));
        return pending.thenApply(entries -> slicePage(entries, safePage));
    }

    @Override
    public CompletionStage<List<LedgerEntry>> playerHistory(UUID playerUuid, int page, int pageSize) {
        Objects.requireNonNull(playerUuid, "playerUuid");
        int limit = Math.max(1, Math.min(50, pageSize));
        int offset = Math.max(0, page - 1) * limit;
        return CompletableFuture.supplyAsync(() -> queryHistory(playerUuid, limit, offset), reader);
    }

    private Snapshot querySnapshot(CurrencySpec spec, long minHour) {
        if (ledger != null) {
            ledger.flush().join();
        }
        BigInteger supply;
        Map<TxChannel, Flow> channels = new EnumMap<>(TxChannel.class);
        try {
            if (ledger != null) {
                // O(1) exact in-memory supply accumulator (zero full-table scan or per-row BigInteger allocation)
                supply = ledger.exactCirculatingSupply(spec.id());
            } else {
                // Standalone fallback: 3-limb bit-split SUM inside SQLite (1 row returned, zero 64-bit overflow)
                psSupplyLimbs.setString(1, spec.id().key());
                try (var rs = psSupplyLimbs.executeQuery()) {
                    supply = rs.next()
                            ? SqliteKeyCodec.exactSumFromLimbs(rs.getLong(1), rs.getLong(2), rs.getLong(3))
                            : BigInteger.ZERO;
                }
            }
            TxChannel[] allChannels = TxChannel.values();
            psMacroHourly.setString(1, spec.id().key());
            psMacroHourly.setLong(2, minHour);
            try (var rs = psMacroHourly.executeQuery()) {
                while (rs.next()) {
                    int chOrd = rs.getInt(1);
                    if (chOrd < 0 || chOrd >= allChannels.length) continue;
                    BigInteger mint = parseBigInt(rs.getString(2));
                    BigInteger sink = parseBigInt(rs.getString(3));
                    BigInteger p2p = parseBigInt(rs.getString(4));
                    if (mint.signum() != 0 || sink.signum() != 0 || p2p.signum() != 0) {
                        TxChannel ch = allChannels[chOrd];
                        Flow prev = channels.get(ch);
                        channels.put(ch, prev == null
                                ? new Flow(mint, sink, p2p)
                                : new Flow(prev.faucet().add(mint), prev.sink().add(sink), prev.p2p().add(p2p)));
                    }
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to read macro snapshot", ex);
        }
        return new Snapshot(supply, channels);
    }

    private List<Balance> queryLeaderboard(CurrencySpec spec) {
        if (ledger != null) {
            ledger.flush().join();
        }
        List<Balance> out = new ArrayList<>();
        try {
            psLeaderboard.setInt(1, AccountType.PLAYER.ordinal());
            psLeaderboard.setString(2, spec.id().key());
            psLeaderboard.setInt(3, BALTOP_MAX_ENTRIES);
            try (var rs = psLeaderboard.executeQuery()) {
                while (rs.next()) {
                    UUID uuid = SqliteKeyCodec.readUuid(rs, 1);
                    if (uuid == null) continue;
                    long bal = rs.getLong(2);
                    String name = resolveName(uuid, rs.getString(3));
                    out.add(new Balance(uuid, name, bal));
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to query leaderboard", ex);
        }
        return List.copyOf(out);
    }

    private List<LedgerEntry> queryHistory(UUID playerUuid, int limit, int offset) {
        if (ledger != null) {
            ledger.flush().join();
        }
        List<LedgerEntry> out = new ArrayList<>(limit);
        TxChannel[] channels = TxChannel.values();
        AccountType[] types = AccountType.values();
        try {
            psHistory.setInt(1, AccountType.PLAYER.ordinal());
            SqliteKeyCodec.bindUuid(psHistory, 2, playerUuid);
            psHistory.setInt(3, limit);
            psHistory.setInt(4, offset);
            try (var rs = psHistory.executeQuery()) {
                while (rs.next()) {
                    int chOrd = rs.getInt(4);
                    int typeOrd = rs.getInt(5);
                    if (chOrd < 0 || chOrd >= channels.length || typeOrd < 0 || typeOrd >= types.length) continue;
                    var specOpt = activeCurrencies().find(rs.getString(7));
                    if (specOpt.isEmpty()) continue;
                    UUID txId = SqliteKeyCodec.readUuid(rs, 2);
                    if (txId == null) continue;
                    UUID actor = SqliteKeyCodec.readUuid(rs, 10);
                    out.add(new LedgerEntry(
                            rs.getLong(1),
                            txId,
                            rs.getLong(3),
                            channels[chOrd],
                            new AccountId(types[typeOrd], SqliteKeyCodec.readOwnerKey(rs, 6)),
                            specOpt.get().id(),
                            rs.getLong(8),
                            rs.getLong(9),
                            actor,
                            rs.getString(11)
                    ));
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to query player ledger history", ex);
        }
        return out;
    }

    private static BigInteger parseBigInt(@Nullable String text) {
        if (text == null || text.isBlank()) return BigInteger.ZERO;
        try {
            return new BigInteger(text.trim());
        } catch (NumberFormatException ex) {
            return BigInteger.ZERO;
        }
    }

    private String resolveName(UUID uuid, @Nullable String dbName) {
        if (dbName != null && !dbName.isBlank()) return dbName;
        if (ledger != null) {
            String cached = ledger.cachedPlayerName(uuid);
            if (cached != null && !cached.isBlank()) return cached;
        }
        return uuid.toString().substring(0, 8);
    }

    private static List<Balance> slicePage(List<Balance> all, int page) {
        if ((long) (page - 1) * PAGE_SIZE >= all.size()) return List.of();
        int start = (page - 1) * PAGE_SIZE;
        return all.subList(start, Math.min(all.size(), start + PAGE_SIZE));
    }

    public void invalidateLeaderboard(CurrencyId currency) {
        leaderboardCache.remove(currency.ordinal());
    }

    private static void closeQuietly(@Nullable AutoCloseable resource) {
        if (resource == null) return;
        try {
            resource.close();
        } catch (Exception ignored) {
        }
    }

    @Override
    public void close() {
        reader.shutdown();
        try {
            reader.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        closeQuietly(psHistory);
        closeQuietly(psLeaderboard);
        closeQuietly(psMacroHourly);
        closeQuietly(psSupplyLimbs);
        closeQuietly(readConnection);
    }
}
