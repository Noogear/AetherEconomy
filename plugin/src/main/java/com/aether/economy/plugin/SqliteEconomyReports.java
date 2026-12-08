package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.AccountType;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyReports;
import com.aether.economy.ledger.TxChannel;
import org.bukkit.Bukkit;
import org.bukkit.OfflinePlayer;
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
    private final CurrencyRegistry currencies;
    private final @Nullable SqliteLedger ledger;
    private final ExecutorService reader;
    private final Connection readConnection;
    private final ConcurrentHashMap<Integer, CachedLeaderboard> leaderboardCache = new ConcurrentHashMap<>();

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
        try {
            this.readConnection = openReadOnly(databasePath);
        } catch (SQLException ex) {
            this.reader.shutdownNow();
            throw new IllegalStateException("Failed to open read-only economy report connection", ex);
        }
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

    public @Nullable Balance topCached(CurrencyId currency, int rankOneBased) {
        if (rankOneBased < 1) return null;
        CachedLeaderboard cached = leaderboardCache.get(currency.ordinal());
        if (cached == null || System.currentTimeMillis() > cached.expiresAtMs()) {
            leaderboard(currency, 1); // trigger async refresh
            if (cached == null) return null;
        }
        int idx = rankOneBased - 1;
        return idx < cached.entries().size() ? cached.entries().get(idx) : null;
    }

    @Override
    public CompletionStage<Snapshot> snapshot(CurrencyId currency, Instant since) {
        CurrencySpec spec = currencies.require(currency);
        long minHour = Math.max(0L, since.toEpochMilli() / 3_600_000L);
        return CompletableFuture.supplyAsync(() -> querySnapshot(spec, minHour), reader);
    }

    @Override
    public CompletionStage<List<Balance>> leaderboard(CurrencyId currency, int page) {
        CurrencySpec spec = currencies.require(currency);
        int safePage = Math.max(1, page);
        CachedLeaderboard cached = leaderboardCache.get(spec.id().ordinal());
        long now = System.currentTimeMillis();
        if (cached != null && now < cached.expiresAtMs()) {
            return CompletableFuture.completedFuture(slicePage(cached.entries(), safePage));
        }
        return CompletableFuture.supplyAsync(() -> {
            List<Balance> fresh = queryLeaderboard(spec);
            leaderboardCache.put(spec.id().ordinal(), new CachedLeaderboard(System.currentTimeMillis() + BALTOP_CACHE_TTL_MS, fresh));
            return slicePage(fresh, safePage);
        }, reader);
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
        BigInteger supply = BigInteger.ZERO;
        Map<TxChannel, Flow> channels = new EnumMap<>(TxChannel.class);
        try {
            try (PreparedStatement ps = readConnection.prepareStatement("""
                    SELECT balance_minor FROM aethereco_accounts
                    WHERE account_type IN (0, 1, 2) AND currency_key = ?
                    """)) {
                ps.setString(1, spec.id().key());
                try (var rs = ps.executeQuery()) {
                    while (rs.next()) {
                        supply = supply.add(BigInteger.valueOf(rs.getLong(1)));
                    }
                }
            }
            TxChannel[] allChannels = TxChannel.values();
            try (PreparedStatement ps = readConnection.prepareStatement("""
                    SELECT channel, mint_minor, sink_minor, p2p_volume_minor
                    FROM aethereco_macro_hourly
                    WHERE currency_key = ? AND bucket_hour >= ?
                    """)) {
                ps.setString(1, spec.id().key());
                ps.setLong(2, minHour);
                try (var rs = ps.executeQuery()) {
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
        try (PreparedStatement ps = readConnection.prepareStatement("""
                SELECT a.owner_key, a.balance_minor, p.player_name
                FROM aethereco_accounts a
                LEFT JOIN aethereco_player_prefs p ON p.player_uuid = a.owner_key
                WHERE a.account_type = ? AND a.currency_key = ? AND a.balance_minor > 0
                ORDER BY a.balance_minor DESC, a.owner_key ASC
                LIMIT ?
                """)) {
            ps.setInt(1, AccountType.PLAYER.ordinal());
            ps.setString(2, spec.id().key());
            ps.setInt(3, BALTOP_MAX_ENTRIES);
            try (var rs = ps.executeQuery()) {
                while (rs.next()) {
                    UUID uuid;
                    try {
                        uuid = UUID.fromString(rs.getString(1));
                    } catch (IllegalArgumentException ignored) {
                        continue;
                    }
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
        try (PreparedStatement ps = readConnection.prepareStatement("""
                SELECT seq_id, tx_id, ts_ms, channel, account_type, owner_key, currency_key,
                       delta_minor, balance_after, actor_uuid, note
                FROM aethereco_ledger
                WHERE account_type = ? AND owner_key = ?
                ORDER BY ts_ms DESC, seq_id DESC
                LIMIT ? OFFSET ?
                """)) {
            ps.setInt(1, AccountType.PLAYER.ordinal());
            ps.setString(2, playerUuid.toString());
            ps.setInt(3, limit);
            ps.setInt(4, offset);
            try (var rs = ps.executeQuery()) {
                while (rs.next()) {
                    int chOrd = rs.getInt(4);
                    int typeOrd = rs.getInt(5);
                    if (chOrd < 0 || chOrd >= channels.length || typeOrd < 0 || typeOrd >= types.length) continue;
                    var specOpt = currencies.find(rs.getString(7));
                    if (specOpt.isEmpty()) continue;
                    String actorRaw = rs.getString(10);
                    UUID actor = actorRaw != null && !actorRaw.isBlank() ? UUID.fromString(actorRaw) : null;
                    out.add(new LedgerEntry(
                            rs.getLong(1),
                            UUID.fromString(rs.getString(2)),
                            rs.getLong(3),
                            channels[chOrd],
                            new AccountId(types[typeOrd], rs.getString(6)),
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
        if (Bukkit.getServer() != null) {
            OfflinePlayer op = Bukkit.getOfflinePlayer(uuid);
            if (op.getName() != null && !op.getName().isBlank()) {
                return op.getName();
            }
        }
        return uuid.toString().substring(0, 8);
    }

    private static List<Balance> slicePage(List<Balance> all, int page) {
        int start = (page - 1) * PAGE_SIZE;
        if (start >= all.size()) return List.of();
        return all.subList(start, Math.min(all.size(), start + PAGE_SIZE));
    }

    public void invalidateLeaderboard(CurrencyId currency) {
        leaderboardCache.remove(currency.ordinal());
    }

    @Override
    public void close() {
        reader.shutdown();
        try {
            reader.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        try {
            readConnection.close();
        } catch (SQLException ignored) {
        }
    }
}
