package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.AccountType;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.TransferReceipt;
import com.aether.economy.ledger.TxChannel;
import com.aether.economy.plugin.LedgerPersistenceCodec.AccountState;
import com.aether.economy.plugin.LedgerPersistenceCodec.CachedTx;
import org.jetbrains.annotations.Nullable;

import java.math.BigInteger;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Read-only SQLite query helper for {@link SqliteLedger}: startup counter/Bloom/pref bootstrapping,
 * striped cold-account loading, and synchronous idempotency verification.
 */
final class LedgerQueryHelper {

    private static final int ACCOUNT_READER_COUNT = 4;

    private record AccountReader(Connection connection, PreparedStatement statement) implements AutoCloseable {
        @Override
        public synchronized void close() {
            LedgerSchema.closeQuietly(statement);
            LedgerSchema.closeQuietly(connection);
        }
    }

    private final Connection readConnection;
    private final AccountReader[] readers = new AccountReader[ACCOUNT_READER_COUNT];
    private final Object readLock = new Object();

    LedgerQueryHelper(String jdbcUrl) throws SQLException {
        Connection conn = LedgerSchema.openConnection(jdbcUrl, true);
        try {
            for (int i = 0; i < readers.length; i++) {
                Connection readerConn = LedgerSchema.openConnection(jdbcUrl, true);
                try {
                    readers[i] = new AccountReader(readerConn, readerConn.prepareStatement(LedgerSchema.READ_ACCOUNT_SQL));
                } catch (SQLException failure) {
                    LedgerSchema.closeQuietly(readerConn);
                    throw failure;
                }
            }
        } catch (SQLException ex) {
            for (var reader : readers) LedgerSchema.closeQuietly(reader);
            LedgerSchema.closeQuietly(conn);
            throw ex;
        }
        this.readConnection = conn;
    }

    PreparedStatement prepareIdempotencyStatement() throws SQLException {
        return readConnection.prepareStatement(LedgerSchema.READ_IDEMPOTENCY_SQL);
    }

    void bootstrapCountersAndPrefs(
            CurrencyRegistry registry,
            LedgerMetricsWindow metrics,
            TxIdBloomFilter persistedTxBloom,
            ConcurrentHashMap<UUID, String> playerNames,
            Set<UUID> payBlockedPlayers
    ) throws SQLException {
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
                    metrics.setExactSupply(specOpt.get().id().ordinal(), exact);
                }
            }
        }
        // Load last 24h macro hourly aggregates into O(1) counters
        long minHour = (System.currentTimeMillis() / LedgerMetricsWindow.MILLIS_PER_HOUR) - 23L;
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
                        metrics.addFlow(c, ch, rs.getLong(6),
                                LedgerPersistenceCodec.clampedLong(rs.getString(3)),
                                LedgerPersistenceCodec.clampedLong(rs.getString(4)),
                                LedgerPersistenceCodec.clampedLong(rs.getString(5)));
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

    AccountState loadOrCreateBalances(AccountId account, int stripeIndex, CurrencyRegistry registry) {
        int size = registry.size();
        long[] balances = new long[size];
        long persistedMask = 0L;
        boolean[] extraPersisted = null;
        AccountReader reader = readers[stripeIndex % readers.length];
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

    @Nullable CachedTx lookupPersistedTx(UUID txId, PreparedStatement psReadIdempotency) {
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

    void close(@Nullable PreparedStatement psReadIdempotency) {
        synchronized (readLock) {
            LedgerSchema.closeQuietly(psReadIdempotency);
            for (var reader : readers) LedgerSchema.closeQuietly(reader);
            LedgerSchema.closeQuietly(readConnection);
        }
    }
}
