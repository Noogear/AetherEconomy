package com.aether.economy.plugin;

import org.jetbrains.annotations.Nullable;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Properties;

/**
 * SQLite WAL connection factory, DDL schema bootstrap, and canonical SQL statements for {@link SqliteLedger}.
 */
final class LedgerSchema {

    static final String UPSERT_ACCOUNT_SQL = """
            INSERT INTO aethereco_accounts (account_type, owner_key, currency_key, balance_minor, updated_at_ms)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(account_type, owner_key, currency_key)
            DO UPDATE SET balance_minor = excluded.balance_minor, updated_at_ms = excluded.updated_at_ms
            """;

    static final String INSERT_IDEMPOTENCY_SQL = """
            INSERT OR IGNORE INTO aethereco_tx_idempotency (tx_id, fingerprint, post_balances, ts_ms)
            VALUES (?, ?, ?, ?)
            """;

    static final String INSERT_AUDIT_SQL = """
            INSERT INTO aethereco_ledger
            (tx_id, ts_ms, channel, account_type, owner_key, currency_key, delta_minor, balance_after, actor_uuid, note)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    static final String SELECT_MACRO_HOURLY_SQL = """
            SELECT mint_minor, sink_minor, p2p_volume_minor FROM aethereco_macro_hourly
            WHERE currency_key = ? AND bucket_hour = ? AND channel = ?
            """;

    static final String UPSERT_MACRO_HOURLY_SQL = """
            INSERT INTO aethereco_macro_hourly (currency_key, bucket_hour, channel, mint_minor, sink_minor, p2p_volume_minor)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(currency_key, bucket_hour, channel) DO UPDATE SET
                mint_minor = excluded.mint_minor,
                sink_minor = excluded.sink_minor,
                p2p_volume_minor = excluded.p2p_volume_minor
            """;

    static final String UPSERT_PLAYER_NAME_SQL = """
            INSERT INTO aethereco_player_prefs (player_uuid, player_name, pay_blocked, updated_at_ms)
            VALUES (?, ?, 0, ?)
            ON CONFLICT(player_uuid) DO UPDATE SET player_name = excluded.player_name, updated_at_ms = excluded.updated_at_ms
            """;

    static final String UPSERT_PLAYER_PREF_SQL = """
            INSERT INTO aethereco_player_prefs (player_uuid, player_name, pay_blocked, updated_at_ms)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(player_uuid) DO UPDATE SET player_name = excluded.player_name,
                pay_blocked = excluded.pay_blocked, updated_at_ms = excluded.updated_at_ms
            """;

    static final String READ_ACCOUNT_SQL =
            "SELECT currency_key, balance_minor FROM aethereco_accounts WHERE account_type = ? AND owner_key = ?";

    static final String READ_IDEMPOTENCY_SQL =
            "SELECT fingerprint, post_balances FROM aethereco_tx_idempotency WHERE tx_id = ?";

    private LedgerSchema() {}

    static Connection openConnection(String jdbcUrl, boolean readOnly) throws SQLException {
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

    static void initSchema(Connection writeConnection) throws SQLException {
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

    static void clearBatchQuietly(PreparedStatement ps) {
        try {
            ps.clearBatch();
        } catch (SQLException ignored) {
        }
    }

    static void closeQuietly(@Nullable AutoCloseable resource) {
        if (resource == null) return;
        try {
            resource.close();
        } catch (Exception ignored) {
        }
    }
}
