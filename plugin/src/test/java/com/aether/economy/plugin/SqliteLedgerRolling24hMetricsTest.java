package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.MacroSnapshot;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.ledger.TxChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.List;
import java.util.UUID;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * P0-14b regression suite: verifies the 24-hour rolling hourly ring metrics window expires stale
 * slots even when idle, overwrites wrapped slots cleanly, ignores delayed out-of-order writes,
 * and filters expired hours when bootstrapping {@link SqliteLedger} from {@code aethereco_macro_hourly}.
 */
class SqliteLedgerRolling24hMetricsTest {

    private final CurrencyId coins = new CurrencyId(0, "coins");
    private final AccountId mint = AccountId.systemMint("p0-14b");
    private final AccountId sink = AccountId.taxSink("p0-14b");
    private final AccountId alice = AccountId.player(UUID.randomUUID());
    private final AccountId bob = AccountId.player(UUID.randomUUID());

    @TempDir Path directory;

    @Test
    void hourlyRingWindowExpiresStaleBucketsWhenIdleAndResetsWrappedSlots() {
        var window = new LedgerMetricsWindow(1);
        int admin = TxChannel.ADMIN.ordinal();
        int pay = TxChannel.PLAYER_PAY.ordinal();

        // Hour 1000: mint 100, sink 20
        window.addFlow(0, admin, 1000L, 100L, 20L, 0L);
        // Hour 1012: p2p 50
        window.addFlow(0, pay, 1012L, 0L, 0L, 50L);
        // Hour 1023: mint 300, sink 40
        window.addFlow(0, admin, 1023L, 300L, 40L, 0L);

        // At hour 1023, all three buckets fall in (999, 1023]
        MacroSnapshot at1023 = window.macroSnapshotAtHour(coins, 1023L);
        assertEquals(400L, at1023.totalMint24hMinor());
        assertEquals(60L, at1023.totalSink24hMinor());
        assertEquals(50L, at1023.p2pVolume24hMinor());

        // At hour 1024 (idle — no new writes!), hour 1000 has aged out of the 24h window
        MacroSnapshot at1024 = window.macroSnapshotAtHour(coins, 1024L);
        assertEquals(300L, at1024.totalMint24hMinor());
        assertEquals(40L, at1024.totalSink24hMinor());
        assertEquals(50L, at1024.p2pVolume24hMinor());

        // Writing hour 1024 reuses slot (1024 % 24 == 1000 % 24) and resets instead of accumulating old hour 1000
        window.addFlow(0, admin, 1024L, 15L, 5L, 0L);
        // Late out-of-order write for expired hour 1000 must be ignored
        window.addFlow(0, admin, 1000L, 9_999L, 9_999L, 9_999L);

        MacroSnapshot afterWrap = window.macroSnapshotAtHour(coins, 1024L);
        assertEquals(315L, afterWrap.totalMint24hMinor());
        assertEquals(45L, afterWrap.totalSink24hMinor());
        assertEquals(50L, afterWrap.p2pVolume24hMinor());

        // Completely idle 24 hours later (hour 1048): all 24h flows expire to 0
        MacroSnapshot at1048 = window.macroSnapshotAtHour(coins, 1048L);
        assertEquals(0L, at1048.totalMint24hMinor());
        assertEquals(0L, at1048.totalSink24hMinor());
        assertEquals(0L, at1048.p2pVolume24hMinor());
        assertTrue(at1048.channels24h().isEmpty());
    }

    @Test
    void sqliteLedgerTracksAndBootstrapsOnlyLast24HoursFromMacroHourlyTable() throws Exception {
        long nowHour = System.currentTimeMillis() / LedgerMetricsWindow.MILLIS_PER_HOUR;

        try (var ledger = open()) {
            assertTrue(ledger.executeAtomic(new MultiLegTransfer(
                    UUID.randomUUID(), TxChannel.ADMIN, "p0-14b", null,
                    List.of(leg(mint, -1_000L), leg(alice, 1_000L)), false, null)).success());
            assertTrue(ledger.executeAtomic(new MultiLegTransfer(
                    UUID.randomUUID(), TxChannel.PLAYER_PAY, "p0-14b", null,
                    List.of(leg(alice, -250L), leg(bob, 250L)), false, null)).success());
            assertTrue(ledger.executeAtomic(new MultiLegTransfer(
                    UUID.randomUUID(), TxChannel.BLACK_MARKET, "p0-14b", null,
                    List.of(leg(bob, -50L), leg(sink, 50L)), false, null)).success());

            MacroSnapshot live = ledger.macroSnapshot(coins);
            assertEquals(950L, live.circulatingSupplyMinor());
            assertEquals(1_000L, live.totalMint24hMinor());
            assertEquals(50L, live.totalSink24hMinor());
            assertEquals(250L, live.p2pVolume24hMinor());
            ledger.flush().join();
        }

        // Inject a stale 48-hour-old row and an in-window 2-hour-old row directly into SQLite
        try (var conn = DriverManager.getConnection("jdbc:sqlite:" + directory.resolve("p0_14b.db").toAbsolutePath());
             var ps = conn.prepareStatement("""
                     INSERT INTO aethereco_macro_hourly (currency_key, bucket_hour, channel, mint_minor, sink_minor, p2p_volume_minor)
                     VALUES (?, ?, ?, ?, ?, ?)
                     """)) {
            // Stale row (48h ago): MUST be ignored on bootstrap
            ps.setString(1, "coins");
            ps.setLong(2, nowHour - 48L);
            ps.setInt(3, TxChannel.ADMIN.ordinal());
            ps.setString(4, "500000");
            ps.setString(5, "500000");
            ps.setString(6, "500000");
            ps.executeUpdate();

            // Recent row (2h ago): MUST be included in 24h rolling window
            ps.setString(1, "coins");
            ps.setLong(2, nowHour - 2L);
            ps.setInt(3, TxChannel.DEMAND_CONTRACT.ordinal());
            ps.setString(4, "77");
            ps.setString(5, "0");
            ps.setString(6, "0");
            ps.executeUpdate();
        }

        try (var reopened = open()) {
            MacroSnapshot snap = reopened.macroSnapshot(coins);
            assertEquals(950L, snap.circulatingSupplyMinor());
            assertEquals(1_077L, snap.totalMint24hMinor(), "Must include recent 2h row and exclude stale 48h row");
            assertEquals(50L, snap.totalSink24hMinor());
            assertEquals(250L, snap.p2pVolume24hMinor());

            // Advancing logical evaluation hour by +24h expires everything cleanly
            MacroSnapshot future = reopened.macroSnapshotAtHour(coins, nowHour + 24L);
            assertEquals(0L, future.totalMint24hMinor());
            assertEquals(0L, future.totalSink24hMinor());
            assertEquals(0L, future.p2pVolume24hMinor());
        }
    }

    private SqliteLedger open() throws Exception {
        return new SqliteLedger(directory.resolve("p0_14b.db"), new CurrencyRegistry(List.of(
                new CurrencySpec(coins, "Coins", "$", 2, 0L, Long.MAX_VALUE, true, true, 0, true, null)
        )), Logger.getLogger("p0-14b"));
    }

    private LedgerLeg leg(AccountId account, long delta) {
        return new LedgerLeg(account, coins, delta, delta < 0L, 0L);
    }
}
