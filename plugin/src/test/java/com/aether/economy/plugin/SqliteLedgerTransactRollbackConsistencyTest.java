package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyError;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.LedgerRejected;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.ledger.TxChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * P0-13 regression suite: verifies that {@link SqliteLedger#transact} throwing mid-work (SQL error,
 * unchecked RuntimeException, or LedgerRejected) rolls back BOTH SQLite tables and in-memory
 * balances, circulating supply, 24h macro metrics, and idempotency receipts with zero discrepancy.
 */
class SqliteLedgerTransactRollbackConsistencyTest {

    private final CurrencyId coins = new CurrencyId(0, "coins");
    private final AccountId mint = AccountId.systemMint("p0-13");
    private final AccountId player = AccountId.player(UUID.randomUUID());
    private final AccountId island = AccountId.island(UUID.randomUUID());

    @TempDir Path directory;

    @Test
    void sqlExceptionMidTransactRollsBackDbAndInMemoryStateCompletely() throws Exception {
        var grant = transfer(leg(mint, -1_000L), leg(player, 1_000L));
        var payIsland = transfer(leg(player, -400L), leg(island, 400L));

        try (var ledger = open(10_000L)) {
            // Seed initial committed balance of 200
            assertTrue(ledger.submit(transfer(leg(mint, -200L), leg(player, 200L))).toCompletableFuture().join().success());
            var snapshotBefore = ledger.macroSnapshot(coins);
            BigInteger supplyBefore = ledger.exactCirculatingSupply(coins);

            var failed = ledger.transact((db, tx) -> {
                try (var st = db.createStatement()) {
                    st.execute("CREATE TABLE custom_orders (order_id INTEGER PRIMARY KEY)");
                    st.execute("INSERT INTO custom_orders VALUES (42)");
                    tx.execute(grant);
                    tx.execute(payIsland);
                    // Uncommitted staged transfers must NOT leak to outside readers before commit
                    assertEquals(200L, ledger.balanceMinor(player, coins));
                    assertEquals(0L, ledger.balanceMinor(island, coins));
                    // Force SQL failure mid-work
                    st.execute("INSERT INTO non_existent_table VALUES (1)");
                }
                return "unreachable";
            });

            CompletionException err = assertThrows(CompletionException.class, () -> failed.toCompletableFuture().join());
            assertInstanceOf(SQLException.class, err.getCause());
            ledger.flush().join();

            // Zero discrepancy in memory
            assertEquals(200L, ledger.balanceMinor(player, coins));
            assertEquals(0L, ledger.balanceMinor(island, coins));
            assertEquals(supplyBefore, ledger.exactCirculatingSupply(coins));
            assertEquals(snapshotBefore, ledger.macroSnapshot(coins));
        }

        // Verify SQLite rolled back custom_orders AND matches in-memory state after reopen
        try (var reopened = open(10_000L);
             var conn = DriverManager.getConnection("jdbc:sqlite:" + reopened.databasePath());
             var st = conn.createStatement();
             var rs = st.executeQuery("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='custom_orders'")) {
            assertTrue(rs.next());
            assertEquals(0, rs.getInt(1), "Rolled-back DDL table must not exist in SQLite");
            assertEquals(200L, reopened.balanceMinor(player, coins));
            assertEquals(0L, reopened.balanceMinor(island, coins));
            assertEquals(BigInteger.valueOf(200L), reopened.exactCirculatingSupply(coins));

            // The previously rolled-back txId must NOT have polluted idempotency cache/DB, so it can now succeed cleanly
            assertTrue(reopened.submit(grant).toCompletableFuture().join().success());
            assertEquals(1_200L, reopened.balanceMinor(player, coins));
        }
    }

    @Test
    void runtimeExceptionAndLedgerRejectedMidTransactLeaveZeroDiscrepancy() throws Exception {
        try (var ledger = open(500L)) {
            // Case 1: RuntimeException after staged transfer
            var grant = transfer(leg(mint, -300L), leg(player, 300L));
            var failedRuntime = ledger.transact((db, tx) -> {
                tx.execute(grant);
                throw new IllegalStateException("simulated business failure");
            });
            CompletionException runtimeErr = assertThrows(CompletionException.class,
                    () -> failedRuntime.toCompletableFuture().join());
            assertInstanceOf(IllegalStateException.class, runtimeErr.getCause());
            assertEquals(0L, ledger.balanceMinor(player, coins));
            assertEquals(BigInteger.ZERO, ledger.exactCirculatingSupply(coins));

            // Case 2: Second transfer rejected inside transact() triggers LedgerRejected -> rolls back first transfer too
            var overCap = transfer(leg(mint, -600L), leg(island, 600L));
            var failedRejected = ledger.transact((db, tx) -> {
                tx.execute(grant);
                tx.execute(overCap);
                return null;
            });
            CompletionException rejErr = assertThrows(CompletionException.class,
                    () -> failedRejected.toCompletableFuture().join());
            LedgerRejected rejected = assertInstanceOf(LedgerRejected.class, rejErr.getCause());
            assertEquals(EconomyError.CAPACITY, rejected.receipt().error());
            assertEquals(0L, ledger.balanceMinor(player, coins));
            assertEquals(0L, ledger.balanceMinor(island, coins));
            assertEquals(BigInteger.ZERO, ledger.exactCirculatingSupply(coins));

            // Case 3: Valid transact commits both DB and in-memory state atomically
            ledger.transact((db, tx) -> {
                try (var st = db.createStatement()) {
                    st.execute("CREATE TABLE receipts_ok (id INTEGER PRIMARY KEY)");
                    st.execute("INSERT INTO receipts_ok VALUES (7)");
                }
                tx.execute(grant);
                tx.execute(transfer(leg(player, -100L), leg(island, 100L)));
                return true;
            }).toCompletableFuture().join();

            assertEquals(200L, ledger.balanceMinor(player, coins));
            assertEquals(100L, ledger.balanceMinor(island, coins));
            assertEquals(BigInteger.valueOf(300L), ledger.exactCirculatingSupply(coins));
        }

        try (var reopened = open(500L)) {
            assertEquals(200L, reopened.balanceMinor(player, coins));
            assertEquals(100L, reopened.balanceMinor(island, coins));
            assertEquals(BigInteger.valueOf(300L), reopened.exactCirculatingSupply(coins));
        }
    }

    private SqliteLedger open(long maxCap) throws Exception {
        return new SqliteLedger(directory.resolve("p0_13.db"), new CurrencyRegistry(List.of(
                new CurrencySpec(coins, "Coins", "$", 2, 0L, maxCap, true, true, 0, true, null)
        )), Logger.getLogger("p0-13"));
    }

    private LedgerLeg leg(AccountId account, long delta) {
        return new LedgerLeg(account, coins, delta, delta < 0L, 0L);
    }

    private MultiLegTransfer transfer(LedgerLeg... legs) {
        return new MultiLegTransfer(UUID.randomUUID(), TxChannel.ADMIN, "p0-13", null, List.of(legs), false, null);
    }
}
