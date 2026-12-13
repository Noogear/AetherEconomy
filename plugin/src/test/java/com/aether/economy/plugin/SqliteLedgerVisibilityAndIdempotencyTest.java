package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyError;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.ledger.TransferReceipt;
import com.aether.economy.ledger.TxChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * P0-14a regression suite: verifies lock-free {@code VarHandle} balance visibility under concurrent
 * writers/readers, idempotent transaction replay across hot/pending/restarted states, conflict
 * detection, and fail-closed behavior when SQLite idempotency lookup throws {@code SQLException}.
 */
class SqliteLedgerVisibilityAndIdempotencyTest {

    private final CurrencyId coins = new CurrencyId(0, "coins");
    private final AccountId mint = AccountId.systemMint("p0-14a");
    private final AccountId alice = AccountId.player(UUID.randomUUID());
    private final AccountId bob = AccountId.player(UUID.randomUUID());

    @TempDir Path directory;

    @Test
    void lockFreeVarHandleBalanceReadsObserveMonotonicNonNegativeUpdatesWithoutFlush() throws Exception {
        int writerThreads = 4;
        int opsPerWriter = 1_000;
        long totalExpected = (long) writerThreads * opsPerWriter * 5L;

        try (var ledger = open(); var pool = Executors.newFixedThreadPool(writerThreads + 2)) {
            ledger.onPlayerJoin(UUID.fromString(alice.ownerKey()), "Alice");
            ledger.onPlayerJoin(UUID.fromString(bob.ownerKey()), "Bob");

            AtomicBoolean done = new AtomicBoolean(false);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();

            // Lock-free reader verifying VarHandle getVolatile sees monotonically increasing alice balance
            futures.add(pool.submit(() -> {
                await(start);
                long prev = 0L;
                while (!done.get()) {
                    long cur = ledger.balanceMinor(alice, coins);
                    assertTrue(cur >= prev, "Alice balance went backwards: " + prev + " -> " + cur);
                    assertTrue(cur <= totalExpected, "Alice balance exceeded upper bound: " + cur);
                    prev = cur;
                }
                assertEquals(totalExpected, ledger.balanceMinor(alice, coins));
            }));

            for (int w = 0; w < writerThreads; w++) {
                futures.add(pool.submit(() -> {
                    await(start);
                    for (int i = 0; i < opsPerWriter; i++) {
                        TransferReceipt r = ledger.executeAtomic(transfer(UUID.randomUUID(),
                                leg(mint, -5L), leg(alice, 5L)));
                        assertTrue(r.success());
                    }
                }));
            }

            start.countDown();
            // Wait for all writers first, then signal reader
            for (int i = 1; i < futures.size(); i++) {
                futures.get(i).get();
            }
            done.set(true);
            futures.getFirst().get();

            // Immediately visible via VarHandle without calling flush()
            assertEquals(totalExpected, ledger.balanceMinor(alice, coins));
        }
    }

    @Test
    void idempotentReplayAcrossPendingHotAndRestartedStatesAndFailClosedOnSqlError() throws Exception {
        UUID txId = UUID.randomUUID();
        var original = transfer(txId, leg(mint, -250L), leg(alice, 250L));
        var conflicting = transfer(txId, leg(mint, -300L), leg(alice, 300L));

        try (var ledger = open()) {
            // 1. Initial executeAtomic + immediate replay while pending / hot cached
            TransferReceipt first = ledger.executeAtomic(original);
            TransferReceipt hotReplay = ledger.executeAtomic(original);
            assertTrue(first.success());
            assertTrue(hotReplay.success());
            assertArrayEquals(first.postBalancesMinor(), hotReplay.postBalancesMinor());
            assertEquals(250L, ledger.balanceMinor(alice, coins), "Replay must not double-credit");

            // 2. Conflicting payload with same txId must be rejected
            assertEquals(EconomyError.TRANSACTION_ID_CONFLICT, ledger.executeAtomic(conflicting).error());
            assertEquals(250L, ledger.balanceMinor(alice, coins));

            // 3. Durable replay via submit()
            TransferReceipt durableReplay = ledger.submit(original).toCompletableFuture().join();
            assertTrue(durableReplay.success());
            assertArrayEquals(first.postBalancesMinor(), durableReplay.postBalancesMinor());
            assertEquals(250L, ledger.balanceMinor(alice, coins));
        }

        // 4. After restart (cold recentTxs cache, verified via Bloom filter + SQLite aethereco_tx_idempotency)
        try (var reopened = open()) {
            TransferReceipt coldReplay = reopened.executeAtomic(original);
            assertTrue(coldReplay.success());
            assertArrayEquals(new long[]{0L, 250L}, coldReplay.postBalancesMinor());
            assertEquals(250L, reopened.balanceMinor(alice, coins));
            assertEquals(EconomyError.TRANSACTION_ID_CONFLICT, reopened.executeAtomic(conflicting).error());
        }

        // 5. Simulate SQLException during lookupPersistedTx: must throw IllegalStateException (NEVER silently re-apply)
        try (var reopened = open()) {
            var field = SqliteLedger.class.getDeclaredField("psReadIdempotency");
            field.setAccessible(true);
            ((PreparedStatement) field.get(reopened)).close();

            assertThrows(IllegalStateException.class, () -> reopened.executeAtomic(original));
            assertEquals(250L, reopened.balanceMinor(alice, coins), "Failed idempotency check must not double-apply");
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError(ex);
        }
    }

    private SqliteLedger open() throws Exception {
        return new SqliteLedger(directory.resolve("p0_14a.db"), new CurrencyRegistry(List.of(
                new CurrencySpec(coins, "Coins", "$", 2, 0L, Long.MAX_VALUE, true, true, 0, true, null)
        )), Logger.getLogger("p0-14a"));
    }

    private LedgerLeg leg(AccountId account, long delta) {
        return new LedgerLeg(account, coins, delta, delta < 0L, 0L);
    }

    private MultiLegTransfer transfer(UUID txId, LedgerLeg... legs) {
        return new MultiLegTransfer(txId, TxChannel.ADMIN, "p0-14a", null, List.of(legs), false, null);
    }
}
