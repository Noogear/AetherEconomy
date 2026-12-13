package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyError;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.ledger.TxChannel;
import com.github.benmanes.caffeine.cache.Cache;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * P0-12 regression suite: verifies that dirty offline accounts remain pinned in memory until all
 * queued WAL group-commit batches finish, so Caffeine {@code offlineCache} eviction before WAL flush
 * never causes stale SQLite balances to overwrite uncommitted updates.
 */
class SqliteLedgerOfflineEvictionNoLostUpdateTest {

    private final CurrencyId coins = new CurrencyId(0, "coins");
    private final AccountId mint = AccountId.systemMint("p0-12");
    private final AccountId sink = AccountId.taxSink("p0-12");

    @TempDir Path directory;

    @Test
    void dirtyOfflinePinSurvivesCacheEvictionAndMultipleMutationsBeforeWalCommit() throws Exception {
        UUID offlineUuid = UUID.randomUUID();
        AccountId offline = AccountId.player(offlineUuid);
        AccountId peer = AccountId.player(UUID.randomUUID());
        CountDownLatch writerBlocked = new CountDownLatch(1);
        CountDownLatch releaseWriter = new CountDownLatch(1);

        try (var ledger = open(100_000L, 16)) {
            // Block the single WAL writer thread inside a transact() barrier so subsequent transfers remain queued.
            var barrier = ledger.transact((db, tx) -> {
                writerBlocked.countDown();
                try {
                    assertTrue(releaseWriter.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(ex);
                }
                return true;
            });

            Cache<?, ?> offlineCache = reflectField(ledger, "offlineCache", Cache.class);
            Map<?, ?> pins = reflectField(ledger, "pins", Map.class);

            try {
                assertTrue(writerBlocked.await(5, TimeUnit.SECONDS));

                // 1. Mutate offline account while WAL writer is paused
                assertTrue(ledger.executeAtomic(transfer(leg(mint, -500L), leg(offline, 500L))).success());
                assertTrue(pins.containsKey(offline), "Dirty offline account must be pinned before WAL commit");

                // 2. Evict entire offlineCache before WAL flush -> read & subsequent mutation must see 500, not 0
                offlineCache.invalidateAll();
                offlineCache.cleanUp();
                assertEquals(500L, ledger.balanceMinor(offline, coins));

                // 3. Preload & second offline mutation while still unpersisted -> must combine cleanly
                ledger.preloadPlayer(offlineUuid, "OfflinePlayer");
                assertEquals(500L, ledger.balanceMinor(offline, coins));
                assertTrue(ledger.executeAtomic(transfer(leg(offline, -125L), leg(peer, 125L))).success());
                offlineCache.invalidateAll();
                offlineCache.cleanUp();
                assertEquals(375L, ledger.balanceMinor(offline, coins));
                assertEquals(125L, ledger.balanceMinor(peer, coins));

                // 4. Third offline mutation after another cache eviction
                assertTrue(ledger.executeAtomic(transfer(leg(mint, -25L), leg(offline, 25L))).success());
                assertEquals(400L, ledger.balanceMinor(offline, coins));
            } finally {
                releaseWriter.countDown();
            }

            assertTrue(barrier.toCompletableFuture().join());
            ledger.flush().join();

            // Once all pending WAL writes commit and pendingWrites drops to 0, pins must be released (no leak)
            assertFalse(pins.containsKey(offline), "Pin must be cleared once WAL commits complete");
            assertFalse(pins.containsKey(peer), "Peer pin must be cleared once WAL commits complete");
            assertEquals(400L, ledger.balanceMinor(offline, coins));
            assertEquals(125L, ledger.balanceMinor(peer, coins));
        }

        // Reopen from SQLite to prove durable persistence matches exact final balances
        try (var reopened = open(100_000L, 16)) {
            assertEquals(400L, reopened.balanceMinor(offline, coins));
            assertEquals(125L, reopened.balanceMinor(peer, coins));
        }
    }

    @Test
    void playerQuitWhileWalPendingPinsAccountUntilFlushAndQueueBackpressureNeverCorruptsState() throws Exception {
        UUID playerUuid = UUID.randomUUID();
        AccountId player = AccountId.player(playerUuid);
        CountDownLatch writerBlocked = new CountDownLatch(1);
        CountDownLatch releaseWriter = new CountDownLatch(1);

        try (var ledger = open(100_000L, 2)) {
            ledger.onPlayerJoin(playerUuid, "OnlineThenQuit");
            ledger.flush().join();

            var barrier = ledger.transact((db, tx) -> {
                writerBlocked.countDown();
                try {
                    assertTrue(releaseWriter.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(ex);
                }
                return true;
            });

            Cache<?, ?> offlineCache = reflectField(ledger, "offlineCache", Cache.class);
            try {
                assertTrue(writerBlocked.await(5, TimeUnit.SECONDS));

                // Fill the 2-slot write queue while online, then quit and evict offlineCache
                assertTrue(ledger.executeAtomic(transfer(leg(mint, -100L), leg(player, 100L))).success());
                assertTrue(ledger.executeAtomic(transfer(leg(player, -30L), leg(sink, 30L))).success());

                // Queue is now full -> backpressure rejects BEFORE mutating balance
                assertFalse(ledger.isWriteAvailable());
                assertEquals(EconomyError.STORAGE_UNAVAILABLE,
                        ledger.executeAtomic(transfer(leg(player, -10L), leg(sink, 10L))).error());

                // Demote online player to offlineCache and evict it before WAL commit
                ledger.onPlayerQuit(playerUuid);
                offlineCache.invalidateAll();
                offlineCache.cleanUp();
                assertEquals(70L, ledger.balanceMinor(player, coins));
            } finally {
                releaseWriter.countDown();
            }
            assertTrue(barrier.toCompletableFuture().join());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!ledger.isWriteAvailable() && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertTrue(ledger.isWriteAvailable(), "Writer must release queue slots after draining pending batch");
            ledger.flush().join();
            assertEquals(70L, ledger.balanceMinor(player, coins));
        }

        try (var reopened = open(100_000L, 16)) {
            assertEquals(70L, reopened.balanceMinor(player, coins));
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> T reflectField(SqliteLedger ledger, String name, Class<T> type) throws Exception {
        var field = SqliteLedger.class.getDeclaredField(name);
        field.setAccessible(true);
        return type.cast(field.get(ledger));
    }

    private SqliteLedger open(long maxCap, int capacity) throws Exception {
        return new SqliteLedger(directory.resolve("p0_12.db"), new CurrencyRegistry(List.of(
                new CurrencySpec(coins, "Coins", "$", 2, 0L, maxCap, true, true, 0, true, null)
        )), Logger.getLogger("p0-12"), capacity);
    }

    private LedgerLeg leg(AccountId account, long delta) {
        return new LedgerLeg(account, coins, delta, delta < 0L, 0L);
    }

    private MultiLegTransfer transfer(LedgerLeg... legs) {
        return new MultiLegTransfer(UUID.randomUUID(), TxChannel.ADMIN, "p0-12", null, List.of(legs), false, null);
    }
}
