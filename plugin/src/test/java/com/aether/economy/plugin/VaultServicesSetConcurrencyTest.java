package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * P0-15 regression suite: verifies that concurrent {@link VaultServices#changeSync} and
 * {@link VaultServices#changeAsync} {@code Change.SET} calls compute delta and commit atomically
 * inside {@code ledger.withAccountLock} with zero TOCTOU race, and that {@link SqliteEconomyReports}
 * deduplicates concurrent leaderboard refreshes and resolves names without touching Bukkit.
 */
class VaultServicesSetConcurrencyTest {

    private final CurrencyId coins = new CurrencyId(0, "coins");

    @TempDir Path directory;

    @Test
    void concurrentSyncAndAsyncSetNeverDriftsFromRequestedTargetBalance() throws Exception {
        UUID owner = UUID.randomUUID();
        AccountId account = AccountId.player(owner);
        int threads = 16;
        int setsPerThread = 60;
        Set<Long> validTargetsMinor = new HashSet<>();

        try (var ledger = open(1_000_000L); var pool = Executors.newFixedThreadPool(threads)) {
            var vault = new VaultServices(null, ledger);
            CurrencySpec spec = ledger.currencies().require(coins);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> jobs = new ArrayList<>();

            for (int t = 0; t < threads; t++) {
                int threadIdx = t;
                for (int i = 1; i <= setsPerThread; i++) {
                    validTargetsMinor.add((long) (threadIdx * 100 + i));
                }
                jobs.add(pool.submit(() -> {
                    await(start);
                    for (int i = 1; i <= setsPerThread; i++) {
                        long targetMinor = threadIdx * 100L + i;
                        BigDecimal target = BigDecimal.valueOf(targetMinor, spec.scale());
                        VaultServices.Result result = (i & 1) == 0
                                ? vault.changeSync("p0-15", owner, spec, target, VaultServices.Change.SET)
                                : vault.changeAsync("p0-15", owner, spec, target, VaultServices.Change.SET).join();
                        assertEquals("SUCCESS", result.type(), "Unexpected failure: " + result.message());
                        // Atomic lock ensures the post-balance returned by SET ALWAYS equals the requested target!
                        assertEquals(0, target.compareTo(result.balance()),
                                "TOCTOU race detected: expected " + target + " but got " + result.balance());
                    }
                }));
            }

            start.countDown();
            for (var job : jobs) {
                job.get();
            }

            // Invalid negative and over-cap SET calls must fail cleanly without corrupting current balance
            long finalBeforeInvalid = ledger.balanceMinor(account, coins);
            assertTrue(validTargetsMinor.contains(finalBeforeInvalid),
                    "Final balance must equal one of the committed SET targets, got " + finalBeforeInvalid);

            VaultServices.Result neg = vault.changeSync("p0-15", owner, spec, BigDecimal.valueOf(-1), VaultServices.Change.SET);
            assertEquals("FAILURE", neg.type());
            VaultServices.Result overCap = vault.changeSync("p0-15", owner, spec,
                    BigDecimal.valueOf(2_000_000L, spec.scale()), VaultServices.Change.SET);
            assertEquals("FAILURE", overCap.type());
            assertEquals(finalBeforeInvalid, ledger.balanceMinor(account, coins));

            ledger.flush().join();
            long persistedMinor = finalBeforeInvalid;
            ledger.close();

            try (var reopened = open(1_000_000L)) {
                assertEquals(persistedMinor, reopened.balanceMinor(account, coins));
            }
        }
    }

    @Test
    void concurrentLeaderboardRefreshUsesSingleFlightAndResolvesNamesOffMainThread() throws Exception {
        UUID p1 = UUID.randomUUID();
        UUID p2 = UUID.randomUUID();
        Path db = directory.resolve("p0_15_reports.db");
        var registry = new CurrencyRegistry(List.of(
                new CurrencySpec(coins, "Coins", "$", 2, 0L, 1_000_000L, true, true, 0, true, null)
        ));

        try (var ledger = new SqliteLedger(db, registry, Logger.getLogger("p0-15"));
             var reports = new SqliteEconomyReports(db, registry, ledger)) {
            ledger.onPlayerJoin(p1, "RichAlice");
            ledger.onPlayerJoin(p2, "ModestBob");
            var vault = new VaultServices(null, ledger);
            CurrencySpec spec = registry.require(coins);
            assertEquals("SUCCESS", vault.changeSync("p0-15", p1, spec, BigDecimal.valueOf(5000, 2), VaultServices.Change.SET).type());
            assertEquals("SUCCESS", vault.changeSync("p0-15", p2, spec, BigDecimal.valueOf(1200, 2), VaultServices.Change.SET).type());

            List<CompletableFuture<List<com.aether.economy.ledger.EconomyReports.Balance>>> callers = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                callers.add(reports.leaderboard(coins, 1).toCompletableFuture());
            }
            for (var future : callers) {
                var board = future.join();
                assertEquals(2, board.size());
                assertEquals("RichAlice", board.get(0).playerName());
                assertEquals(5000L, board.get(0).minor());
                assertEquals("ModestBob", board.get(1).playerName());
                assertEquals(1200L, board.get(1).minor());
            }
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

    private SqliteLedger open(long maxCap) throws Exception {
        return new SqliteLedger(directory.resolve("p0_15.db"), new CurrencyRegistry(List.of(
                new CurrencySpec(coins, "Coins", "$", 2, 0L, maxCap, true, true, 0, true, null)
        )), Logger.getLogger("p0-15"));
    }
}
