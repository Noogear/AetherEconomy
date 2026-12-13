package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyError;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.IncomeRequest;
import com.aether.economy.ledger.EconomyLedgerService;
import com.aether.economy.ledger.ExpenseRequest;
import com.aether.economy.ledger.IncomeRoutingPolicyProvider;
import com.aether.economy.ledger.RoutingPlan;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.ledger.TxChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

class SqliteLedgerTest {
    private final CurrencyId coins = new CurrencyId(0, "coins");
    private final CurrencyId dust = new CurrencyId(1, "dust");
    private final AccountId mint = AccountId.systemMint("test");
    private final AccountId sink = AccountId.taxSink("test");
    private final AccountId player = AccountId.player(UUID.randomUUID());
    private final AccountId island = AccountId.island(UUID.randomUUID());
    private final AccountId escrow = AccountId.escrow(UUID.randomUUID());

    @TempDir Path directory;

    @Test
    void receiptsReplayAfterRestartAndRejectedTransfersLeaveNoChanges() throws Exception {
        var grant = transfer(new LedgerLeg(mint, coins, -100, false, 0),
                new LedgerLeg(player, coins, 100, false, 0),
                new LedgerLeg(mint, dust, -10, false, 0),
                new LedgerLeg(player, dust, 10, false, 0));
        try (var ledger = open(Long.MAX_VALUE)) {
            assertTrue(ledger.executeAtomic(grant).success());
            assertEquals(EconomyError.CAPACITY, ledger.executeAtomic(transfer(
                    new LedgerLeg(player, coins, -10, true, 0),
                    new LedgerLeg(island, coins, 10, false, 9))).error());
            assertEquals(EconomyError.INSUFFICIENT_FUNDS, ledger.executeAtomic(transfer(
                    leg(player, -101), leg(island, 101))).error());
            assertEquals(EconomyError.UNBALANCED, ledger.executeAtomic(transfer(
                    leg(player, -1), new LedgerLeg(island, dust, 1, false, 0))).error());
            assertEquals(100, ledger.balanceMinor(player, coins));
            assertEquals(0, ledger.balanceMinor(island, coins));
            assertTrue(ledger.executeAtomic(transfer(leg(player, -5), leg(island, 5))).success());
        }
        try (var ledger = open(Long.MAX_VALUE)) {
            assertArrayEquals(new long[]{0, 100, 0, 10}, ledger.executeAtomic(grant).postBalancesMinor());
            assertEquals(95, ledger.balanceMinor(player, coins));
            assertEquals(10, ledger.balanceMinor(dustPlayerOrSame(), dust));
            var conflict = new MultiLegTransfer(grant.txId(), grant.channel(), grant.sourcePlugin(), null,
                    List.of(leg(mint, -100), leg(player, 100)), false, null);
            assertEquals(EconomyError.TRANSACTION_ID_CONFLICT, ledger.executeAtomic(conflict).error());
        }
    }

    private AccountId dustPlayerOrSame() { return player; }

    @Test
    void overCapAccountCanAlwaysWithdrawAndVirtualMintNeverOverflowsLong() throws Exception {
        // First grant 500 under high cap
        try (var ledger = open(1000L)) {
            assertTrue(ledger.executeAtomic(transfer(leg(mint, -500), leg(player, 500))).success());
        }
        // Reopen with lower maxBalanceMinor = 200 -> player at 500 must still be allowed to spend!
        try (var ledger = open(200L)) {
            assertEquals(500L, ledger.balanceMinor(player, coins));
            assertEquals(EconomyError.CAPACITY, ledger.executeAtomic(transfer(leg(mint, -1), leg(player, 1))).error());
            assertTrue(ledger.executeAtomic(transfer(leg(player, -100), leg(sink, 100))).success());
            assertEquals(400L, ledger.balanceMinor(player, coins));
        }
        // Virtual SYSTEM_MINT never bricks on 64-bit cumulative mint > Long.MAX_VALUE
        try (var ledger = open(Long.MAX_VALUE)) {
            var p1 = AccountId.player(UUID.randomUUID());
            var p2 = AccountId.player(UUID.randomUUID());
            assertTrue(ledger.executeAtomic(transfer(leg(mint, -Long.MAX_VALUE), leg(p1, Long.MAX_VALUE))).success());
            assertTrue(ledger.executeAtomic(transfer(leg(mint, -Long.MAX_VALUE), leg(p2, Long.MAX_VALUE))).success());
        }
    }

    @Test
    void concurrentMultiLegTransfersConserveBalancesAcrossRestart() throws Exception {
        int workers = 32;
        int perWorker = 3_125;
        int total = workers * perWorker;
        try (var ledger = open(Long.MAX_VALUE); var executor = Executors.newFixedThreadPool(workers)) {
            assertTrue(ledger.executeAtomic(transfer(leg(mint, -total * 3L), leg(player, total * 3L))).success());
            var jobs = new ArrayList<Future<?>>();
            for (int worker = 0; worker < workers; worker++) {
                jobs.add(executor.submit(() -> {
                    for (int i = 0; i < perWorker; i++) {
                        assertTrue(ledger.executeAtomic(transfer(
                                leg(player, -3), leg(island, 1), leg(escrow, 1), leg(sink, 1))).success());
                    }
                }));
            }
            for (var job : jobs) job.get();
            assertEquals(0, ledger.balanceMinor(player, coins));
            var snap = ledger.macroSnapshot(coins);
            assertEquals(total * 2L, snap.circulatingSupplyMinor());
            assertEquals(total * 3L, snap.totalMint24hMinor());
            assertEquals(total, snap.totalSink24hMinor());
        }
        try (var ledger = open(Long.MAX_VALUE)) {
            assertEquals(0, ledger.balanceMinor(player, coins));
            assertEquals(total, ledger.balanceMinor(island, coins));
            assertEquals(total, ledger.balanceMinor(escrow, coins));
        }
    }

    @Test
    void acknowledgedSubmitSurvivesAnAbruptProcessExit() throws Exception {
        var executable = Path.of(System.getProperty("java.home"), "bin", "java");
        var log = directory.resolve("child.log");
        var process = new ProcessBuilder(executable.toString(), "-cp", System.getProperty("aethereco.testClasspath"),
                CrashWorker.class.getName(), directory.toString(), player.ownerKey())
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(process.waitFor(30, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(0, process.exitValue(), java.nio.file.Files.readString(log));
        } finally {
            if (process.isAlive()) process.destroyForcibly().waitFor();
        }
        try (var ledger = open(Long.MAX_VALUE)) {
            assertEquals(100, ledger.balanceMinor(player, coins));
        }
    }

    @Test
    void binaryV2SchemaWritesOnlyDirtyCurrenciesAndExactSupplySurvivesRestartAboveLongMax() throws Exception {
        Path db = directory.resolve("economy.db");
        var p1 = AccountId.player(UUID.randomUUID());
        var p2 = AccountId.player(UUID.randomUUID());
        try (var ledger = open(Long.MAX_VALUE)) {
            assertTrue(ledger.executeAtomic(transfer(leg(mint, -Long.MAX_VALUE), leg(p1, Long.MAX_VALUE))).success());
            assertTrue(ledger.executeAtomic(transfer(leg(mint, -Long.MAX_VALUE), leg(p2, Long.MAX_VALUE))).success());
            assertTrue(ledger.executeAtomic(transfer(leg(p1, -7), leg(sink, 7))).success());
            BigInteger expected = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.TWO).subtract(BigInteger.valueOf(7));
            assertEquals(expected, ledger.exactCirculatingSupply(coins));
            assertEquals(Long.MAX_VALUE, ledger.macroSnapshot(coins).circulatingSupplyMinor());
            ledger.flush().join();
        }
        try (var conn = DriverManager.getConnection("jdbc:sqlite:" + db.toAbsolutePath());
             var st = conn.createStatement()) {
            try (var rs = st.executeQuery("PRAGMA user_version")) {
                assertTrue(rs.next());
                assertEquals(SqliteKeyCodec.SCHEMA_VERSION, rs.getInt(1));
            }
            try (var rs = st.executeQuery("SELECT typeof(owner_key), length(owner_key) FROM aethereco_accounts LIMIT 1")) {
                assertTrue(rs.next());
                assertEquals("blob", rs.getString(1));
                assertEquals(16, rs.getInt(2));
            }
            // Only dirty currency ("coins") was persisted; untouched "dust" has 0 rows
            try (var rs = st.executeQuery("SELECT COUNT(*) FROM aethereco_accounts WHERE currency_key = 'dust'")) {
                assertTrue(rs.next());
                assertEquals(0, rs.getInt(1));
            }
        }
        BigInteger expected = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.TWO).subtract(BigInteger.valueOf(7));
        // Restart must not hit SQLite 64-bit SUM() integer overflow
        try (var ledger = open(Long.MAX_VALUE);
             var standaloneReports = new SqliteEconomyReports(db, new CurrencyRegistry(List.of(
                     new CurrencySpec(coins, "Coins", "", 2, 0, Long.MAX_VALUE, true, true, 0, true, null),
                     new CurrencySpec(dust, "Dust", "", 0, 0, Long.MAX_VALUE, false, false, 0, false, null))))) {
            assertEquals(expected, ledger.exactCirculatingSupply(coins));
            assertEquals(Long.MAX_VALUE, ledger.macroSnapshot(coins).circulatingSupplyMinor());
            var snap = standaloneReports.snapshot(coins, Instant.EPOCH).toCompletableFuture().join();
            assertEquals(expected, snap.supply());
        }
    }

    @Test
    void defaultBalanceAccountTracksExactCirculatingSupplyAcrossFlushAndRestart() throws Exception {
        Path db = directory.resolve("default_bal.db");
        var registry = new CurrencyRegistry(List.of(
                new CurrencySpec(coins, "Coins", "", 2, 10_000L, Long.MAX_VALUE, true, true, 0, true, null)));
        var newcomer = AccountId.player(UUID.randomUUID());
        try (var ledger = new SqliteLedger(db, registry, Logger.getLogger("test"));
             var reports = new SqliteEconomyReports(db, registry, ledger)) {
            ledger.onPlayerJoin(UUID.fromString(newcomer.ownerKey()), "Newbie");
            assertEquals(10_000L, ledger.balanceMinor(newcomer, coins));
            assertEquals(BigInteger.ZERO, ledger.exactCirculatingSupply(coins));

            assertTrue(ledger.executeAtomic(transfer(leg(newcomer, -100), leg(sink, 100))).success());
            assertEquals(9_900L, ledger.balanceMinor(newcomer, coins));
            assertEquals(BigInteger.valueOf(9_900L), ledger.exactCirculatingSupply(coins));
            assertEquals(BigInteger.valueOf(9_900L), reports.snapshot(coins, Instant.EPOCH).toCompletableFuture().join().supply());

            assertTrue(ledger.executeAtomic(transfer(leg(newcomer, -50), leg(sink, 50))).success());
            assertEquals(BigInteger.valueOf(9_850L), ledger.exactCirculatingSupply(coins));
        }
        try (var ledger = new SqliteLedger(db, registry, Logger.getLogger("test"))) {
            assertEquals(9_850L, ledger.balanceMinor(newcomer, coins));
            assertEquals(BigInteger.valueOf(9_850L), ledger.exactCirculatingSupply(coins));
            assertTrue(ledger.executeAtomic(transfer(leg(newcomer, -25), leg(sink, 25))).success());
            assertEquals(BigInteger.valueOf(9_825L), ledger.exactCirculatingSupply(coins));
        }
    }

    @Test
    void preloadPlayerPromotesWithoutLosingConcurrentOfflineMutation() throws Exception {
        UUID uid = UUID.randomUUID();
        AccountId acc = AccountId.player(uid);
        try (var ledger = open(Long.MAX_VALUE)) {
            ledger.preloadPlayer(uid, "Alice");
            // Concurrent offline transfer between AsyncPlayerPreLoginEvent and PlayerJoinEvent
            assertTrue(ledger.executeAtomic(transfer(leg(mint, -250), leg(acc, 250))).success());
            // Redundant preload must never overwrite live state
            ledger.preloadPlayer(uid, "Alice");
            ledger.onPlayerJoin(uid, "Alice");
            assertEquals(250L, ledger.balanceMinor(acc, coins));
            assertEquals("Alice", ledger.cachedPlayerName(uid));
        }
    }

    @Test
    void bloomFilterAndSupplyCounterPreserveExactInvariants() {
        var bloom = new TxIdBloomFilter();
        var added = new ArrayList<UUID>(5_000);
        for (int i = 0; i < 5_000; i++) {
            UUID id = UUID.randomUUID();
            added.add(id);
            bloom.add(id);
        }
        for (UUID id : added) {
            assertTrue(bloom.mightContain(id), "Bloom filter must never have false negatives");
        }
        int fp = 0;
        for (int i = 0; i < 10_000; i++) {
            if (bloom.mightContain(UUID.randomUUID())) fp++;
        }
        assertTrue(fp < 100, "Unexpectedly high false-positive count: " + fp);

        var counter = new ExactSupplyCounter();
        counter.add(Long.MAX_VALUE);
        counter.add(Long.MAX_VALUE);
        counter.add(Long.MAX_VALUE);
        counter.add(-1L);
        counter.add(Long.MIN_VALUE);
        BigInteger expected = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(3))
                .subtract(BigInteger.ONE)
                .add(BigInteger.valueOf(Long.MIN_VALUE));
        assertEquals(expected, counter.toBigInteger());
        assertEquals(Long.MAX_VALUE, counter.toClampedLong());
        counter.add(-Long.MAX_VALUE);
        counter.add(-Long.MAX_VALUE);
        assertEquals(BigInteger.valueOf(-2L), counter.toBigInteger());
        assertEquals(-2L, counter.toClampedLong());
    }

    public static final class CrashWorker {
        public static void main(String[] args) throws Exception {
            var fixture = new SqliteLedgerTest();
            fixture.directory = Path.of(args[0]);
            var recipient = AccountId.player(UUID.fromString(args[1]));
            var ledger = fixture.open(Long.MAX_VALUE);
            var receipt = ledger.submit(fixture.transfer(fixture.leg(fixture.mint, -100),
                    fixture.leg(recipient, 100))).toCompletableFuture().join();
            Runtime.getRuntime().halt(receipt.success() ? 0 : 1);
        }
    }

    @Test
    void rollbackDiscardsBalancesMetricsReceiptsAndSql() throws Exception {
        var grant = transfer(leg(mint, -50), leg(player, 50));
        try (var ledger = open(100)) {
            var before = ledger.macroSnapshot(coins);
            var failed = ledger.transact((db, tx) -> {
                try (var sql = db.createStatement()) {
                    sql.execute("CREATE TABLE doomed (id INTEGER)");
                    tx.execute(grant);
                    tx.execute(transfer(leg(player, -20), leg(island, 20)));
                    assertEquals(0, ledger.balanceMinor(player, coins));
                    sql.execute("INSERT INTO missing_table VALUES (1)");
                }
                return null;
            });
            var error = assertThrows(CompletionException.class, () -> failed.toCompletableFuture().join());
            assertInstanceOf(java.sql.SQLException.class, error.getCause());
            ledger.flush().join();
            assertEquals(before, ledger.macroSnapshot(coins));
            assertEquals(0, ledger.balanceMinor(player, coins));
            assertEquals(0, ledger.balanceMinor(island, coins));
            ledger.transact((db, tx) -> {
                try (var sql = db.createStatement()) {
                    sql.execute("CREATE TABLE doomed (id INTEGER)");
                    tx.execute(grant);
                    tx.execute(grant);
                    tx.execute(transfer(leg(player, -20), leg(island, 20)));
                    sql.execute("INSERT INTO doomed VALUES (1)");
                }
                return null;
            }).toCompletableFuture().join();
            assertEquals(30, ledger.balanceMinor(player, coins));
            assertEquals(50, ledger.macroSnapshot(coins).totalMint24hMinor());
        }
        try (var ledger = open(100);
             var db = DriverManager.getConnection("jdbc:sqlite:" + ledger.databasePath());
             var sql = db.createStatement();
             var rows = sql.executeQuery("SELECT id FROM doomed")) {
            assertTrue(rows.next());
            assertEquals(1, rows.getInt(1));
            assertTrue(ledger.executeAtomic(grant).success());
            assertEquals(30, ledger.balanceMinor(player, coins));
            assertEquals(20, ledger.balanceMinor(island, coins));
            assertEquals(50, ledger.macroSnapshot(coins).totalMint24hMinor());
        }
    }

    @Test
    void evictionBeforeWalCommitKeepsBothUpdatesAndBackpressureRejectsBeforeMutation() throws Exception {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        UUID uuid = UUID.fromString(player.ownerKey());
        try (var ledger = open(100, 2)) {
            var blocked = ledger.transact((db, tx) -> {
                started.countDown();
                try {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException ex) {
                    throw new AssertionError(ex);
                }
                return true;
            });
            try {
                assertTrue(started.await(5, TimeUnit.SECONDS));
                var field = SqliteLedger.class.getDeclaredField("offlineCache");
                field.setAccessible(true);
                var cache = (com.github.benmanes.caffeine.cache.Cache<?, ?>) field.get(ledger);
                assertTrue(ledger.executeAtomic(transfer(leg(mint, -40), leg(player, 40))).success());
                cache.invalidateAll();
                ledger.preloadPlayer(uuid, "test");
                assertEquals(40, ledger.balanceMinor(player, coins));
                assertTrue(ledger.executeAtomic(transfer(leg(player, -5), leg(island, 5))).success());
                cache.invalidateAll();
                assertFalse(ledger.isWriteAvailable());
                assertEquals(EconomyError.STORAGE_UNAVAILABLE,
                        ledger.executeAtomic(transfer(leg(player, -1), leg(island, 1))).error());
                assertTrue(ledger.flush().isCompletedExceptionally());
                assertEquals(35, ledger.balanceMinor(player, coins));
            } finally {
                release.countDown();
            }
            assertTrue(blocked.toCompletableFuture().join());
        }
        try (var ledger = open(100)) {
            assertEquals(35, ledger.balanceMinor(player, coins));
            assertEquals(5, ledger.balanceMinor(island, coins));
        }
    }

    @Test
    void hourlyFlowsExpireWhenIdleAndIgnoreDelayedWritesToReusedSlots() {
        var flow = new HourlyFlows();
        flow.add(100, 1, 2, 3);
        flow.add(123, 4, 5, 6);
        assertEquals(5, flow.snapshot(123).mintMinor());
        assertEquals(5, flow.snapshot(124).sinkMinor());
        flow.add(124, 7, 8, 9);
        flow.add(100, 100, 100, 100);
        assertEquals(15, flow.snapshot(124).p2pMinor());
        assertEquals(0, flow.snapshot(148).mintMinor());
    }

    @Test
    void failedSecondCurrencyLeavesWalletTreasuryRentAndCallbacksUntouched() throws Exception {
        UUID owner = UUID.fromString(player.ownerKey());
        UUID host = UUID.randomUUID();
        var rent = AccountId.island(host);
        var callbacks = new java.util.concurrent.atomic.AtomicInteger();
        try (var ledger = open(100)) {
            ledger.registerRoutingPolicy(new IncomeRoutingPolicyProvider() {
                @Override public RoutingPlan planIncome(IncomeRequest req, EconomyLedgerService service) {
                    if (req.currency().equals(coins)) {
                        return RoutingPlan.allow(UUID.fromString(island.ownerKey()), 30, 15, 5, host,
                                List.of(leg(mint, -50), leg(island, 30), leg(player, 15), leg(rent, 5)),
                                callbacks::incrementAndGet);
                    }
                    return RoutingPlan.allow(null, 0, req.amountMinor(), 0, null, List.of(
                            new LedgerLeg(mint, dust, -req.amountMinor(), false, 0),
                            new LedgerLeg(player, dust, req.amountMinor(), false, 10)), callbacks::incrementAndGet);
                }

                @Override public RoutingPlan planExpense(ExpenseRequest req, EconomyLedgerService service) {
                    throw new AssertionError();
                }

                @Override public long spendableMinor(UUID id, UUID bank, CurrencyId currency, EconomyLedgerService service) {
                    throw new AssertionError();
                }
            });
            for (var channel : List.of(TxChannel.MINION_AUTO, TxChannel.SELL_CHEST)) {
                UUID id = UUID.randomUUID();
                var result = ledger.routeIncomeBatch(List.of(
                        new IncomeRequest(id, channel, "test", coins, owner, owner, null, null, 50, mint, true, null),
                        new IncomeRequest(id, channel, "test", dust, owner, owner, null, null, 11, mint, true, null)));
                assertEquals(EconomyError.CAPACITY, result.receipt().error());
                assertTrue(result.payouts().isEmpty());
                assertEquals(0, callbacks.get());
                assertEquals(0, ledger.balanceMinor(player, coins));
                assertEquals(0, ledger.balanceMinor(island, coins));
                assertEquals(0, ledger.balanceMinor(rent, coins));
                assertEquals(0, ledger.balanceMinor(player, dust));
            }
            UUID id = UUID.randomUUID();
            var result = ledger.routeIncomeBatch(List.of(
                    new IncomeRequest(id, TxChannel.SELL_CHEST, "test", coins, owner, owner, null, null, 50, mint, true, null),
                    new IncomeRequest(id, TxChannel.SELL_CHEST, "test", dust, owner, owner, null, null, 10, mint, true, null)));
            assertTrue(result.receipt().success());
            assertEquals(2, callbacks.get());
            assertEquals(5, result.payouts().get(coins).rentDeltaMinor());
        }
        try (var ledger = open(100)) {
            assertEquals(15, ledger.balanceMinor(player, coins));
            assertEquals(30, ledger.balanceMinor(island, coins));
            assertEquals(5, ledger.balanceMinor(rent, coins));
            assertEquals(10, ledger.balanceMinor(player, dust));
        }
    }

    @Test
    void vaultConcurrentSetUsesAbsoluteTarget() throws Exception {
        try (var ledger = open(100_000); var workers = Executors.newFixedThreadPool(12)) {
            var vault = new VaultServices(null, ledger);
            var spec = ledger.currencies().require(coins);
            UUID owner = UUID.fromString(player.ownerKey());
            var jobs = new ArrayList<Future<?>>();
            for (int i = 1; i <= 400; i++) {
                int value = i;
                jobs.add(workers.submit(() -> {
                    var amount = java.math.BigDecimal.valueOf(value, 2);
                    var result = value % 2 == 0
                            ? vault.changeSync("test", owner, spec, amount, VaultServices.Change.SET)
                            : vault.changeAsync("test", owner, spec, amount, VaultServices.Change.SET).join();
                    assertEquals("SUCCESS", result.type());
                    assertEquals(amount, result.balance());
                }));
            }
            for (var job : jobs) job.get();
        }
    }

    @Test
    void failedWalBatchFailsDurableFutureAndRejectsFurtherWrites() throws Exception {
        try (var ledger = open(100)) {
            ledger.transact((db, tx) -> {
                try (var sql = db.createStatement()) {
                    sql.execute("CREATE TRIGGER reject_write BEFORE INSERT ON aethereco_accounts "
                            + "BEGIN SELECT RAISE(ABORT, 'test write failure'); END");
                }
                return null;
            }).toCompletableFuture().join();
            var grant = transfer(leg(mint, -10), leg(player, 10));
            var pending = ledger.submit(grant).toCompletableFuture();
            assertThrows(CompletionException.class, pending::join);
            assertFalse(ledger.isWriteAvailable());
            assertThrows(CompletionException.class, () -> ledger.flush().join());
            assertEquals(EconomyError.STORAGE_UNAVAILABLE, ledger.executeAtomic(grant).error());
        }
        try (var ledger = open(100)) {
            assertEquals(0, ledger.balanceMinor(player, coins));
        }
    }

    @Test
    void idempotencyReadFailureCannotBecomeANewTransfer() throws Exception {
        var grant = transfer(leg(mint, -10), leg(player, 10));
        try (var ledger = open(100)) {
            assertTrue(ledger.submit(grant).toCompletableFuture().join().success());
        }
        try (var ledger = open(100)) {
            var field = SqliteLedger.class.getDeclaredField("psReadIdempotency");
            field.setAccessible(true);
            ((java.sql.PreparedStatement) field.get(ledger)).close();
            assertThrows(IllegalStateException.class, () -> ledger.executeAtomic(grant));
            assertEquals(10, ledger.balanceMinor(player, coins));
        }
    }

    private SqliteLedger open(long maxCap) throws Exception {
        return open(maxCap, 131_072);
    }

    private SqliteLedger open(long maxCap, int capacity) throws Exception {
        return new SqliteLedger(directory.resolve("economy.db"), new CurrencyRegistry(List.of(
                new CurrencySpec(coins, "Coins", "", 2, 0, maxCap, true, true, 0, true, null),
                new CurrencySpec(dust, "Dust", "", 0, 0, Long.MAX_VALUE, false, false, 0, false, null)
        )), Logger.getLogger("test"), capacity);
    }

    private LedgerLeg leg(AccountId account, long delta) {
        return new LedgerLeg(account, coins, delta, delta < 0, 0);
    }

    private MultiLegTransfer transfer(LedgerLeg... legs) {
        return new MultiLegTransfer(UUID.randomUUID(), TxChannel.ADMIN, "test", null, List.of(legs), false, null);
    }
}
