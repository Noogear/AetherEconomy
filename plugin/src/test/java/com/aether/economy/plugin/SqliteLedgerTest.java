package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyError;
import com.aether.economy.ledger.LedgerLeg;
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

    private SqliteLedger open(long maxCap) throws Exception {
        return new SqliteLedger(directory.resolve("economy.db"), new CurrencyRegistry(List.of(
                new CurrencySpec(coins, "Coins", "", 2, 0, maxCap, true, true, 0, true, null),
                new CurrencySpec(dust, "Dust", "", 0, 0, Long.MAX_VALUE, false, false, 0, false, null)
        )), Logger.getLogger("test"));
    }

    private LedgerLeg leg(AccountId account, long delta) {
        return new LedgerLeg(account, coins, delta, delta < 0, 0);
    }

    private MultiLegTransfer transfer(LedgerLeg... legs) {
        return new MultiLegTransfer(UUID.randomUUID(), TxChannel.ADMIN, "test", null, List.of(legs), false, null);
    }
}
