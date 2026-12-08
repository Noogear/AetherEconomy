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

import java.nio.file.Path;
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
