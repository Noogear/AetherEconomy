package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.ledger.TxChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

class SqliteEconomyReportsTest {
    @TempDir Path directory;

    @Test
    void reportsExactSupplyAboveLongRangeResolvesNamesAndSeparatesChannels() throws Exception {
        var coins = new CurrencyId(0, "coins");
        var currencies = new CurrencyRegistry(List.of(
                new CurrencySpec(coins, "Coins", "$", 2, 0, Long.MAX_VALUE, true, true, 0, true, null)));
        Path path = directory.resolve("economy data.db");
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        try (var ledger = new SqliteLedger(path, currencies, Logger.getAnonymousLogger());
             var reports = new SqliteEconomyReports(path, currencies, ledger)) {
            ledger.onPlayerJoin(first, "Alice");
            ledger.onPlayerJoin(second, "Bob");
            trade(ledger, coins, TxChannel.ADMIN, AccountId.systemMint("first"), AccountId.player(first), Long.MAX_VALUE);
            trade(ledger, coins, TxChannel.ADMIN, AccountId.systemMint("second"), AccountId.player(second), Long.MAX_VALUE);
            trade(ledger, coins, TxChannel.PLAYER_PAY, AccountId.player(second), AccountId.escrow(second), 50);
            trade(ledger, coins, TxChannel.BLACK_MARKET, AccountId.player(first), AccountId.taxSink("black_market"), 2);

            var snapshot = reports.snapshot(coins, Instant.EPOCH).toCompletableFuture().join();
            var issued = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.TWO);
            assertEquals(issued.subtract(BigInteger.TWO), snapshot.supply());
            assertEquals(issued, snapshot.channels().get(TxChannel.ADMIN).faucet());
            assertEquals(BigInteger.TWO, snapshot.channels().get(TxChannel.BLACK_MARKET).sink());
            assertEquals(BigInteger.valueOf(50), snapshot.channels().get(TxChannel.PLAYER_PAY).p2p());

            var top = reports.leaderboard(coins, 1).toCompletableFuture().join();
            assertEquals(List.of(first, second), top.stream().map(balance -> balance.player()).toList());
            assertEquals(List.of("Alice", "Bob"), top.stream().map(balance -> balance.playerName()).toList());
            assertEquals(Long.MAX_VALUE - 2, top.getFirst().minor());
            assertTrue(reports.leaderboard(coins, 2).toCompletableFuture().join().isEmpty());

            var hist = reports.playerHistory(first, 1, 10).toCompletableFuture().join();
            assertEquals(2, hist.size());
        }
    }

    private static void trade(SqliteLedger ledger, CurrencyId currency, TxChannel channel, AccountId from, AccountId to,
                              long amount) {
        assertTrue(ledger.executeAtomic(new MultiLegTransfer(UUID.randomUUID(), channel, "report-test", null,
                List.of(new LedgerLeg(from, currency, -amount, false, 0), new LedgerLeg(to, currency, amount, false, 0)),
                false, null)).success());
    }
}
