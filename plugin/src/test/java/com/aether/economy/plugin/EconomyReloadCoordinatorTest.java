package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyError;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.ledger.TxChannel;
import com.aether.kernel.ReloadCoordinator;
import com.aether.kernel.ReloadReport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies {@link ReloadCoordinator} integration in {@link EconomyModules}: two-phase atomic hot
 * reload of currency formatting, limits, and confirmation threshold, while preserving live state
 * untouched when validation fails (e.g., scale mutation, added/removed currencies, or invalid limits).
 */
class EconomyReloadCoordinatorTest {

    @TempDir Path directory;

    @Test
    void reloadCoordinatorAtomicallyUpdatesFormattingAndLimitsAndRejectsUnsafeStructuralChanges() throws Exception {
        Path configPath = directory.resolve("config.yml");
        Files.writeString(configPath, """
                pay-confirm-threshold-minor: 100000
                currencies:
                  coins:
                    display-name: "Gold"
                    symbol: "$"
                    scale: 2
                    default-balance-minor: 100
                    max-balance-minor: 1000
                    vault-primary: true
                    payable: true
                    pay-tax-ppm: 10000
                    island-bank-allowed: true
                  stardust:
                    display-name: "Stardust"
                    symbol: "*"
                    scale: 0
                    default-balance-minor: 0
                    max-balance-minor: 500
                    vault-primary: false
                    payable: false
                    pay-tax-ppm: 0
                    island-bank-allowed: false
                """);

        CurrencyId coins = new CurrencyId(0, "coins");
        CurrencyId stardust = new CurrencyId(1, "stardust");
        CurrencyRegistry initial = new CurrencyRegistry(List.of(
                new CurrencySpec(coins, "Gold", "$", 2, 100L, 1_000L, true, true, 10_000, true, null),
                new CurrencySpec(stardust, "Stardust", "*", 0, 0L, 500L, false, false, 0, false, null)
        ));

        try (var ledger = new SqliteLedger(directory.resolve("reload.db"), initial, Logger.getLogger("reload-test"))) {
            AtomicLong threshold = new AtomicLong(100_000L);
            AtomicInteger afterCommits = new AtomicInteger();
            var coordinator = new ReloadCoordinator();
            coordinator.register("configuration", EconomyModules.createConfigReloadable(
                    configPath,
                    ledger::currencies,
                    ledger::updateCurrencySpecs,
                    threshold::set,
                    afterCommits::incrementAndGet
            ));

            // 1. Valid hot reload: update display-name, symbol, max-balance-minor, pay-tax-ppm, threshold
            Files.writeString(configPath, """
                    pay-confirm-threshold-minor: 250000
                    currencies:
                      stardust:
                        display-name: "Star Dust+"
                        symbol: "✦"
                        scale: 0
                        default-balance-minor: 5
                        max-balance-minor: 2000
                        vault-primary: false
                        payable: true
                        pay-tax-ppm: 500
                        island-bank-allowed: true
                      coins:
                        display-name: "Imperial Gold"
                        symbol: "⛁"
                        scale: 2
                        default-balance-minor: 200
                        max-balance-minor: 5000
                        vault-primary: true
                        payable: true
                        pay-tax-ppm: 25000
                        island-bank-allowed: true
                    """);

            ReloadReport ok = coordinator.reloadSync();
            assertTrue(ok.isSuccess(), "Expected reload success, got " + ok);
            assertEquals(1, afterCommits.get());
            assertEquals(250_000L, threshold.get());

            CurrencySpec reloadedCoins = ledger.currencies().require(coins);
            assertEquals("Imperial Gold", reloadedCoins.displayName());
            assertEquals("⛁", reloadedCoins.symbol());
            assertEquals(5_000L, reloadedCoins.maxBalanceMinor());
            assertEquals(25_000, reloadedCoins.payTaxPpm());
            assertEquals(0, reloadedCoins.id().ordinal(), "Existing ordinal must be preserved even if YAML key order changed");

            CurrencySpec reloadedDust = ledger.currencies().require(stardust);
            assertEquals("Star Dust+", reloadedDust.displayName());
            assertEquals("✦", reloadedDust.symbol());
            assertEquals(2_000L, reloadedDust.maxBalanceMinor());
            assertTrue(reloadedDust.islandBankAllowed());
            assertEquals(1, reloadedDust.id().ordinal());

            // Live ledger immediately enforces reloaded maxBalanceMinor (2000 > old 1000 cap succeeds, 5001 rejected)
            AccountId player = AccountId.player(UUID.randomUUID());
            AccountId mint = AccountId.systemMint("reload");
            assertTrue(ledger.executeAtomic(new MultiLegTransfer(UUID.randomUUID(), TxChannel.ADMIN, "test", null,
                    List.of(new LedgerLeg(mint, coins, -2_000L, false, 0L),
                            new LedgerLeg(player, coins, 2_000L, false, 0L)), false, null)).success());
            assertEquals(EconomyError.CAPACITY, ledger.executeAtomic(new MultiLegTransfer(UUID.randomUUID(), TxChannel.ADMIN, "test", null,
                    List.of(new LedgerLeg(mint, coins, -4_000L, false, 0L),
                            new LedgerLeg(player, coins, 4_000L, false, 0L)), false, null)).error());

            // 2. Unsafe reload: changing currency scale -> MUST abort with zero live state mutation
            Files.writeString(configPath, """
                    pay-confirm-threshold-minor: 999999
                    currencies:
                      coins:
                        display-name: "Broken"
                        symbol: "X"
                        scale: 4
                        default-balance-minor: 0
                        max-balance-minor: 5000
                        vault-primary: true
                        payable: true
                        pay-tax-ppm: 0
                        island-bank-allowed: true
                      stardust:
                        display-name: "Stardust"
                        symbol: "*"
                        scale: 0
                        default-balance-minor: 0
                        max-balance-minor: 500
                        vault-primary: false
                        payable: false
                        pay-tax-ppm: 0
                        island-bank-allowed: false
                    """);
            ReloadReport badScale = coordinator.reloadSync();
            assertInstanceOf(ReloadReport.Failure.class, badScale);
            assertEquals(1, afterCommits.get());
            assertEquals(250_000L, threshold.get(), "Failed reload must preserve previous threshold");
            assertEquals("Imperial Gold", ledger.currencies().require(coins).displayName(), "Failed reload must preserve previous registry");

            // 3. Unsafe reload: removing a currency -> MUST abort cleanly
            Files.writeString(configPath, """
                    pay-confirm-threshold-minor: 1
                    currencies:
                      coins:
                        display-name: "OnlyCoins"
                        symbol: "C"
                        scale: 2
                        default-balance-minor: 0
                        max-balance-minor: 5000
                        vault-primary: true
                        payable: true
                        pay-tax-ppm: 0
                        island-bank-allowed: true
                    """);
            ReloadReport missingCurrency = coordinator.reloadSync();
            assertInstanceOf(ReloadReport.Failure.class, missingCurrency);
            assertEquals(2, ledger.currencies().size());
            assertEquals("Imperial Gold", ledger.currencies().require(coins).displayName());
        }
    }
}
