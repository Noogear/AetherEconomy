package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyError;
import com.aether.economy.ledger.EconomyLedgerService;
import com.aether.economy.ledger.ExpenseRequest;
import com.aether.economy.ledger.IncomeBatchReceipt;
import com.aether.economy.ledger.IncomeRequest;
import com.aether.economy.ledger.IslandRoutingPolicyProvider;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.RoutingPlan;
import com.aether.economy.ledger.TxChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * P0-16 regression suite: verifies that multi-currency {@link EconomyLedgerService#routeIncomeBatch}
 * executes all currencies, island treasury legs, tenant rent legs, and wallet legs in a single atomic
 * transaction — rolling back EVERY leg and suppressing ALL post-commit callbacks if ANY single leg
 * or currency fails (capacity overflow, policy rejection, or disabled island currency).
 */
class MultiCurrencyRouteIncomeBatchAtomicityTest {

    private final CurrencyId coins = new CurrencyId(0, "coins");
    private final CurrencyId dust = new CurrencyId(1, "dust");
    private final CurrencyId gems = new CurrencyId(2, "gems");
    private final AccountId mint = AccountId.systemMint("p0-16");

    @TempDir Path directory;

    @Test
    void failureInAnyCurrencyLegAtomicallyRollsBackAllWalletTreasuryRentLegsAndCallbacks() throws Exception {
        UUID ownerId = UUID.randomUUID();
        UUID ownerIslandId = UUID.randomUUID();
        UUID landlordIslandId = UUID.randomUUID();
        AccountId wallet = AccountId.player(ownerId);
        AccountId treasury = AccountId.island(ownerIslandId);
        AccountId rentVault = AccountId.island(landlordIslandId);
        AtomicInteger callbackCount = new AtomicInteger();
        AtomicBoolean rejectThirdCurrency = new AtomicBoolean(false);
        AtomicBoolean routeDustToDisabledIsland = new AtomicBoolean(false);

        try (var ledger = open()) {
            ledger.registerRoutingPolicy(new IslandRoutingPolicyProvider() {
                @Override
                public RoutingPlan planIncome(IncomeRequest req, EconomyLedgerService service) {
                    if (req.currency().equals(coins)) {
                        // 60% treasury, 30% player wallet, 10% tenant rent
                        long amt = req.amountMinor();
                        long t = (amt * 60) / 100;
                        long r = (amt * 10) / 100;
                        long w = amt - t - r;
                        return RoutingPlan.allow(ownerIslandId, t, w, r, landlordIslandId, List.of(
                                new LedgerLeg(mint, coins, -amt, false, 0L),
                                new LedgerLeg(treasury, coins, t, false, 10_000L),
                                new LedgerLeg(wallet, coins, w, false, 10_000L),
                                new LedgerLeg(rentVault, coins, r, false, 10_000L)
                        ), callbackCount::incrementAndGet);
                    }
                    if (req.currency().equals(dust)) {
                        if (routeDustToDisabledIsland.get()) {
                            return RoutingPlan.allow(ownerIslandId, req.amountMinor(), 0L, 0L, null, List.of(
                                    new LedgerLeg(mint, dust, -req.amountMinor(), false, 0L),
                                    new LedgerLeg(treasury, dust, req.amountMinor(), false, 100L)
                            ), callbackCount::incrementAndGet);
                        }
                        return RoutingPlan.allow(null, 0L, req.amountMinor(), 0L, null, List.of(
                                new LedgerLeg(mint, dust, -req.amountMinor(), false, 0L),
                                new LedgerLeg(wallet, dust, req.amountMinor(), false, 50L)
                        ), callbackCount::incrementAndGet);
                    }
                    if (rejectThirdCurrency.get()) {
                        return RoutingPlan.reject(EconomyError.ROUTING_REJECTED, ownerIslandId);
                    }
                    return RoutingPlan.allow(ownerIslandId, req.amountMinor(), 0L, 0L, null, List.of(
                            new LedgerLeg(mint, gems, -req.amountMinor(), false, 0L),
                            new LedgerLeg(treasury, gems, req.amountMinor(), false, 500L)
                    ), callbackCount::incrementAndGet);
                }

                @Override
                public RoutingPlan planExpense(ExpenseRequest req, EconomyLedgerService service) {
                    throw new AssertionError("Unused");
                }

                @Override
                public long spendableMinor(UUID id, UUID bank, CurrencyId currency, EconomyLedgerService service) {
                    throw new AssertionError("Unused");
                }
            });

            // Case 1: Leg 2 (dust) breaches capacity cap (51 > 50) -> coins (wallet+treasury+rent) AND gems MUST stay 0!
            for (TxChannel channel : List.of(TxChannel.SELL_CHEST, TxChannel.MINION_AUTO)) {
                UUID txId = UUID.randomUUID();
                IncomeBatchReceipt failed = ledger.routeIncomeBatch(List.of(
                        new IncomeRequest(txId, channel, "p0-16", coins, ownerId, ownerId, null, null, 1_000L, mint, true, null),
                        new IncomeRequest(txId, channel, "p0-16", dust, ownerId, ownerId, null, null, 51L, mint, true, null),
                        new IncomeRequest(txId, channel, "p0-16", gems, ownerId, ownerId, null, null, 20L, mint, true, null)
                ));
                assertFalse(failed.receipt().success());
                assertEquals(EconomyError.CAPACITY, failed.receipt().error());
                assertTrue(failed.payouts().isEmpty());
                assertEquals(0, callbackCount.get());
                assertAllZero(ledger, wallet, treasury, rentVault);
            }

            // Case 2: Policy rejects 3rd currency (gems) -> coins & dust legs MUST NOT execute!
            rejectThirdCurrency.set(true);
            UUID txPolicyFail = UUID.randomUUID();
            IncomeBatchReceipt policyFailed = ledger.routeIncomeBatch(List.of(
                    new IncomeRequest(txPolicyFail, TxChannel.SELL_CHEST, "p0-16", coins, ownerId, ownerId, null, null, 1_000L, mint, false, null),
                    new IncomeRequest(txPolicyFail, TxChannel.SELL_CHEST, "p0-16", dust, ownerId, ownerId, null, null, 20L, mint, false, null),
                    new IncomeRequest(txPolicyFail, TxChannel.SELL_CHEST, "p0-16", gems, ownerId, ownerId, null, null, 10L, mint, false, null)
            ));
            assertEquals(EconomyError.ROUTING_REJECTED, policyFailed.receipt().error());
            assertEquals(ownerIslandId, policyFailed.rejectedIslandId());
            assertEquals(0, callbackCount.get());
            assertAllZero(ledger, wallet, treasury, rentVault);
            rejectThirdCurrency.set(false);

            // Case 3: Dust routed to island bank when dust.islandBankAllowed == false -> ALL legs rejected!
            routeDustToDisabledIsland.set(true);
            UUID txDisabledIsland = UUID.randomUUID();
            IncomeBatchReceipt disabledFailed = ledger.routeIncomeBatch(List.of(
                    new IncomeRequest(txDisabledIsland, TxChannel.SELL_CHEST, "p0-16", coins, ownerId, ownerId, null, null, 1_000L, mint, false, null),
                    new IncomeRequest(txDisabledIsland, TxChannel.SELL_CHEST, "p0-16", dust, ownerId, ownerId, null, null, 20L, mint, false, null)
            ));
            assertEquals(EconomyError.ISLAND_CURRENCY_DISABLED, disabledFailed.receipt().error());
            assertEquals(0, callbackCount.get());
            assertAllZero(ledger, wallet, treasury, rentVault);
            routeDustToDisabledIsland.set(false);

            // Case 4: Valid 3-currency batch succeeds atomically, fires all 3 callbacks, and is idempotent on replay
            UUID txOk = UUID.randomUUID();
            List<IncomeRequest> validBatch = List.of(
                    new IncomeRequest(txOk, TxChannel.SELL_CHEST, "p0-16", coins, ownerId, ownerId, null, null, 1_000L, mint, false, "batch-sale"),
                    new IncomeRequest(txOk, TxChannel.SELL_CHEST, "p0-16", dust, ownerId, ownerId, null, null, 40L, mint, false, "batch-sale"),
                    new IncomeRequest(txOk, TxChannel.SELL_CHEST, "p0-16", gems, ownerId, ownerId, null, null, 25L, mint, false, "batch-sale")
            );
            IncomeBatchReceipt ok = ledger.routeIncomeBatch(validBatch);
            assertTrue(ok.receipt().success());
            assertEquals(3, callbackCount.get());
            assertEquals(600L, ok.payouts().get(coins).treasuryDeltaMinor());
            assertEquals(300L, ok.payouts().get(coins).walletDeltaMinor());
            assertEquals(100L, ok.payouts().get(coins).rentDeltaMinor());
            assertEquals(40L, ok.payouts().get(dust).walletDeltaMinor());
            assertEquals(25L, ok.payouts().get(gems).treasuryDeltaMinor());

            // Replay same txId -> balances MUST NOT double!
            IncomeBatchReceipt replay = ledger.routeIncomeBatch(validBatch);
            assertTrue(replay.receipt().success());
            assertEquals(300L, ledger.balanceMinor(wallet, coins));
            assertEquals(600L, ledger.balanceMinor(treasury, coins));
            assertEquals(100L, ledger.balanceMinor(rentVault, coins));
            assertEquals(40L, ledger.balanceMinor(wallet, dust));
            assertEquals(25L, ledger.balanceMinor(treasury, gems));
        }

        // Durable persistence verification across restart
        try (var reopened = open()) {
            assertEquals(300L, reopened.balanceMinor(wallet, coins));
            assertEquals(600L, reopened.balanceMinor(treasury, coins));
            assertEquals(100L, reopened.balanceMinor(rentVault, coins));
            assertEquals(40L, reopened.balanceMinor(wallet, dust));
            assertEquals(25L, reopened.balanceMinor(treasury, gems));
        }
    }

    private void assertAllZero(SqliteLedger ledger, AccountId wallet, AccountId treasury, AccountId rentVault) {
        assertEquals(0L, ledger.balanceMinor(wallet, coins));
        assertEquals(0L, ledger.balanceMinor(treasury, coins));
        assertEquals(0L, ledger.balanceMinor(rentVault, coins));
        assertEquals(0L, ledger.balanceMinor(wallet, dust));
        assertEquals(0L, ledger.balanceMinor(treasury, dust));
        assertEquals(0L, ledger.balanceMinor(treasury, gems));
        assertEquals(BigInteger.ZERO, ledger.exactCirculatingSupply(coins));
        assertEquals(BigInteger.ZERO, ledger.exactCirculatingSupply(dust));
        assertEquals(BigInteger.ZERO, ledger.exactCirculatingSupply(gems));
    }

    private SqliteLedger open() throws Exception {
        return new SqliteLedger(directory.resolve("p0_16.db"), new CurrencyRegistry(List.of(
                new CurrencySpec(coins, "Coins", "$", 2, 0L, 10_000L, true, true, 0, true, null),
                new CurrencySpec(dust, "Dust", "*", 0, 0L, 100L, false, false, 0, false, null),
                new CurrencySpec(gems, "Gems", "#", 0, 0L, 500L, false, false, 0, true, null)
        )), Logger.getLogger("p0-16"));
    }
}
