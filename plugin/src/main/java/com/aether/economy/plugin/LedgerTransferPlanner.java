package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.AccountType;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyError;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.ledger.TransferReceipt;
import com.aether.economy.plugin.LedgerPersistenceCodec.AccountDirty;
import com.aether.economy.plugin.LedgerPersistenceCodec.AccountState;
import com.aether.economy.plugin.LedgerPersistenceCodec.PersistTransfer;
import org.jetbrains.annotations.Nullable;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;

/**
 * Pure, lock-free validation and leg simulation for {@link SqliteLedger}: verifies double-entry
 * zero-sum invariants, policy rules, floor/cap limits, P2P volume, and dirty-currency snapshots.
 */
final class LedgerTransferPlanner {

    private LedgerTransferPlanner() {}

    record PrecheckResult(@Nullable EconomyError error, @Nullable TreeSet<AccountId> realAccounts) {}

    record EvaluationResult(@Nullable EconomyError error, @Nullable PersistTransfer write) {}

    static PrecheckResult precheck(MultiLegTransfer transfer, CurrencyRegistry registry) {
        int curCount = registry.size();
        long[] sumByCurrency = new long[curCount];
        TreeSet<AccountId> uniqueRealAccounts = new TreeSet<>();
        boolean islandCurrencyDisabled = false;
        for (LedgerLeg leg : transfer.legs()) {
            CurrencySpec spec;
            try {
                spec = registry.require(leg.currency());
            } catch (IllegalArgumentException ex) {
                return new PrecheckResult(EconomyError.UNKNOWN_CURRENCY, null);
            }
            if (leg.account().type() == AccountType.ISLAND && !spec.islandBankAllowed()) {
                islandCurrencyDisabled = true;
            }
            try {
                sumByCurrency[spec.id().ordinal()] = Math.addExact(sumByCurrency[spec.id().ordinal()], leg.deltaMinor());
            } catch (ArithmeticException overflow) {
                return new PrecheckResult(EconomyError.OVERFLOW, null);
            }
            if (LedgerPersistenceCodec.isRealAccount(leg.account().type())) {
                uniqueRealAccounts.add(leg.account());
            }
        }
        for (long sum : sumByCurrency) {
            if (sum != 0L) {
                return new PrecheckResult(EconomyError.UNBALANCED, null);
            }
        }
        if (islandCurrencyDisabled) {
            return new PrecheckResult(EconomyError.ISLAND_CURRENCY_DISABLED, null);
        }
        return new PrecheckResult(null, uniqueRealAccounts);
    }

    static EvaluationResult evaluate(
            MultiLegTransfer transfer,
            CurrencyRegistry registry,
            Map<AccountId, AccountState> liveMap,
            @Nullable CompletableFuture<TransferReceipt> durableFuture
    ) {
        int curCount = registry.size();
        Map<AccountId, long[]> workingMap = new LinkedHashMap<>(liveMap.size() * 2);
        liveMap.forEach((acc, live) -> workingMap.put(acc, live.balances.clone()));

        long[] postBalances = new long[transfer.legs().size()];
        long[] mintByCur = new long[curCount];
        long[] sinkByCur = new long[curCount];
        long[] p2pByCur = new long[curCount];

        for (int i = 0; i < transfer.legs().size(); i++) {
            LedgerLeg leg = transfer.legs().get(i);
            CurrencySpec spec = registry.require(leg.currency());
            int c = spec.id().ordinal();
            AccountId acc = leg.account();
            if (!LedgerPersistenceCodec.isRealAccount(acc.type())) {
                if (acc.type() == AccountType.SYSTEM_MINT && leg.deltaMinor() < 0L) {
                    mintByCur[c] = LedgerPersistenceCodec.saturatingAdd(mintByCur[c], -leg.deltaMinor());
                } else if (acc.type() == AccountType.TAX_SINK && leg.deltaMinor() > 0L) {
                    sinkByCur[c] = LedgerPersistenceCodec.saturatingAdd(sinkByCur[c], leg.deltaMinor());
                }
                postBalances[i] = 0L;
                continue;
            }
            long[] working = workingMap.get(acc);
            long before = working[c];
            long after;
            try {
                after = Math.addExact(before, leg.deltaMinor());
            } catch (ArithmeticException overflow) {
                return new EvaluationResult(EconomyError.OVERFLOW, null);
            }
            if (after < 0L) {
                return new EvaluationResult(EconomyError.INSUFFICIENT_FUNDS, null);
            }
            if (leg.deltaMinor() > 0L) {
                long legCap = leg.maxCapMinor() > 0L ? leg.maxCapMinor() : Long.MAX_VALUE;
                long effectiveCap = Math.min(spec.maxBalanceMinor(), legCap);
                if (after > effectiveCap) {
                    return new EvaluationResult(EconomyError.CAPACITY, null);
                }
            }
            working[c] = after;
            postBalances[i] = after;
        }

        // Compute pure P2P volume (transfers between PLAYER/ISLAND/ESCROW without mint/sink)
        for (int c = 0; c < curCount; c++) {
            if (mintByCur[c] == 0L && sinkByCur[c] == 0L) {
                long posReal = 0L;
                for (LedgerLeg leg : transfer.legs()) {
                    if (leg.currency().ordinal() == c
                            && LedgerPersistenceCodec.isRealAccount(leg.account().type())
                            && leg.deltaMinor() > 0L) {
                        posReal = LedgerPersistenceCodec.saturatingAdd(posReal, leg.deltaMinor());
                    }
                }
                p2pByCur[c] = posReal;
            }
        }

        Map<AccountId, AccountDirty> snapshotsForDisk = new HashMap<>(workingMap.size() * 2);
        for (var entry : workingMap.entrySet()) {
            AccountId acc = entry.getKey();
            long[] next = entry.getValue();
            long[] live = liveMap.get(acc).balances;
            long dirtyMask = 0L;
            boolean[] extraDirty = null;
            for (int c = 0; c < curCount; c++) {
                if (next[c] != live[c]) {
                    if (c < 64) {
                        dirtyMask |= (1L << c);
                    } else {
                        if (extraDirty == null) {
                            extraDirty = new boolean[curCount - 64];
                        }
                        extraDirty[c - 64] = true;
                    }
                }
            }
            if (dirtyMask != 0L || extraDirty != null) {
                snapshotsForDisk.put(acc, new AccountDirty(next, dirtyMask, extraDirty));
            }
        }

        TransferReceipt receipt = TransferReceipt.ok(transfer.txId(), postBalances);
        PersistTransfer write = new PersistTransfer(transfer, System.currentTimeMillis(), snapshotsForDisk,
                mintByCur, sinkByCur, p2pByCur, durableFuture, receipt);
        return new EvaluationResult(null, write);
    }
}
