package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.plugin.LedgerPersistenceCodec.AccountDirty;
import com.aether.economy.plugin.LedgerPersistenceCodec.CoalesceBucket;
import com.aether.economy.plugin.LedgerPersistenceCodec.CoalesceKey;
import com.aether.economy.plugin.LedgerPersistenceCodec.MacroKey;
import com.aether.economy.plugin.LedgerPersistenceCodec.PersistTransfer;
import com.aether.economy.plugin.LedgerPersistenceCodec.PlayerPrefOp;

import java.math.BigInteger;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * JDBC batch writer executing single-transaction SQLite WAL group commits for accounts,
 * idempotency receipts, immediate/coalesced audit rows, hourly macro aggregates, and player prefs.
 */
final class SqliteWalBatchPersister implements AutoCloseable {

    private final Connection writeConnection;
    private final Supplier<CurrencyRegistry> registrySupplier;
    private final PreparedStatement psUpsertAccount;
    private final PreparedStatement psInsertIdempotency;
    private final PreparedStatement psInsertAudit;
    private final PreparedStatement psSelectMacroHourly;
    private final PreparedStatement psUpsertMacroHourly;
    private final PreparedStatement psUpsertPlayerName;
    private final PreparedStatement psUpsertPlayerPref;

    SqliteWalBatchPersister(Connection writeConnection, Supplier<CurrencyRegistry> registrySupplier) throws SQLException {
        this.writeConnection = writeConnection;
        this.registrySupplier = registrySupplier;
        PreparedStatement upsertAccount = null;
        PreparedStatement insertIdem = null;
        PreparedStatement insertAudit = null;
        PreparedStatement selectMacro = null;
        PreparedStatement upsertMacro = null;
        PreparedStatement upsertName = null;
        PreparedStatement upsertPref = null;
        try {
            upsertAccount = writeConnection.prepareStatement(LedgerSchema.UPSERT_ACCOUNT_SQL);
            insertIdem = writeConnection.prepareStatement(LedgerSchema.INSERT_IDEMPOTENCY_SQL);
            insertAudit = writeConnection.prepareStatement(LedgerSchema.INSERT_AUDIT_SQL);
            selectMacro = writeConnection.prepareStatement(LedgerSchema.SELECT_MACRO_HOURLY_SQL);
            upsertMacro = writeConnection.prepareStatement(LedgerSchema.UPSERT_MACRO_HOURLY_SQL);
            upsertName = writeConnection.prepareStatement(LedgerSchema.UPSERT_PLAYER_NAME_SQL);
            upsertPref = writeConnection.prepareStatement(LedgerSchema.UPSERT_PLAYER_PREF_SQL);
        } catch (SQLException ex) {
            LedgerSchema.closeQuietly(upsertPref);
            LedgerSchema.closeQuietly(upsertName);
            LedgerSchema.closeQuietly(upsertMacro);
            LedgerSchema.closeQuietly(selectMacro);
            LedgerSchema.closeQuietly(insertAudit);
            LedgerSchema.closeQuietly(insertIdem);
            LedgerSchema.closeQuietly(upsertAccount);
            throw ex;
        }
        this.psUpsertAccount = upsertAccount;
        this.psInsertIdempotency = insertIdem;
        this.psInsertAudit = insertAudit;
        this.psSelectMacroHourly = selectMacro;
        this.psUpsertMacroHourly = upsertMacro;
        this.psUpsertPlayerName = upsertName;
        this.psUpsertPlayerPref = upsertPref;
    }

    static void foldAudit(List<PersistTransfer> transfers, Map<CoalesceKey, CoalesceBucket> coalesceMap) {
        for (PersistTransfer pt : transfers) {
            MultiLegTransfer tx = pt.transfer();
            if (!tx.coalesceAuditLog()) continue;
            long[] posts = pt.receipt().postBalancesMinor();
            for (int i = 0; i < tx.legs().size(); i++) {
                LedgerLeg leg = tx.legs().get(i);
                CoalesceKey ck = new CoalesceKey(leg.account(), leg.currency().ordinal(), tx.channel());
                CoalesceBucket b = coalesceMap.computeIfAbsent(ck, _ -> new CoalesceBucket());
                b.deltaMinor += leg.deltaMinor();
                b.lastBalanceAfter = posts[i];
                b.lastTsMs = pt.timestampMs();
                b.count++;
                b.lastTxId = tx.txId();
                b.actorUuid = tx.actorUuid();
            }
        }
    }

    void persistGroup(
            List<PersistTransfer> transfers,
            List<PlayerPrefOp> prefs,
            Map<CoalesceKey, CoalesceBucket> coalesceMap,
            Map<MacroKey, BigInteger[]> macroHourlyCache,
            boolean flushCoalesce
    ) throws SQLException {
        List<CurrencySpec> specs = registrySupplier.get().all();

        persistAccounts(transfers, specs);
        persistIdempotency(transfers);
        persistAuditRows(transfers, specs, coalesceMap, flushCoalesce);

        Map<MacroKey, BigInteger[]> pendingMacroUpdates = null;
        long maxHour = 0L;
        if (!transfers.isEmpty()) {
            Map<MacroKey, BigInteger[]> macroAgg = new HashMap<>();
            for (PersistTransfer pt : transfers) {
                long hour = pt.timestampMs() / LedgerMetricsWindow.MILLIS_PER_HOUR;
                if (hour > maxHour) maxHour = hour;
                int ch = pt.transfer().channel().ordinal();
                for (int c = 0; c < specs.size(); c++) {
                    long m = pt.mintByCurrency()[c];
                    long s = pt.sinkByCurrency()[c];
                    long p = pt.p2pByCurrency()[c];
                    if ((m | s | p) != 0L) {
                        var arr = macroAgg.computeIfAbsent(new MacroKey(specs.get(c).id().key(), hour, ch),
                                _ -> new BigInteger[]{BigInteger.ZERO, BigInteger.ZERO, BigInteger.ZERO});
                        if (m != 0L) arr[0] = arr[0].add(BigInteger.valueOf(m));
                        if (s != 0L) arr[1] = arr[1].add(BigInteger.valueOf(s));
                        if (p != 0L) arr[2] = arr[2].add(BigInteger.valueOf(p));
                    }
                }
            }
            if (!macroAgg.isEmpty()) {
                pendingMacroUpdates = persistMacroHourly(macroAgg, macroHourlyCache);
            }
        }

        persistPlayerPrefs(prefs);
        writeConnection.commit();

        if (pendingMacroUpdates != null) {
            macroHourlyCache.putAll(pendingMacroUpdates);
            if (macroHourlyCache.size() > 64) {
                long keepFromHour = maxHour - 2L;
                macroHourlyCache.keySet().removeIf(k -> k.hour() < keepFromHour);
            }
        }
        if (flushCoalesce) {
            coalesceMap.clear();
        }
    }

    private void persistAccounts(List<PersistTransfer> transfers, List<CurrencySpec> specs) throws SQLException {
        Map<AccountId, AccountDirty> dedupAccounts = new LinkedHashMap<>();
        long maxTs = System.currentTimeMillis();
        for (PersistTransfer pt : transfers) {
            for (var entry : pt.updatedRealAccounts().entrySet()) {
                AccountId acc = entry.getKey();
                AccountDirty dirty = entry.getValue();
                AccountDirty existing = dedupAccounts.get(acc);
                if (existing == null) {
                    dedupAccounts.put(acc, new AccountDirty(
                            dirty.balances, dirty.dirtyMask,
                            dirty.extraDirty != null ? dirty.extraDirty.clone() : null));
                } else {
                    existing.mergeFrom(dirty);
                }
            }
            if (pt.timestampMs() > maxTs) maxTs = pt.timestampMs();
        }
        if (dedupAccounts.isEmpty()) return;
        psUpsertAccount.clearBatch();
        try {
            boolean anyAccount = false;
            for (var entry : dedupAccounts.entrySet()) {
                AccountId acc = entry.getKey();
                AccountDirty dirty = entry.getValue();
                long mask = dirty.dirtyMask;
                while (mask != 0L) {
                    int c = Long.numberOfTrailingZeros(mask);
                    mask &= mask - 1L;
                    LedgerPersistenceCodec.bindAccountUpsert(psUpsertAccount, acc, specs.get(c).id().key(), dirty.balances[c], maxTs);
                    psUpsertAccount.addBatch();
                    anyAccount = true;
                }
                if (dirty.extraDirty != null) {
                    for (int i = 0; i < dirty.extraDirty.length; i++) {
                        if (dirty.extraDirty[i]) {
                            int c = 64 + i;
                            LedgerPersistenceCodec.bindAccountUpsert(psUpsertAccount, acc, specs.get(c).id().key(), dirty.balances[c], maxTs);
                            psUpsertAccount.addBatch();
                            anyAccount = true;
                        }
                    }
                }
            }
            if (anyAccount) psUpsertAccount.executeBatch();
        } finally {
            LedgerSchema.clearBatchQuietly(psUpsertAccount);
        }
    }

    private void persistIdempotency(List<PersistTransfer> transfers) throws SQLException {
        if (transfers.isEmpty()) return;
        psInsertIdempotency.clearBatch();
        try {
            boolean any = false;
            for (PersistTransfer pt : transfers) {
                if (!pt.transfer().coalesceAuditLog()) {
                    SqliteKeyCodec.bindUuid(psInsertIdempotency, 1, pt.transfer().txId());
                    psInsertIdempotency.setInt(2, LedgerPersistenceCodec.fingerprint(pt.transfer()));
                    SqliteKeyCodec.bindLongArray(psInsertIdempotency, 3, pt.receipt().postBalancesMinor());
                    psInsertIdempotency.setLong(4, pt.timestampMs());
                    psInsertIdempotency.addBatch();
                    any = true;
                }
            }
            if (any) psInsertIdempotency.executeBatch();
        } finally {
            LedgerSchema.clearBatchQuietly(psInsertIdempotency);
        }
    }

    private void persistAuditRows(
            List<PersistTransfer> transfers,
            List<CurrencySpec> specs,
            Map<CoalesceKey, CoalesceBucket> coalesceMap,
            boolean flushCoalesce
    ) throws SQLException {
        psInsertAudit.clearBatch();
        try {
            boolean anyAudit = false;
            for (PersistTransfer pt : transfers) {
                MultiLegTransfer tx = pt.transfer();
                if (tx.coalesceAuditLog()) continue;
                long[] posts = pt.receipt().postBalancesMinor();
                for (int i = 0; i < tx.legs().size(); i++) {
                    LedgerLeg leg = tx.legs().get(i);
                    LedgerPersistenceCodec.bindAuditRow(psInsertAudit, tx.txId(), pt.timestampMs(), tx.channel().ordinal(),
                            leg.account(), leg.currency().key(), leg.deltaMinor(), posts[i],
                            tx.actorUuid(), tx.note());
                    psInsertAudit.addBatch();
                    anyAudit = true;
                }
            }
            if (flushCoalesce && !coalesceMap.isEmpty()) {
                for (var entry : coalesceMap.entrySet()) {
                    CoalesceKey ck = entry.getKey();
                    CoalesceBucket b = entry.getValue();
                    if (b.deltaMinor == 0L) continue;
                    LedgerPersistenceCodec.bindAuditRow(psInsertAudit, b.lastTxId, b.lastTsMs, ck.channel().ordinal(),
                            ck.account(), specs.get(ck.currencyOrdinal()).id().key(), b.deltaMinor,
                            b.lastBalanceAfter, b.actorUuid, "coalesced:" + b.count);
                    psInsertAudit.addBatch();
                    anyAudit = true;
                }
            }
            if (anyAudit) psInsertAudit.executeBatch();
        } finally {
            LedgerSchema.clearBatchQuietly(psInsertAudit);
        }
    }

    private Map<MacroKey, BigInteger[]> persistMacroHourly(
            Map<MacroKey, BigInteger[]> macroAgg,
            Map<MacroKey, BigInteger[]> macroHourlyCache
    ) throws SQLException {
        Map<MacroKey, BigInteger[]> pending = new HashMap<>(macroAgg.size() * 2);
        psUpsertMacroHourly.clearBatch();
        try {
            for (var entry : macroAgg.entrySet()) {
                MacroKey k = entry.getKey();
                BigInteger[] delta = entry.getValue();
                BigInteger[] cur = macroHourlyCache.get(k);
                if (cur == null) {
                    BigInteger curM = BigInteger.ZERO;
                    BigInteger curS = BigInteger.ZERO;
                    BigInteger curP = BigInteger.ZERO;
                    psSelectMacroHourly.setString(1, k.currency());
                    psSelectMacroHourly.setLong(2, k.hour());
                    psSelectMacroHourly.setInt(3, k.channel());
                    try (var rs = psSelectMacroHourly.executeQuery()) {
                        if (rs.next()) {
                            curM = LedgerPersistenceCodec.parseBigInt(rs.getString(1));
                            curS = LedgerPersistenceCodec.parseBigInt(rs.getString(2));
                            curP = LedgerPersistenceCodec.parseBigInt(rs.getString(3));
                        }
                    }
                    cur = new BigInteger[]{curM, curS, curP};
                }
                BigInteger[] next = new BigInteger[]{
                        cur[0].add(delta[0]),
                        cur[1].add(delta[1]),
                        cur[2].add(delta[2])
                };
                pending.put(k, next);
                psUpsertMacroHourly.setString(1, k.currency());
                psUpsertMacroHourly.setLong(2, k.hour());
                psUpsertMacroHourly.setInt(3, k.channel());
                psUpsertMacroHourly.setString(4, next[0].toString());
                psUpsertMacroHourly.setString(5, next[1].toString());
                psUpsertMacroHourly.setString(6, next[2].toString());
                psUpsertMacroHourly.addBatch();
            }
            psUpsertMacroHourly.executeBatch();
        } finally {
            LedgerSchema.clearBatchQuietly(psUpsertMacroHourly);
        }
        return pending;
    }

    private void persistPlayerPrefs(List<PlayerPrefOp> prefs) throws SQLException {
        if (prefs.isEmpty()) return;
        psUpsertPlayerName.clearBatch();
        psUpsertPlayerPref.clearBatch();
        try {
            boolean anyName = false;
            boolean anyPref = false;
            for (PlayerPrefOp po : prefs) {
                if (po.payBlocked() == null) {
                    SqliteKeyCodec.bindUuid(psUpsertPlayerName, 1, po.uuid());
                    psUpsertPlayerName.setString(2, po.name());
                    psUpsertPlayerName.setLong(3, po.updatedAtMs());
                    psUpsertPlayerName.addBatch();
                    anyName = true;
                } else {
                    SqliteKeyCodec.bindUuid(psUpsertPlayerPref, 1, po.uuid());
                    psUpsertPlayerPref.setString(2, po.name());
                    psUpsertPlayerPref.setInt(3, po.payBlocked() ? 1 : 0);
                    psUpsertPlayerPref.setLong(4, po.updatedAtMs());
                    psUpsertPlayerPref.addBatch();
                    anyPref = true;
                }
            }
            if (anyName) psUpsertPlayerName.executeBatch();
            if (anyPref) psUpsertPlayerPref.executeBatch();
        } finally {
            LedgerSchema.clearBatchQuietly(psUpsertPlayerName);
            LedgerSchema.clearBatchQuietly(psUpsertPlayerPref);
        }
    }

    @Override
    public void close() {
        LedgerSchema.closeQuietly(psUpsertPlayerPref);
        LedgerSchema.closeQuietly(psUpsertPlayerName);
        LedgerSchema.closeQuietly(psUpsertMacroHourly);
        LedgerSchema.closeQuietly(psSelectMacroHourly);
        LedgerSchema.closeQuietly(psInsertAudit);
        LedgerSchema.closeQuietly(psInsertIdempotency);
        LedgerSchema.closeQuietly(psUpsertAccount);
    }
}
