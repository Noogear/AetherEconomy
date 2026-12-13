package com.aether.economy.plugin;

import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.AccountType;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.LedgerWork;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.ledger.TransferReceipt;
import com.aether.economy.ledger.TxChannel;
import org.jetbrains.annotations.Nullable;

import java.math.BigInteger;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Package-private state carriers, WAL write operation models, and JDBC parameter binding helpers
 * shared across {@link SqliteLedger}, {@link SqliteWalWriter}, and {@link LedgerQueryHelper}.
 */
final class LedgerPersistenceCodec {

    private LedgerPersistenceCodec() {}

    static final class AccountState {
        final long[] balances;
        int pendingWrites;
        long persistedMask;
        boolean @Nullable [] extraPersisted;

        AccountState(long[] balances, long persistedMask, boolean @Nullable [] extraPersisted) {
            this.balances = balances;
            this.persistedMask = persistedMask;
            this.extraPersisted = extraPersisted;
        }

        boolean isPersisted(int ordinal) {
            if (ordinal < 64) return (persistedMask & (1L << ordinal)) != 0L;
            return extraPersisted != null && extraPersisted[ordinal - 64];
        }

        void markPersisted(int ordinal) {
            if (ordinal < 64) {
                persistedMask |= (1L << ordinal);
            } else {
                if (extraPersisted == null) {
                    extraPersisted = new boolean[balances.length - 64];
                }
                extraPersisted[ordinal - 64] = true;
            }
        }
    }

    static final class AccountDirty {
        long[] balances;
        long dirtyMask;
        boolean @Nullable [] extraDirty;

        AccountDirty(long[] balances, long dirtyMask, boolean @Nullable [] extraDirty) {
            this.balances = balances;
            this.dirtyMask = dirtyMask;
            this.extraDirty = extraDirty;
        }

        void mergeFrom(AccountDirty newer) {
            this.balances = newer.balances;
            this.dirtyMask |= newer.dirtyMask;
            if (newer.extraDirty != null) {
                if (this.extraDirty == null) {
                    this.extraDirty = newer.extraDirty.clone();
                } else {
                    for (int i = 0; i < newer.extraDirty.length; i++) {
                        this.extraDirty[i] |= newer.extraDirty[i];
                    }
                }
            }
        }
    }

    record CachedTx(int fingerprint, TransferReceipt receipt) {}

    record MacroKey(String currency, long hour, int channel) {}

    sealed interface WriteOp permits PersistTransfer, TransactOp, FlushOp, PlayerPrefOp {}

    record PersistTransfer(
            MultiLegTransfer transfer,
            long timestampMs,
            Map<AccountId, AccountDirty> updatedRealAccounts,
            long[] mintByCurrency,
            long[] sinkByCurrency,
            long[] p2pByCurrency,
            @Nullable CompletableFuture<TransferReceipt> durableFuture,
            TransferReceipt receipt
    ) implements WriteOp {}

    record TransactOp<T>(LedgerWork<T> work, CompletableFuture<T> future) implements WriteOp {}

    record FlushOp(CompletableFuture<Void> done) implements WriteOp {}

    record PlayerPrefOp(UUID uuid, String name, @Nullable Boolean payBlocked, long updatedAtMs) implements WriteOp {}

    record CoalesceKey(AccountId account, int currencyOrdinal, TxChannel channel) {}

    static final class CoalesceBucket {
        long deltaMinor;
        long lastBalanceAfter;
        long lastTsMs;
        int count;
        UUID lastTxId;
        @Nullable UUID actorUuid;
    }

    static boolean isRealAccount(AccountType type) {
        return type == AccountType.PLAYER || type == AccountType.ISLAND || type == AccountType.ESCROW;
    }

    static int fingerprint(MultiLegTransfer tx) {
        int h = tx.channel().ordinal() * 31 + tx.sourcePlugin().hashCode();
        for (LedgerLeg leg : tx.legs()) {
            h = h * 31 + leg.account().hashCode();
            h = h * 31 + leg.currency().ordinal();
            h = h * 31 + Long.hashCode(leg.deltaMinor());
        }
        return h;
    }

    static void bindAccountUpsert(PreparedStatement ps, AccountId acc, String currencyKey,
                                  long balanceMinor, long updatedAtMs) throws SQLException {
        ps.setInt(1, acc.type().ordinal());
        SqliteKeyCodec.bindOwnerKey(ps, 2, acc.ownerKey());
        ps.setString(3, currencyKey);
        ps.setLong(4, balanceMinor);
        ps.setLong(5, updatedAtMs);
    }

    static void bindAuditRow(PreparedStatement ps, UUID txId, long tsMs, int channel,
                             AccountId account, String currencyKey, long delta, long post,
                             @Nullable UUID actorUuid, @Nullable String note) throws SQLException {
        SqliteKeyCodec.bindUuid(ps, 1, txId);
        ps.setLong(2, tsMs);
        ps.setInt(3, channel);
        ps.setInt(4, account.type().ordinal());
        SqliteKeyCodec.bindOwnerKey(ps, 5, account.ownerKey());
        ps.setString(6, currencyKey);
        ps.setLong(7, delta);
        ps.setLong(8, post);
        SqliteKeyCodec.bindNullableUuid(ps, 9, actorUuid);
        if (note != null) ps.setString(10, note);
        else ps.setNull(10, Types.VARCHAR);
    }

    static long saturatingAdd(long a, long b) {
        long r = a + b;
        return ((a ^ r) & (b ^ r)) < 0 ? Long.MAX_VALUE : r;
    }

    static BigInteger parseBigInt(@Nullable String text) {
        if (text == null || text.isBlank()) return BigInteger.ZERO;
        try {
            return new BigInteger(text.trim());
        } catch (NumberFormatException ex) {
            return BigInteger.ZERO;
        }
    }

    static long clampedLong(@Nullable String text) {
        BigInteger bi = parseBigInt(text);
        if (bi.compareTo(BigInteger.valueOf(Long.MAX_VALUE)) >= 0) return Long.MAX_VALUE;
        if (bi.compareTo(BigInteger.valueOf(Long.MIN_VALUE)) <= 0) return Long.MIN_VALUE;
        return bi.longValue();
    }
}
