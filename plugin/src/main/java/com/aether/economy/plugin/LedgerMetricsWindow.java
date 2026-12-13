package com.aether.economy.plugin;

import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.MacroSnapshot;
import com.aether.economy.ledger.TxChannel;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.EnumMap;

/**
 * O(1) exact circulating supply (M2) and 24-hour rolling hourly flow window per currency and channel.
 */
final class LedgerMetricsWindow {

    static final long MILLIS_PER_HOUR = 3_600_000L;

    private final ExactSupplyCounter[] circulatingSupply;
    private final HourlyFlows[][] flows;

    LedgerMetricsWindow(int currencyCount) {
        int chanCount = TxChannel.values().length;
        this.circulatingSupply = new ExactSupplyCounter[currencyCount];
        this.flows = new HourlyFlows[currencyCount][chanCount];
        for (int c = 0; c < currencyCount; c++) {
            circulatingSupply[c] = new ExactSupplyCounter();
            Arrays.setAll(flows[c], _ -> new HourlyFlows());
        }
    }

    void setExactSupply(int currencyOrdinal, BigInteger exact) {
        circulatingSupply[currencyOrdinal].setExact(exact);
    }

    void addSupplyDelta(int currencyOrdinal, long delta) {
        circulatingSupply[currencyOrdinal].add(delta);
    }

    BigInteger exactCirculatingSupply(int currencyOrdinal) {
        return circulatingSupply[currencyOrdinal].toBigInteger();
    }

    void addFlow(int currencyOrdinal, int channelOrdinal, long hour, long minted, long sunk, long traded) {
        flows[currencyOrdinal][channelOrdinal].add(hour, minted, sunk, traded);
    }

    void recordFlows(long timestampMs, int channelOrdinal, long[] mintByCurrency, long[] sinkByCurrency, long[] p2pByCurrency) {
        long hour = timestampMs / MILLIS_PER_HOUR;
        for (int i = 0; i < flows.length; i++) {
            long m = mintByCurrency[i];
            long s = sinkByCurrency[i];
            long v = p2pByCurrency[i];
            if ((m | s | v) != 0L) {
                flows[i][channelOrdinal].add(hour, m, s, v);
            }
        }
    }

    MacroSnapshot macroSnapshot(CurrencyId currencyId) {
        return macroSnapshotAtHour(currencyId, System.currentTimeMillis() / MILLIS_PER_HOUR);
    }

    MacroSnapshot macroSnapshotAtHour(CurrencyId currencyId, long hour) {
        int c = currencyId.ordinal();
        long mintTotal = 0L;
        long sinkTotal = 0L;
        long p2pTotal = 0L;
        TxChannel[] allChannels = TxChannel.values();
        EnumMap<TxChannel, MacroSnapshot.ChannelFlow> byChan = new EnumMap<>(TxChannel.class);
        for (int i = 0; i < allChannels.length; i++) {
            var flow = flows[c][i].snapshot(hour);
            long m = flow.mintMinor();
            long s = flow.sinkMinor();
            long p = flow.p2pMinor();
            if (m != 0L || s != 0L || p != 0L) {
                mintTotal = LedgerPersistenceCodec.saturatingAdd(mintTotal, m);
                sinkTotal = LedgerPersistenceCodec.saturatingAdd(sinkTotal, s);
                p2pTotal = LedgerPersistenceCodec.saturatingAdd(p2pTotal, p);
                byChan.put(allChannels[i], flow);
            }
        }
        return new MacroSnapshot(currencyId, circulatingSupply[c].toClampedLong(), mintTotal, sinkTotal, p2pTotal, byChan);
    }
}
