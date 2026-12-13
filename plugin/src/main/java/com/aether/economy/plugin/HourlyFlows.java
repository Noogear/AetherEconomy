package com.aether.economy.plugin;

import com.aether.economy.ledger.MacroSnapshot.ChannelFlow;

/** Current UTC hour and the preceding 23 hours. Stale slots expire even when idle. */
final class HourlyFlows {
    private static final int HOURS = 24;
    private final long[] hours = new long[HOURS];
    private final long[] mint = new long[HOURS];
    private final long[] sink = new long[HOURS];
    private final long[] volume = new long[HOURS];

    synchronized void add(long hour, long minted, long sunk, long traded) {
        int i = Math.floorMod(hour, HOURS);
        if (hours[i] > hour) return;
        if (hours[i] != hour) {
            hours[i] = hour;
            mint[i] = sink[i] = volume[i] = 0;
        }
        mint[i] = sum(mint[i], minted);
        sink[i] = sum(sink[i], sunk);
        volume[i] = sum(volume[i], traded);
    }

    synchronized ChannelFlow snapshot(long now) {
        long m = 0, s = 0, v = 0;
        for (int i = 0; i < HOURS; i++) {
            if (hours[i] <= now && hours[i] > now - HOURS) {
                m = sum(m, mint[i]);
                s = sum(s, sink[i]);
                v = sum(v, volume[i]);
            }
        }
        return new ChannelFlow(m, s, v);
    }

    private static long sum(long a, long b) {
        return a > Long.MAX_VALUE - b ? Long.MAX_VALUE : a + b;
    }
}
