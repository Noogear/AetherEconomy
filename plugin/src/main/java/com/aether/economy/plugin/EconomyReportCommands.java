package com.aether.economy.plugin;

import com.aether.config.paper.MessageBundle;
import com.aether.economy.MoneyMath128;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyReports;
import com.aether.economy.ledger.TxChannel;
import com.aether.text.TagArgs;
import net.kyori.adventure.text.Component;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CompletionStage;

final class EconomyReportCommands {
    private static final DateTimeFormatter TS_FMT = DateTimeFormatter.ofPattern("MM-dd HH:mm:ss").withZone(ZoneId.systemDefault());

    private EconomyReportCommands() {}

    static CompletionStage<List<Component>> balances(EconomyReports reports, CurrencySpec currency, int page,
                                                     MessageBundle messages, Locale locale) {
        return reports.leaderboard(currency.id(), page).thenApply(entries -> {
            var lines = new ArrayList<Component>(entries.size() + 2);
            lines.add(messages.render(locale, "reports.baltop.header", TagArgs.of(
                    "currency", currency.displayName(), "page", page)));
            if (entries.isEmpty()) {
                lines.add(messages.render(locale, "reports.baltop.empty"));
                return lines;
            }
            int place = (page - 1) * 10;
            for (var balance : entries) {
                String name = balance.playerName() != null && !balance.playerName().isBlank()
                        ? balance.playerName() : balance.player().toString().substring(0, 8);
                String formatted = currency.symbol() + MoneyMath128.formatMinor(balance.minor(), currency.scale());
                lines.add(messages.render(locale, "reports.baltop.entry", TagArgs.of(
                        "rank", ++place, "player", name, "balance", formatted)));
            }
            return lines;
        });
    }

    static CompletionStage<List<Component>> macro(EconomyReports reports, CurrencySpec currency, int hours,
                                                  MessageBundle messages, Locale locale) {
        return reports.snapshot(currency.id(), Instant.now().minus(Duration.ofHours(hours))).thenApply(snapshot -> {
            var lines = new ArrayList<Component>(snapshot.channels().size() + 4);
            BigInteger totalFaucet = BigInteger.ZERO;
            BigInteger totalSink = BigInteger.ZERO;
            BigInteger totalP2p = BigInteger.ZERO;
            for (var flow : snapshot.channels().values()) {
                totalFaucet = totalFaucet.add(flow.faucet());
                totalSink = totalSink.add(flow.sink());
                totalP2p = totalP2p.add(flow.p2p());
            }
            Component ratio = totalSink.signum() == 0
                    ? messages.render(locale, totalFaucet.signum() == 0
                            ? "reports.macro.ratio-balanced"
                            : "reports.macro.ratio-faucet-only")
                    : Component.text(String.format(Locale.ROOT, "%.2f", totalFaucet.doubleValue() / totalSink.doubleValue()));
            lines.add(messages.render(locale, "reports.macro.header", TagArgs.of(
                    "currency", currency.displayName(), "hours", hours)));
            lines.add(messages.render(locale, "reports.macro.supply", TagArgs.of(
                    "supply", display(currency, snapshot.supply()), "ratio", ratio)));
            lines.add(messages.render(locale, "reports.macro.totals", TagArgs.of(
                    "faucet", display(currency, totalFaucet),
                    "sink", display(currency, totalSink),
                    "p2p", display(currency, totalP2p))));
            for (var entry : snapshot.channels().entrySet()) {
                TxChannel ch = entry.getKey();
                var flow = entry.getValue();
                lines.add(messages.render(locale, "reports.macro.channel", TagArgs.of(
                        "channel", ch.name(),
                        "faucet", display(currency, flow.faucet()),
                        "sink", display(currency, flow.sink()),
                        "p2p", display(currency, flow.p2p()))));
            }
            return lines;
        });
    }

    static CompletionStage<List<Component>> history(EconomyReports reports, SqliteLedger ledger, UUID playerUuid,
                                                    String playerName, int page, MessageBundle messages, Locale locale) {
        return reports.playerHistory(playerUuid, page, 10).thenApply(entries -> {
            var lines = new ArrayList<Component>(entries.size() + 2);
            lines.add(messages.render(locale, "reports.history.header", TagArgs.of(
                    "player", playerName, "page", page)));
            if (entries.isEmpty()) {
                lines.add(messages.render(locale, "reports.history.empty"));
                return lines;
            }
            for (var e : entries) {
                CurrencySpec spec = ledger.currencies().require(e.currency());
                String ts = TS_FMT.format(Instant.ofEpochMilli(e.timestampMs()));
                String deltaText = spec.symbol() + MoneyMath128.formatMinor(e.deltaMinor(), spec.scale());
                Component delta = messages.render(locale,
                        e.deltaMinor() >= 0 ? "reports.history.delta-positive" : "reports.history.delta-negative",
                        TagArgs.of("delta", deltaText));
                String balanceAfter = spec.symbol() + MoneyMath128.formatMinor(e.balanceAfterMinor(), spec.scale());
                if (e.note() != null && !e.note().isBlank()) {
                    lines.add(messages.render(locale, "reports.history.entry-note", TagArgs.of(
                            "timestamp", ts,
                            "channel", e.channel().name(),
                            "delta", delta,
                            "balance", balanceAfter,
                            "note", e.note())));
                } else {
                    lines.add(messages.render(locale, "reports.history.entry", TagArgs.of(
                            "timestamp", ts,
                            "channel", e.channel().name(),
                            "delta", delta,
                            "balance", balanceAfter)));
                }
            }
            return lines;
        });
    }

    static String display(CurrencySpec currency, BigInteger minor) {
        return currency.symbol() + new BigDecimal(minor, currency.scale()).toPlainString();
    }
}
