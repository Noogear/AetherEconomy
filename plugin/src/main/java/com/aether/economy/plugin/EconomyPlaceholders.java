package com.aether.economy.plugin;

import com.aether.common.format.NumberFormatConfig;
import com.aether.common.format.NumberFormatter;
import com.aether.economy.MoneyMath128;
import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyReports;
import com.aether.economy.ledger.MacroSnapshot;
import com.aether.hook.placeholder.AetherPlaceholders;
import com.aether.text.placeholder.registry.CachePolicy;
import org.jetbrains.annotations.Nullable;

import java.util.Locale;

/**
 * Exports all 7 AetherEconomy PlaceholderAPI placeholders via {@link AetherPlaceholders}:
 * balance, balance_formatted, balance_short, top_name, top_value, m2, inflation_24h.
 */
final class EconomyPlaceholders {
    private static final NumberFormatter GROUPED = NumberFormatter.of(NumberFormatConfig.DEFAULT);
    private static final NumberFormatter COMPACT = NumberFormatter.of(NumberFormatConfig.ZH_CN);

    private EconomyPlaceholders() {}

    static @Nullable AutoCloseable register(AetherEconomyPlugin plugin, SqliteLedger ledger, SqliteEconomyReports reports) {
        var expansion = AetherPlaceholders.register(plugin, "aethereco", true);
        expansion.module("", "AetherEconomy")
                .pattern("balance_formatted_{currency}", CachePolicy.none(), (ctx, args) -> {
                    if (ctx.player() == null) return "0";
                    String suffix = args.stringAt(0);
                    return ledger.currencies().find(suffix)
                            .map(c -> c.symbol() + GROUPED.formatMinor(ledger.balanceMinor(AccountId.player(ctx.player().getUniqueId()), c.id()), c.scale()))
                            .orElse("0");
                })
                .pattern("balance_short_{currency}", CachePolicy.none(), (ctx, args) -> {
                    if (ctx.player() == null) return "0";
                    String suffix = args.stringAt(0);
                    return ledger.currencies().find(suffix)
                            .map(c -> c.symbol() + COMPACT.formatMinor(ledger.balanceMinor(AccountId.player(ctx.player().getUniqueId()), c.id()), c.scale()))
                            .orElse("0");
                })
                .pattern("balance_{currency}", CachePolicy.none(), (ctx, args) -> {
                    if (ctx.player() == null) return "0";
                    String suffix = args.stringAt(0);
                    return ledger.currencies().find(suffix)
                            .map(c -> MoneyMath128.formatMinor(ledger.balanceMinor(AccountId.player(ctx.player().getUniqueId()), c.id()), c.scale()))
                            .orElse("0");
                })
                .pattern("top_name_{currency_rank}", CachePolicy.global(5_000L), (_, args) -> {
                    String suffix = args.stringAt(0);
                    int sep = suffix.lastIndexOf('_');
                    if (sep <= 0 || sep >= suffix.length() - 1) return "-";
                    String curKey = suffix.substring(0, sep);
                    int rank = parsePositiveInt(suffix.substring(sep + 1));
                    if (rank <= 0) return "-";
                    CurrencySpec spec = ledger.currencies().find(curKey).orElse(null);
                    if (spec == null) return "-";
                    EconomyReports.Balance top = reports.topCached(spec.id(), rank);
                    return top != null && top.playerName() != null ? top.playerName() : "-";
                })
                .pattern("top_value_{currency_rank}", CachePolicy.global(5_000L), (_, args) -> {
                    String suffix = args.stringAt(0);
                    int sep = suffix.lastIndexOf('_');
                    if (sep <= 0 || sep >= suffix.length() - 1) return "0";
                    String curKey = suffix.substring(0, sep);
                    int rank = parsePositiveInt(suffix.substring(sep + 1));
                    if (rank <= 0) return "0";
                    CurrencySpec spec = ledger.currencies().find(curKey).orElse(null);
                    if (spec == null) return "0";
                    EconomyReports.Balance top = reports.topCached(spec.id(), rank);
                    return top != null ? spec.symbol() + GROUPED.formatMinor(top.minor(), spec.scale()) : "0";
                })
                .pattern("m2_{currency}", CachePolicy.global(5_000L), (_, args) -> ledger.currencies().find(args.stringAt(0))
                        .map(c -> c.symbol() + COMPACT.formatMinor(ledger.macroSnapshot(c.id()).circulatingSupplyMinor(), c.scale()))
                        .orElse("0"))
                .pattern("inflation_24h_{currency}", CachePolicy.global(5_000L), (_, args) -> ledger.currencies().find(args.stringAt(0))
                        .map(c -> {
                            MacroSnapshot snap = ledger.macroSnapshot(c.id());
                            long supply = snap.circulatingSupplyMinor();
                            long netMint = snap.totalMint24hMinor() - snap.totalSink24hMinor();
                            if (supply <= 0L) return "0.00%";
                            double pct = (netMint * 100.0) / supply;
                            return String.format(Locale.ROOT, "%+.2f%%", pct);
                        })
                        .orElse("0.00%"))
                .register();
        return () -> AetherPlaceholders.runtime(plugin).hub().unregisterOwner(plugin);
    }

    private static int parsePositiveInt(String text) {
        try {
            return Integer.parseInt(text);
        } catch (NumberFormatException ex) {
            return -1;
        }
    }
}
