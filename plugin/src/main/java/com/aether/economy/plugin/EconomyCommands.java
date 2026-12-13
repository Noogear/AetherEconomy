package com.aether.economy.plugin;

import com.aether.command.AetherCommands;
import com.aether.command.annotation.Arg;
import com.aether.command.annotation.Command;
import com.aether.command.annotation.Perm;
import com.aether.command.annotation.PlayerOnly;
import com.aether.command.annotation.Sub;
import com.aether.command.argument.SuggestionSource;
import com.aether.common.MoneyParser;
import com.aether.config.paper.MessageBundle;
import com.aether.dialog.DeclarativeDialogHost;
import com.aether.economy.MoneyMath128;
import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyReports;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.ledger.TransferReceipt;
import com.aether.economy.ledger.TxChannel;
import com.aether.text.TagArgs;
import net.kyori.adventure.text.minimessage.tag.resolver.TagResolver;
import org.bukkit.OfflinePlayer;
import org.bukkit.command.CommandSender;
import org.bukkit.entity.Player;
import org.jetbrains.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.function.LongSupplier;

/**
 * Declarative {@link AetherCommands} facade for {@code /money}, {@code /pay}, {@code /baltop}, and {@code /eco}.
 */
final class EconomyCommands {
    private static final String OWNER = "aethereconomy";

    private final AetherEconomyPlugin plugin;
    private final SqliteLedger ledger;
    private final EconomyReports reports;
    private final LongSupplier payConfirmThresholdMinor;
    private final DeclarativeDialogHost dialogs;
    private final MessageBundle messages;

    EconomyCommands(AetherEconomyPlugin plugin, SqliteLedger ledger, EconomyReports reports, LongSupplier payConfirmThresholdMinor,
                    DeclarativeDialogHost dialogs, MessageBundle messages) {
        this.plugin = plugin;
        this.ledger = ledger;
        this.reports = reports;
        this.payConfirmThresholdMinor = payConfirmThresholdMinor;
        this.dialogs = dialogs;
        this.messages = messages;
    }

    AetherCommands register() {
        AetherCommands commands = AetherCommands.create(plugin);
        commands.registerSuggester(OWNER, "currencies", SuggestionSource.strings(_ ->
                ledger.currencies().all().stream().map(c -> c.id().key()).toList()));
        commands.registerSuggester(OWNER, "online-players", SuggestionSource.strings(_ ->
                plugin.getServer().getOnlinePlayers().stream().map(Player::getName).toList()));
        commands.registerSuggester(OWNER, "money-arg1", SuggestionSource.strings(ctx -> {
            List<String> out = new ArrayList<>();
            for (CurrencySpec spec : ledger.currencies().all()) {
                out.add(spec.id().key());
            }
            if (ctx.sender().hasPermission("aethereco.balance.others")) {
                for (Player online : plugin.getServer().getOnlinePlayers()) {
                    out.add(online.getName());
                }
            }
            return out;
        }));
        commands.register(OWNER, new MoneyCommand());
        commands.register(OWNER, new PayCommand());
        commands.register(OWNER, new BaltopCommand());
        commands.register(OWNER, new EcoAdminCommand());
        commands.attachToLifecycle();
        return commands;
    }

    @Command(name = "money", desc = "Check player balance")
    public final class MoneyCommand {
        @Sub("")
        public void balance(
                CommandSender sender,
                @Arg(value = "arg1", optional = true, suggest = "money-arg1") @Nullable String arg1,
                @Arg(value = "currency", optional = true, suggest = "currencies") @Nullable String currency
        ) {
            if (arg1 == null || arg1.isBlank()) {
                show(sender, null, null);
                return;
            }
            if (currency == null || currency.isBlank()) {
                if (ledger.currencies().find(arg1).isPresent() && sender instanceof Player) {
                    show(sender, null, arg1);
                    return;
                }
                if (!sender.hasPermission("aethereco.balance.others")) {
                    error(sender, "commands.money.no-permission-others");
                    return;
                }
                show(sender, arg1, null);
                return;
            }
            if (!sender.hasPermission("aethereco.balance.others")) {
                error(sender, "commands.money.no-permission-others");
                return;
            }
            show(sender, arg1, currency);
        }
    }

    @Command(name = "pay", permission = "aethereco.pay", desc = "Transfer currency to another player")
    @Perm("aethereco.pay")
    @PlayerOnly
    public final class PayCommand {
        @Sub("toggle")
        public void toggle(Player self) {
            boolean blocked = ledger.togglePayBlocked(self.getUniqueId(), self.getName());
            messages.send(self, blocked ? "commands.pay.toggle-enabled" : "commands.pay.toggle-disabled");
        }

        @Sub("")
        public void transfer(
                Player sender,
                @Arg(value = "player", suggest = "online-players") String target,
                @Arg(value = "payment", greedy = true) String rawPayment
        ) {
            String[] payment = rawPayment.strip().split("\\s+", 3);
            if (payment.length == 0 || payment.length > 2) {
                error(sender, "commands.pay.usage");
                return;
            }
            pay(sender, target, payment[0], payment.length == 2 ? payment[1] : null);
        }
    }

    @Command(name = "baltop", desc = "View currency balance leaderboard")
    public final class BaltopCommand {
        @Sub("")
        public void top(
                CommandSender sender,
                @Arg(value = "arg1", optional = true, suggest = "currencies") @Nullable String arg1,
                @Arg(value = "page", optional = true, min = 1, max = 1000) @Nullable Integer page
        ) {
            if (arg1 == null || arg1.isBlank()) {
                report(sender, null, 1, false);
                return;
            }
            if (page == null) {
                Integer pageNum = tryInt(arg1);
                if (pageNum != null) {
                    report(sender, null, Math.max(1, pageNum), false);
                    return;
                }
                report(sender, arg1, 1, false);
                return;
            }
            report(sender, arg1, page, false);
        }
    }

    @Command(name = "eco", permission = "aethereco.admin", desc = "Economy administration", autoHelp = true)
    @Perm("aethereco.admin")
    public final class EcoAdminCommand {
        @Sub("give")
        public void give(
                CommandSender sender,
                @Arg(value = "player", suggest = "online-players") String player,
                @Arg(value = "rest", greedy = true) String rest
        ) {
            dispatchAdjust(sender, "give", player, rest);
        }

        @Sub("take")
        public void take(
                CommandSender sender,
                @Arg(value = "player", suggest = "online-players") String player,
                @Arg(value = "rest", greedy = true) String rest
        ) {
            dispatchAdjust(sender, "take", player, rest);
        }

        @Sub("set")
        public void set(
                CommandSender sender,
                @Arg(value = "player", suggest = "online-players") String player,
                @Arg(value = "rest", greedy = true) String rest
        ) {
            dispatchAdjust(sender, "set", player, rest);
        }

        @Sub("reset")
        public void reset(
                CommandSender sender,
                @Arg(value = "player", suggest = "online-players") String player,
                @Arg(value = "currency", optional = true, suggest = "currencies") @Nullable String currency
        ) {
            resetBalance(sender, player, currency);
        }

        @Sub("log")
        public void log(
                CommandSender sender,
                @Arg(value = "player", suggest = "online-players") String player,
                @Arg(value = "page", optional = true, min = 1, max = 500) @Nullable Integer page
        ) {
            showHistory(sender, player, page == null ? 1 : page);
        }

        @Sub("macro")
        public void macro(
                CommandSender sender,
                @Arg(value = "currency", optional = true, suggest = "currencies") @Nullable String currency,
                @Arg(value = "hours", optional = true, min = 1, max = 168) @Nullable Integer hours
        ) {
            report(sender, currency, hours == null ? 24 : hours, true);
        }

        private void dispatchAdjust(CommandSender sender, String action, String player, String rest) {
            String[] parts = rest.strip().split("\\s+", 3);
            if (parts.length == 0 || parts.length > 2) {
                error(sender, "commands.eco.usage", TagArgs.of("action", action));
                return;
            }
            adjust(sender, action, player, parts[0], parts.length == 2 ? parts[1] : null);
        }
    }

    private int show(CommandSender sender, @Nullable String target, @Nullable String key) {
        OfflinePlayer player = target == null && sender instanceof Player self ? self : findPlayer(target);
        if (player == null) return error(sender, "commands.money.specify-player");
        try {
            var currencies = key == null ? ledger.currencies().all() : List.of(ledger.currencies().require(key));
            var account = AccountId.player(player.getUniqueId());
            for (var currency : currencies) {
                messages.send(sender, "commands.money.balance", TagArgs.of(
                        "currency", currency.displayName(),
                        "balance", display(currency, ledger.balanceMinor(account, currency.id()))));
            }
            return 1;
        } catch (IllegalArgumentException e) {
            return error(sender, "commands.common.unknown-currency");
        }
    }

    private int pay(Player sender, String target, String rawAmount, @Nullable String key) {
        OfflinePlayer recipient = findPlayer(target);
        if (recipient == null) return error(sender, "commands.common.player-not-found");
        UUID actor = sender.getUniqueId();
        UUID targetId = recipient.getUniqueId();
        if (actor.equals(targetId)) return error(sender, "commands.pay.self-transfer");
        if (ledger.isPayBlocked(targetId)) return error(sender, "commands.pay.recipient-blocked");
        CurrencySpec currency;
        try {
            currency = currency(key);
        } catch (IllegalArgumentException e) {
            return error(sender, "commands.common.unknown-currency");
        }
        if (!currency.payable()) return error(sender, "commands.pay.currency-not-payable");
        var source = AccountId.player(actor);
        long balance = ledger.balanceMinor(source, currency.id());
        MoneyParser.Result parsed = MoneyParser.parse(rawAmount, currency.scale(), balance, 1L, currency.maxBalanceMinor());
        if (!parsed.valid()) {
            return error(sender, "commands.pay.invalid-amount", TagArgs.of("error", parsed.error()));
        }
        long amount = parsed.amount();
        long tax = MoneyMath128.multiplyPpm(amount, currency.payTaxPpm(), MoneyMath128.Rounding.CEIL);
        if (tax >= amount) return error(sender, "commands.pay.net-too-small");

        String recipientName = recipient.getName() != null ? recipient.getName() : target;
        String netDisplay = display(currency, amount - tax);
        String taxDisplay = display(currency, tax);
        Runnable executePay = () -> {
            var legs = new ArrayList<LedgerLeg>(3);
            legs.add(leg(source, currency, -amount));
            legs.add(leg(AccountId.player(targetId), currency, amount - tax));
            if (tax > 0L) legs.add(leg(AccountId.taxSink("player_pay"), currency, tax));
            TransferReceipt receipt = ledger.executeAtomic(new MultiLegTransfer(
                    UUID.randomUUID(), TxChannel.PLAYER_PAY, plugin.getName(), actor, legs, false,
                    "pay->" + recipientName));
            if (!receipt.success()) {
                messages.send(sender, "commands.pay.failed", TagArgs.of("error", receipt.error()));
                return;
            }
            if (tax > 0L) {
                messages.send(sender, "commands.pay.sent-taxed", TagArgs.of(
                        "recipient", recipientName, "net", netDisplay, "tax", taxDisplay));
            } else {
                messages.send(sender, "commands.pay.sent", TagArgs.of(
                        "recipient", recipientName, "net", netDisplay));
            }
            Player onlineTarget = plugin.getServer().getPlayer(targetId);
            if (onlineTarget != null && onlineTarget.isOnline() && plugin.isEnabled()) {
                onlineTarget.getScheduler().run(plugin, _ -> messages.send(
                        onlineTarget, "commands.pay.received",
                        TagArgs.of("sender", sender.getName(), "net", netDisplay)), null);
            }
        };

        long threshold = Math.max(0L, payConfirmThresholdMinor.getAsLong());
        if (threshold > 0L && amount >= threshold) {
            if (!dialogs.open(sender, "transfer_confirm", Map.of(
                    "recipient", recipientName,
                    "amount", display(currency, amount), "net", netDisplay,
                    "confirm", executePay))) {
                messages.send(sender, "dialogs.transfer.open-failed");
                return 0;
            }
            return 1;
        }
        executePay.run();
        return 1;
    }

    private int adjust(CommandSender sender, String action, String target, String rawAmount, @Nullable String key) {
        OfflinePlayer player = findPlayer(target);
        if (player == null) return error(sender, "commands.common.player-not-found");
        CurrencySpec currency;
        try {
            currency = currency(key);
        } catch (IllegalArgumentException e) {
            return error(sender, "commands.common.unknown-currency");
        }
        var wallet = AccountId.player(player.getUniqueId());
        long current = ledger.balanceMinor(wallet, currency.id());
        long minAllowed = action.equals("set") ? 0L : 1L;
        MoneyParser.Result parsed = MoneyParser.parse(rawAmount, currency.scale(), current, minAllowed, currency.maxBalanceMinor());
        if (!parsed.valid()) {
            return error(sender, "commands.eco.invalid-amount", TagArgs.of("error", parsed.error()));
        }
        long amount = parsed.amount();
        long delta = switch (action) {
            case "give" -> amount;
            case "take" -> -amount;
            case "set" -> amount - current;
            default -> 0L;
        };
        if (delta == 0L) {
            messages.send(sender, "commands.eco.no-change");
            return 1;
        }
        List<LedgerLeg> legs = delta > 0L
                ? List.of(leg(AccountId.systemMint("admin"), currency, -delta), leg(wallet, currency, delta))
                : List.of(leg(wallet, currency, delta), leg(AccountId.taxSink("admin"), currency, -delta));
        UUID actor = sender instanceof Player admin ? admin.getUniqueId() : null;
        TransferReceipt receipt = ledger.executeAtomic(new MultiLegTransfer(
                UUID.randomUUID(), TxChannel.ADMIN, plugin.getName(), actor, legs, false, action + " by " + sender.getName()));
        if (!receipt.success()) {
            return error(sender, "commands.eco.adjust-failed", TagArgs.of("error", receipt.error()));
        }
        messages.send(sender, "commands.eco.adjust-success", TagArgs.of(
                "player", player.getName() != null ? player.getName() : target,
                "balance", display(currency, ledger.balanceMinor(wallet, currency.id()))));
        return 1;
    }

    private int resetBalance(CommandSender sender, String target, @Nullable String key) {
        OfflinePlayer player = findPlayer(target);
        if (player == null) return error(sender, "commands.common.player-not-found");
        CurrencySpec currency;
        try {
            currency = currency(key);
        } catch (IllegalArgumentException e) {
            return error(sender, "commands.common.unknown-currency");
        }
        var wallet = AccountId.player(player.getUniqueId());
        long current = ledger.balanceMinor(wallet, currency.id());
        long delta = currency.defaultBalanceMinor() - current;
        if (delta == 0L) {
            messages.send(sender, "commands.eco.already-default");
            return 1;
        }
        List<LedgerLeg> legs = delta > 0L
                ? List.of(leg(AccountId.systemMint("admin_reset"), currency, -delta), leg(wallet, currency, delta))
                : List.of(leg(wallet, currency, delta), leg(AccountId.taxSink("admin_reset"), currency, -delta));
        UUID actor = sender instanceof Player admin ? admin.getUniqueId() : null;
        TransferReceipt receipt = ledger.executeAtomic(new MultiLegTransfer(
                UUID.randomUUID(), TxChannel.ADMIN, plugin.getName(), actor, legs, false, "reset by " + sender.getName()));
        if (!receipt.success()) {
            return error(sender, "commands.eco.reset-failed", TagArgs.of("error", receipt.error()));
        }
        messages.send(sender, "commands.eco.reset-success", TagArgs.of(
                "player", player.getName() != null ? player.getName() : target,
                "currency", currency.displayName(),
                "balance", display(currency, currency.defaultBalanceMinor())));
        return 1;
    }

    private int showHistory(CommandSender sender, String target, int page) {
        OfflinePlayer player = findPlayer(target);
        if (player == null) return error(sender, "commands.common.player-not-found");
        String name = player.getName() != null ? player.getName() : target;
        Locale locale = localeOf(sender);
        EconomyReportCommands.history(reports, ledger, player.getUniqueId(), name, page, messages, locale)
                .whenComplete((lines, err) -> {
                    if (!plugin.isEnabled()) return;
                    Runnable deliver = () -> {
                        if (err == null) lines.forEach(sender::sendMessage);
                        else messages.send(sender, "commands.eco.log-failed");
                    };
                    if (sender instanceof Player p) p.getScheduler().run(plugin, _ -> deliver.run(), null);
                    else plugin.getServer().getGlobalRegionScheduler().run(plugin, _ -> deliver.run());
                });
        return 1;
    }

    private int report(CommandSender sender, @Nullable String key, int value, boolean macro) {
        CurrencySpec currency;
        try {
            currency = currency(key);
        } catch (IllegalArgumentException e) {
            return error(sender, "commands.common.unknown-currency");
        }
        Locale locale = localeOf(sender);
        var stage = macro ? EconomyReportCommands.macro(reports, currency, value, messages, locale)
                : EconomyReportCommands.balances(reports, currency, value, messages, locale);
        stage.whenComplete((lines, failure) -> {
            if (!plugin.isEnabled()) return;
            Runnable deliver = () -> {
                if (failure == null) lines.forEach(sender::sendMessage);
                else messages.send(sender, "commands.report.unavailable");
            };
            if (sender instanceof Player player) {
                player.getScheduler().run(plugin, _ -> deliver.run(), null);
            } else {
                plugin.getServer().getGlobalRegionScheduler().run(plugin, _ -> deliver.run());
            }
        });
        return 1;
    }

    private static @Nullable Integer tryInt(String raw) {
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException ex) {
            return null;
        }
    }

    private CurrencySpec currency(@Nullable String key) {
        return key != null ? ledger.currencies().require(key) : ledger.currencies().primary();
    }

    private @Nullable OfflinePlayer findPlayer(@Nullable String name) {
        if (name == null) return null;
        Player online = plugin.getServer().getPlayerExact(name);
        return online == null ? plugin.getServer().getOfflinePlayerIfCached(name) : online;
    }

    private static LedgerLeg leg(AccountId account, CurrencySpec currency, long amount) {
        return new LedgerLeg(account, currency.id(), amount, amount < 0L, currency.maxBalanceMinor());
    }

    private static String display(CurrencySpec currency, long value) {
        return currency.symbol() + MoneyMath128.formatMinor(value, currency.scale());
    }

    private Locale localeOf(CommandSender sender) {
        return sender instanceof Player p ? messages.resolveLocale(p) : messages.defaultLocale();
    }

    private int error(CommandSender sender, String key, TagResolver... resolvers) {
        messages.send(sender, key, resolvers);
        return 0;
    }
}
