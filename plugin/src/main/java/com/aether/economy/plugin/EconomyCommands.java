package com.aether.economy.plugin;

import com.aether.common.MoneyParser;
import com.aether.economy.MoneyMath128;
import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyReports;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.ledger.TransferReceipt;
import com.aether.economy.ledger.TxChannel;
import com.aether.config.paper.MessageBundle;
import com.aether.dialog.DeclarativeDialogHost;
import com.aether.text.TagArgs;
import com.mojang.brigadier.arguments.IntegerArgumentType;
import com.mojang.brigadier.arguments.StringArgumentType;
import com.mojang.brigadier.suggestion.SuggestionsBuilder;
import io.papermc.paper.command.brigadier.Commands;
import io.papermc.paper.plugin.lifecycle.event.types.LifecycleEvents;
import net.kyori.adventure.text.minimessage.tag.resolver.TagResolver;
import org.bukkit.OfflinePlayer;
import org.bukkit.command.CommandSender;
import org.bukkit.entity.Player;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.function.LongSupplier;

final class EconomyCommands {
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

    void register() {
        plugin.getLifecycleManager().registerEventHandler(LifecycleEvents.COMMANDS, event -> {
            var registrar = event.registrar();

            // /money [currency|player] [currency]
            registrar.register(Commands.literal("money")
                    .executes(ctx -> show(ctx.getSource().getSender(), null, null))
                    .then(Commands.argument("arg1", StringArgumentType.word())
                            .suggests((ctx, b) -> {
                                suggestCurrencies(b);
                                if (ctx.getSource().getSender().hasPermission("aethereco.balance.others")) {
                                    suggestOnlinePlayers(b);
                                }
                                return b.buildFuture();
                            })
                            .executes(ctx -> {
                                CommandSender sender = ctx.getSource().getSender();
                                String arg1 = word(ctx, "arg1");
                                if (ledger.currencies().find(arg1).isPresent() && sender instanceof Player) {
                                    return show(sender, null, arg1);
                                }
                                if (!sender.hasPermission("aethereco.balance.others")) {
                                    return error(sender, "commands.money.no-permission-others");
                                }
                                return show(sender, arg1, null);
                            })
                            .then(Commands.argument("currency", StringArgumentType.word())
                                    .requires(src -> src.getSender().hasPermission("aethereco.balance.others"))
                                    .suggests((_, b) -> { suggestCurrencies(b); return b.buildFuture(); })
                                    .executes(ctx -> show(ctx.getSource().getSender(), word(ctx, "arg1"), word(ctx, "currency")))))
                    .build());

            // /pay toggle | /pay <player> <amount> [currency]
            registrar.register(Commands.literal("pay")
                    .requires(src -> src.getSender() instanceof Player && src.getSender().hasPermission("aethereco.pay"))
                    .then(Commands.literal("toggle")
                            .executes(ctx -> {
                                Player self = (Player) ctx.getSource().getSender();
                                boolean blocked = ledger.togglePayBlocked(self.getUniqueId(), self.getName());
                                messages.send(self, blocked
                                        ? "commands.pay.toggle-enabled"
                                        : "commands.pay.toggle-disabled");
                                return 1;
                            }))
                    .then(Commands.argument("player", StringArgumentType.word())
                            .suggests((_, b) -> { suggestOnlinePlayers(b); return b.buildFuture(); })
                            .then(Commands.argument("payment", StringArgumentType.greedyString())
                                    .executes(ctx -> {
                                        Player sender = (Player) ctx.getSource().getSender();
                                        String[] payment = word(ctx, "payment").strip().split("\\s+", 3);
                                        if (payment.length == 0 || payment.length > 2) {
                                            return error(sender, "commands.pay.usage");
                                        }
                                        return pay(sender, word(ctx, "player"), payment[0], payment.length == 2 ? payment[1] : null);
                                    })))
                    .build());

            // /baltop [currency|page] [page]
            registrar.register(Commands.literal("baltop")
                    .executes(ctx -> report(ctx.getSource().getSender(), null, 1, false))
                    .then(Commands.argument("arg1", StringArgumentType.word())
                            .suggests((_, b) -> { suggestCurrencies(b); return b.buildFuture(); })
                            .executes(ctx -> {
                                String arg1 = word(ctx, "arg1");
                                Integer pageNum = tryInt(arg1);
                                if (pageNum != null) {
                                    return report(ctx.getSource().getSender(), null, Math.max(1, pageNum), false);
                                }
                                return report(ctx.getSource().getSender(), arg1, 1, false);
                            })
                            .then(Commands.argument("page", IntegerArgumentType.integer(1, 1000))
                                    .executes(ctx -> report(ctx.getSource().getSender(), word(ctx, "arg1"),
                                            IntegerArgumentType.getInteger(ctx, "page"), false))))
                    .build());

            // /eco give|take|set|reset|log|macro
            var admin = Commands.literal("eco").requires(src -> src.getSender().hasPermission("aethereco.admin"));
            for (String action : List.of("give", "take", "set")) {
                admin.then(Commands.literal(action)
                        .then(Commands.argument("player", StringArgumentType.word())
                                .suggests((_, b) -> { suggestOnlinePlayers(b); return b.buildFuture(); })
                                .then(Commands.argument("rest", StringArgumentType.greedyString())
                                        .executes(ctx -> {
                                            String[] parts = word(ctx, "rest").strip().split("\\s+", 3);
                                            if (parts.length == 0 || parts.length > 2) {
                                                return error(ctx.getSource().getSender(), "commands.eco.usage", TagArgs.of("action", action));
                                            }
                                            return adjust(ctx.getSource().getSender(), action, word(ctx, "player"),
                                                    parts[0], parts.length == 2 ? parts[1] : null);
                                        }))));
            }
            admin.then(Commands.literal("reset")
                    .then(Commands.argument("player", StringArgumentType.word())
                            .suggests((_, b) -> { suggestOnlinePlayers(b); return b.buildFuture(); })
                            .executes(ctx -> resetBalance(ctx.getSource().getSender(), word(ctx, "player"), null))
                            .then(Commands.argument("currency", StringArgumentType.word())
                                    .suggests((_, b) -> { suggestCurrencies(b); return b.buildFuture(); })
                                    .executes(ctx -> resetBalance(ctx.getSource().getSender(), word(ctx, "player"), word(ctx, "currency"))))));
            admin.then(Commands.literal("log")
                    .then(Commands.argument("player", StringArgumentType.word())
                            .suggests((_, b) -> { suggestOnlinePlayers(b); return b.buildFuture(); })
                            .executes(ctx -> showHistory(ctx.getSource().getSender(), word(ctx, "player"), 1))
                            .then(Commands.argument("page", IntegerArgumentType.integer(1, 500))
                                    .executes(ctx -> showHistory(ctx.getSource().getSender(), word(ctx, "player"),
                                            IntegerArgumentType.getInteger(ctx, "page"))))));
            admin.then(Commands.literal("macro")
                    .executes(ctx -> report(ctx.getSource().getSender(), null, 24, true))
                    .then(Commands.argument("currency", StringArgumentType.word())
                            .suggests((_, b) -> { suggestCurrencies(b); return b.buildFuture(); })
                            .executes(ctx -> report(ctx.getSource().getSender(), word(ctx, "currency"), 24, true))
                            .then(Commands.argument("hours", IntegerArgumentType.integer(1, 168))
                                    .executes(ctx -> report(ctx.getSource().getSender(), word(ctx, "currency"),
                                            IntegerArgumentType.getInteger(ctx, "hours"), true)))));
            registrar.register(admin.build());
        });
    }

    private int show(CommandSender sender, String target, String key) {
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

    private int pay(Player sender, String target, String rawAmount, String key) {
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

    private int adjust(CommandSender sender, String action, String target, String rawAmount, String key) {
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

    private int resetBalance(CommandSender sender, String target, String key) {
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

    private int report(CommandSender sender, String key, int value, boolean macro) {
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

    private void suggestCurrencies(SuggestionsBuilder builder) {
        String prefix = builder.getRemainingLowerCase();
        for (CurrencySpec spec : ledger.currencies().all()) {
            if (spec.id().key().startsWith(prefix)) builder.suggest(spec.id().key());
        }
    }

    private void suggestOnlinePlayers(SuggestionsBuilder builder) {
        String prefix = builder.getRemainingLowerCase();
        for (Player p : plugin.getServer().getOnlinePlayers()) {
            if (p.getName().toLowerCase(Locale.ROOT).startsWith(prefix)) builder.suggest(p.getName());
        }
    }

    private static String word(com.mojang.brigadier.context.CommandContext<?> context, String name) {
        return StringArgumentType.getString(context, name);
    }

    private static Integer tryInt(String raw) {
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException ex) {
            return null;
        }
    }

    private CurrencySpec currency(String key) {
        return key != null ? ledger.currencies().require(key) : ledger.currencies().primary();
    }

    private OfflinePlayer findPlayer(String name) {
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
