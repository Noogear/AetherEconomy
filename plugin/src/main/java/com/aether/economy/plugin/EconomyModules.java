package com.aether.economy.plugin;

import com.aether.action.ActionResult;
import com.aether.config.bind.SyncMode;
import com.aether.config.bind.UnknownKeyPolicy;
import com.aether.config.core.ConfigManager;
import com.aether.config.diagnostic.ConfigDiagnostics;
import com.aether.config.interpolate.InterpolationMode;
import com.aether.config.paper.MessageBundle;
import com.aether.config.paper.PaperDiagnostics;
import com.aether.config.view.ConfigSection;
import com.aether.config.yaml.YamlFormat;
import com.aether.dialog.DeclarativeDialogHost;
import com.aether.dialog.DialogModule;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyLedgerService;
import com.aether.economy.ledger.EconomyReports;
import com.aether.economy.ledger.IncomeRoutingPolicyProvider;
import com.aether.kernel.ModuleContext;
import com.aether.kernel.ReloadPrepared;
import com.aether.kernel.Reloadable;
import com.aether.runtime.hub.AetherServices;
import org.bukkit.event.EventHandler;
import org.bukkit.event.EventPriority;
import org.bukkit.event.Listener;
import org.bukkit.event.player.AsyncPlayerPreLoginEvent;
import org.bukkit.event.player.PlayerJoinEvent;
import org.bukkit.event.player.PlayerQuitEvent;
import org.bukkit.event.server.ServiceRegisterEvent;
import org.bukkit.event.server.ServiceUnregisterEvent;
import org.bukkit.plugin.ServicePriority;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import java.util.function.Supplier;
import java.util.logging.Level;

final class EconomyModules implements Listener {
    private static final ConfigManager CONFIG_MANAGER = ConfigManager.builder()
            .format(YamlFormat.create())
            .syncMode(SyncMode.PATCH_MISSING)
            .unknownKeys(UnknownKeyPolicy.IGNORE)
            .strictMode(false)
            .interpolation(InterpolationMode.ENV_AND_SYS)
            .build();

    private final AetherEconomyPlugin plugin;
    private volatile CurrencyRegistry registry;
    private volatile long payConfirmThresholdMinor = 1_000_000L;
    private SqliteLedger ledger;
    private SqliteEconomyReports reports;
    private DeclarativeDialogHost dialogs;
    private MessageBundle messages;

    EconomyModules(AetherEconomyPlugin plugin) {
        this.plugin = plugin;
    }

    void configure(ModuleContext ctx) {
        var scope = ctx.scope();
        Path dataDir = plugin.getDataFolder().toPath();
        Path configPath = dataDir.resolve("config.yml");
        if (!Files.exists(configPath)) {
            plugin.saveDefaultConfig();
        }
        ConfigSection root = parseConfigFile(configPath);
        messages = MessageBundle.loadDefault(
                CONFIG_MANAGER, dataDir, PaperDiagnostics.resourceProvider(plugin),
                root.getString("locale", "zh_CN"), "lang/zh_CN.yml", "lang/en_US.yml");
        var dialogRoot = dataDir.resolve("dialogs");
        if (!Files.exists(dialogRoot.resolve("transfer_confirm.yml"))) {
            plugin.saveResource("dialogs/transfer_confirm.yml", false);
        }
        dialogs = scope.track(DialogModule.host(plugin, dialogRoot, messages));
        dialogs.registry().requireDialog("transfer_confirm");
        dialogs.registry().registerActionHandle("economy:confirm-transfer", context -> {
            if (!(context.value("confirm") instanceof Runnable confirm)) {
                return ActionResult.fail("MISSING_TRANSFER", "dialogs.transfer.expired");
            }
            confirm.run();
            return ActionResult.CONTINUE;
        });
        var dialogDiagnostics = dialogs.reload();
        if (dialogDiagnostics.hasErrors() || dialogs.registry().compiled("transfer_confirm") == null) {
            throw new IllegalStateException("Failed to load transfer_confirm dialog\n" + dialogDiagnostics.formatAll());
        }

        ConfigSection definitions = root.optionalSection("currencies")
                .orElseThrow(() -> new IllegalStateException("Missing currencies section in config.yml"));
        registry = parseCurrencies(definitions, null);
        payConfirmThresholdMinor = Math.max(0L, root.getLong("pay-confirm-threshold-minor", 1_000_000L));

        ctx.onReload(createConfigReloadable(
                configPath,
                () -> this.registry,
                updated -> {
                    this.registry = updated;
                    if (this.ledger != null) {
                        this.ledger.updateCurrencySpecs(updated);
                    }
                    if (this.reports != null) {
                        this.reports.updateCurrencies(updated);
                    }
                },
                threshold -> this.payConfirmThresholdMinor = threshold,
                () -> {
                    var msgReload = messages.reload();
                    if (!msgReload.success()) {
                        plugin.getLogger().log(Level.WARNING, "MessageBundle reload reported diagnostics");
                    }
                    var dlgReload = dialogs.reload();
                    if (dlgReload.hasErrors()) {
                        plugin.getLogger().log(Level.WARNING, "Dialog reload reported errors:\n" + dlgReload.formatAll());
                    }
                }
        ));
    }

    private static ConfigSection parseConfigFile(Path configPath) {
        if (!Files.isRegularFile(configPath)) {
            throw new IllegalStateException("Missing economy config file: " + configPath);
        }
        try {
            String raw = Files.readString(configPath, StandardCharsets.UTF_8);
            ConfigDiagnostics diag = new ConfigDiagnostics();
            ConfigSection section = CONFIG_MANAGER.parseSection(configPath.getFileName().toString(), new StringReader(raw), diag);
            if (diag.hasErrors()) {
                throw new IllegalArgumentException("Invalid economy config:\n" + diag.formatAll());
            }
            return section;
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to read economy config: " + configPath, ex);
        }
    }

    /**
     * Builds a two-phase {@link Reloadable} that validates updated currency formatting, limits, and
     * confirmation threshold off-thread before atomically swapping live references.
     */
    static Reloadable createConfigReloadable(
            Path configPath,
            Supplier<CurrencyRegistry> currentRegistry,
            Consumer<CurrencyRegistry> commitRegistry,
            LongConsumer commitThreshold,
            @Nullable Runnable afterCommit
    ) {
        return () -> {
            ConfigSection root = parseConfigFile(configPath);
            ConfigSection definitions = root.optionalSection("currencies").orElseThrow(() ->
                    new IllegalArgumentException("Missing currencies section in " + configPath.getFileName()));
            long threshold = root.getLong("pay-confirm-threshold-minor", 1_000_000L);
            if (threshold < 0L) {
                throw new IllegalArgumentException("pay-confirm-threshold-minor must be >= 0");
            }
            CurrencyRegistry nextRegistry = parseCurrencies(definitions, currentRegistry.get());
            return ReloadPrepared.of(
                    () -> {
                        commitRegistry.accept(nextRegistry);
                        commitThreshold.accept(threshold);
                    },
                    () -> {
                        if (afterCommit != null) afterCommit.run();
                    }
            );
        };
    }

    static CurrencyRegistry parseCurrencies(ConfigSection definitions, @Nullable CurrencyRegistry existing) {
        Objects.requireNonNull(definitions, "definitions");
        Set<String> keys = definitions.keys();
        if (keys.isEmpty()) {
            throw new IllegalArgumentException("Currency definitions must not be empty");
        }
        if (existing == null) {
            var currencies = new ArrayList<CurrencySpec>(keys.size());
            for (String key : keys) {
                ConfigSection currency = definitions.exactSection(key);
                currencies.add(readCurrencySpec(new CurrencyId(currencies.size(), key), currency));
            }
            return new CurrencyRegistry(currencies);
        }

        if (keys.size() != existing.size()) {
            throw new IllegalArgumentException(
                    "Hot reload cannot add or remove currencies (expected " + existing.size() + ", found " + keys.size() + ")");
        }
        CurrencySpec[] ordered = new CurrencySpec[existing.size()];
        for (String key : keys) {
            CurrencySpec previous = existing.find(key).orElseThrow(() ->
                    new IllegalArgumentException("Hot reload cannot add new currency: " + key));
            ConfigSection currency = definitions.exactSection(key);
            CurrencySpec updated = readCurrencySpec(previous.id(), currency);
            if (updated.scale() != previous.scale()) {
                throw new IllegalArgumentException(
                        "Hot reload cannot change scale for currency " + key + " (" + previous.scale() + " -> " + updated.scale() + ")");
            }
            ordered[previous.id().ordinal()] = updated;
        }
        for (int i = 0; i < ordered.length; i++) {
            if (ordered[i] == null) {
                throw new IllegalArgumentException("Hot reload missing currency: " + existing.all().get(i).id().key());
            }
        }
        return new CurrencyRegistry(Arrays.asList(ordered));
    }

    private static CurrencySpec readCurrencySpec(CurrencyId id, ConfigSection currency) {
        return new CurrencySpec(
                id,
                currency.getString("display-name", id.key()),
                currency.getString("symbol", ""),
                currency.getInt("scale", 0),
                currency.getLong("default-balance-minor", 0L),
                currency.getLong("max-balance-minor", Long.MAX_VALUE),
                currency.getBoolean("vault-primary", false),
                currency.getBoolean("payable", false),
                currency.getInt("pay-tax-ppm", 0),
                currency.getBoolean("island-bank-allowed", false),
                currency.getString("expire-cron", null)
        );
    }

    void startLedger(ModuleContext ctx) throws IOException, SQLException {
        var scope = ctx.scope();
        ledger = scope.track(new SqliteLedger(plugin.getDataPath().resolve("data/economy.db"), registry, plugin.getLogger()));
        ledger.registerRoutingPolicy(AetherServices.find(plugin, IncomeRoutingPolicyProvider.class));
        scope.track(AetherServices.register(plugin, EconomyLedgerService.class, ledger, ServicePriority.High));
        scope.registerListener(plugin, this);
        for (var online : plugin.getServer().getOnlinePlayers()) {
            ledger.onPlayerJoin(online.getUniqueId(), online.getName());
        }
        ctx.registerDiagnostics("ledger", () -> Map.of(
                "currencies", ledger.currencies().size(),
                "writeAvailable", ledger.isWriteAvailable(),
                "payConfirmThresholdMinor", payConfirmThresholdMinor
        ));
    }

    void startReports(ModuleContext ctx) {
        var scope = ctx.scope();
        reports = scope.track(new SqliteEconomyReports(ledger.databasePath(), registry, ledger));
        scope.track(AetherServices.register(plugin, EconomyReports.class, reports, ServicePriority.High));
    }

    void registerVault(ModuleContext ctx) {
        new VaultServices(plugin, ledger).register();
    }

    void registerCommands(ModuleContext ctx) {
        var commands = new EconomyCommands(plugin, ledger, reports, () -> payConfirmThresholdMinor, dialogs, messages).register();
        ctx.scope().onClose(() -> commands.unregisterOwner("aethereconomy"));
    }

    void registerPlaceholders(ModuleContext ctx) {
        var handle = EconomyPlaceholders.register(plugin, ledger, reports);
        if (handle != null) ctx.track(handle);
    }

    @EventHandler(priority = EventPriority.MONITOR, ignoreCancelled = true)
    public void onAsyncPlayerPreLogin(AsyncPlayerPreLoginEvent event) {
        if (ledger != null && event.getLoginResult() == AsyncPlayerPreLoginEvent.Result.ALLOWED) {
            ledger.preloadPlayer(event.getUniqueId(), event.getName());
        }
    }

    @EventHandler(priority = EventPriority.LOWEST)
    public void onPlayerJoin(PlayerJoinEvent event) {
        if (ledger != null) {
            ledger.onPlayerJoin(event.getPlayer().getUniqueId(), event.getPlayer().getName());
        }
    }

    @EventHandler(priority = EventPriority.MONITOR)
    public void onPlayerQuit(PlayerQuitEvent event) {
        if (ledger != null) {
            ledger.onPlayerQuit(event.getPlayer().getUniqueId());
        }
    }

    @EventHandler
    public void onServiceRegister(ServiceRegisterEvent event) {
        if (ledger != null && event.getProvider().getService() == IncomeRoutingPolicyProvider.class) {
            ledger.registerRoutingPolicy((IncomeRoutingPolicyProvider) event.getProvider().getProvider());
        }
    }

    @EventHandler
    public void onServiceUnregister(ServiceUnregisterEvent event) {
        if (ledger != null && event.getProvider().getService() == IncomeRoutingPolicyProvider.class) {
            ledger.registerRoutingPolicy(AetherServices.find(plugin, IncomeRoutingPolicyProvider.class));
        }
    }
}
