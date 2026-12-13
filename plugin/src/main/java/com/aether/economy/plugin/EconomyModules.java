package com.aether.economy.plugin;

import com.aether.action.ActionResult;
import com.aether.config.bind.SyncMode;
import com.aether.config.bind.UnknownKeyPolicy;
import com.aether.config.core.ConfigManager;
import com.aether.config.interpolate.InterpolationMode;
import com.aether.config.paper.MessageBundle;
import com.aether.config.paper.PaperDiagnostics;
import com.aether.config.yaml.YamlFormat;
import com.aether.dialog.DeclarativeDialogHost;
import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyLedgerService;
import com.aether.economy.ledger.EconomyReports;
import com.aether.economy.ledger.IslandRoutingPolicyProvider;
import com.aether.kernel.ModuleContext;
import com.aether.kernel.ReloadPrepared;
import com.aether.kernel.Reloadable;
import org.bukkit.configuration.ConfigurationSection;
import org.bukkit.configuration.file.YamlConfiguration;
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
        plugin.saveDefaultConfig();
        var configManager = ConfigManager.builder()
                .format(YamlFormat.create())
                .syncMode(SyncMode.PATCH_MISSING)
                .unknownKeys(UnknownKeyPolicy.IGNORE)
                .strictMode(false)
                .interpolation(InterpolationMode.ENV_AND_SYS)
                .build();
        messages = MessageBundle.loadDefault(
                configManager, plugin.getDataFolder().toPath(), PaperDiagnostics.resourceProvider(plugin),
                plugin.getConfig().getString("locale", "zh_CN"), "lang/zh_CN.yml", "lang/en_US.yml");
        var dialogRoot = plugin.getDataFolder().toPath().resolve("dialogs");
        if (!Files.exists(dialogRoot.resolve("transfer_confirm.yml"))) {
            plugin.saveResource("dialogs/transfer_confirm.yml", false);
        }
        dialogs = scope.track(new DeclarativeDialogHost(plugin, dialogRoot, messages));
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

        ConfigurationSection definitions = Objects.requireNonNull(
                plugin.getConfig().getConfigurationSection("currencies"), "Missing currencies");
        registry = parseCurrencies(definitions, null);
        payConfirmThresholdMinor = Math.max(0L, plugin.getConfig().getLong("pay-confirm-threshold-minor", 1_000_000L));

        Path configPath = plugin.getDataFolder().toPath().resolve("config.yml");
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
                    plugin.reloadConfig();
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
            if (!Files.isRegularFile(configPath)) {
                throw new IllegalStateException("Missing economy config file: " + configPath);
            }
            YamlConfiguration yaml = YamlConfiguration.loadConfiguration(configPath.toFile());
            ConfigurationSection definitions = yaml.getConfigurationSection("currencies");
            if (definitions == null) {
                throw new IllegalArgumentException("Missing currencies section in " + configPath.getFileName());
            }
            long threshold = yaml.getLong("pay-confirm-threshold-minor", 1_000_000L);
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

    static CurrencyRegistry parseCurrencies(ConfigurationSection definitions, @Nullable CurrencyRegistry existing) {
        Objects.requireNonNull(definitions, "definitions");
        Set<String> keys = definitions.getKeys(false);
        if (keys.isEmpty()) {
            throw new IllegalArgumentException("Currency definitions must not be empty");
        }
        if (existing == null) {
            var currencies = new ArrayList<CurrencySpec>(keys.size());
            for (String key : keys) {
                ConfigurationSection currency = Objects.requireNonNull(definitions.getConfigurationSection(key), key);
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
            ConfigurationSection currency = Objects.requireNonNull(definitions.getConfigurationSection(key), key);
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

    private static CurrencySpec readCurrencySpec(CurrencyId id, ConfigurationSection currency) {
        return new CurrencySpec(
                id,
                currency.getString("display-name", id.key()),
                currency.getString("symbol", ""),
                currency.getInt("scale"),
                currency.getLong("default-balance-minor", 0L),
                currency.getLong("max-balance-minor", Long.MAX_VALUE),
                currency.getBoolean("vault-primary"),
                currency.getBoolean("payable"),
                currency.getInt("pay-tax-ppm"),
                currency.getBoolean("island-bank-allowed"),
                currency.getString("expire-cron", null)
        );
    }

    void startLedger(ModuleContext ctx) throws IOException, SQLException {
        var scope = ctx.scope();
        ledger = scope.track(new SqliteLedger(plugin.getDataPath().resolve("data/economy.db"), registry, plugin.getLogger()));
        var services = plugin.getServer().getServicesManager();
        ledger.registerRoutingPolicy(services.load(IslandRoutingPolicyProvider.class));
        scope.onClose(() -> services.unregisterAll(plugin));
        services.register(EconomyLedgerService.class, ledger, plugin, ServicePriority.High);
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
        var services = plugin.getServer().getServicesManager();
        services.register(EconomyReports.class, reports, plugin, ServicePriority.High);
        scope.onClose(() -> services.unregister(EconomyReports.class, reports));
    }

    void registerVault(ModuleContext ctx) {
        new VaultServices(plugin, ledger).register();
    }

    void registerCommands(ModuleContext ctx) {
        new EconomyCommands(plugin, ledger, reports, () -> payConfirmThresholdMinor, dialogs, messages).register();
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
        if (ledger != null && event.getProvider().getService() == IslandRoutingPolicyProvider.class) {
            ledger.registerRoutingPolicy((IslandRoutingPolicyProvider) event.getProvider().getProvider());
        }
    }

    @EventHandler
    public void onServiceUnregister(ServiceUnregisterEvent event) {
        if (ledger != null && event.getProvider().getService() == IslandRoutingPolicyProvider.class) {
            ledger.registerRoutingPolicy(plugin.getServer().getServicesManager().load(IslandRoutingPolicyProvider.class));
        }
    }
}
