package com.aether.economy.plugin;

import com.aether.economy.ledger.CurrencyId;
import com.aether.economy.ledger.CurrencyRegistry;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyLedgerService;
import com.aether.economy.ledger.EconomyReports;
import com.aether.economy.ledger.IslandRoutingPolicyProvider;
import com.aether.action.ActionResult;
import com.aether.config.bind.SyncMode;
import com.aether.config.bind.UnknownKeyPolicy;
import com.aether.config.core.ConfigManager;
import com.aether.config.interpolate.InterpolationMode;
import com.aether.config.paper.MessageBundle;
import com.aether.config.paper.PaperDiagnostics;
import com.aether.config.yaml.YamlFormat;
import com.aether.dialog.DeclarativeDialogHost;
import org.bukkit.configuration.ConfigurationSection;
import org.bukkit.event.EventHandler;
import org.bukkit.event.EventPriority;
import org.bukkit.event.Listener;
import org.bukkit.event.player.AsyncPlayerPreLoginEvent;
import org.bukkit.event.player.PlayerJoinEvent;
import org.bukkit.event.player.PlayerQuitEvent;
import org.bukkit.event.server.ServiceRegisterEvent;
import org.bukkit.event.server.ServiceUnregisterEvent;
import org.bukkit.plugin.ServicePriority;
import com.aether.extension.ResourceScope;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Objects;

final class EconomyModules implements Listener {
    private final AetherEconomyPlugin plugin;
    private CurrencyRegistry registry;
    private SqliteLedger ledger;
    private SqliteEconomyReports reports;
    private DeclarativeDialogHost dialogs;
    private MessageBundle messages;

    EconomyModules(AetherEconomyPlugin plugin) {
        this.plugin = plugin;
    }

    void configure(ResourceScope scope) {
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
        if (!java.nio.file.Files.exists(dialogRoot.resolve("transfer_confirm.yml"))) {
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
        var currencies = new ArrayList<CurrencySpec>();
        for (String key : definitions.getKeys(false)) {
            ConfigurationSection currency = Objects.requireNonNull(definitions.getConfigurationSection(key), key);
            currencies.add(new CurrencySpec(
                    new CurrencyId(currencies.size(), key),
                    currency.getString("display-name", key),
                    currency.getString("symbol", ""),
                    currency.getInt("scale"),
                    currency.getLong("default-balance-minor", 0L),
                    currency.getLong("max-balance-minor", Long.MAX_VALUE),
                    currency.getBoolean("vault-primary"),
                    currency.getBoolean("payable"),
                    currency.getInt("pay-tax-ppm"),
                    currency.getBoolean("island-bank-allowed"),
                    currency.getString("expire-cron", null)
            ));
        }

        registry = new CurrencyRegistry(currencies);
    }

    void startLedger(ResourceScope scope) throws IOException, SQLException {
        ledger = scope.track(new SqliteLedger(plugin.getDataPath().resolve("data/economy.db"), registry, plugin.getLogger()));
        var services = plugin.getServer().getServicesManager();
        ledger.registerRoutingPolicy(services.load(IslandRoutingPolicyProvider.class));
        scope.onClose(() -> services.unregisterAll(plugin));
        services.register(EconomyLedgerService.class, ledger, plugin, ServicePriority.High);
        scope.registerListener(plugin, this);
        for (var online : plugin.getServer().getOnlinePlayers()) {
            ledger.onPlayerJoin(online.getUniqueId(), online.getName());
        }
    }

    void startReports(ResourceScope scope) {
        reports = scope.track(new SqliteEconomyReports(ledger.databasePath(), registry, ledger));
        var services = plugin.getServer().getServicesManager();
        services.register(EconomyReports.class, reports, plugin, ServicePriority.High);
        scope.onClose(() -> services.unregister(EconomyReports.class, reports));
    }

    void registerVault(ResourceScope scope) {
        new VaultServices(plugin, ledger).register();
    }

    void registerCommands(ResourceScope scope) {
        long threshold = plugin.getConfig().getLong("pay-confirm-threshold-minor", 1_000_000L);
        new EconomyCommands(plugin, ledger, reports, threshold, dialogs, messages).register();
    }

    void registerPlaceholders(ResourceScope scope) {
        var handle = EconomyPlaceholders.register(plugin, ledger, reports);
        if (handle != null) scope.track(handle);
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
