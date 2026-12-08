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
import org.bukkit.plugin.java.JavaPlugin;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Objects;

public final class AetherEconomyPlugin extends JavaPlugin implements Listener {
    private SqliteLedger ledger;
    private SqliteEconomyReports reports;
    private AutoCloseable papiHandle;
    private DeclarativeDialogHost dialogs;

    @Override
    public void onEnable() {
        saveDefaultConfig();
        var configManager = ConfigManager.builder()
                .format(YamlFormat.create())
                .syncMode(SyncMode.PATCH_MISSING)
                .unknownKeys(UnknownKeyPolicy.IGNORE)
                .strictMode(false)
                .interpolation(InterpolationMode.ENV_AND_SYS)
                .build();
        MessageBundle messages = MessageBundle.loadDefault(
                configManager, getDataFolder().toPath(), PaperDiagnostics.resourceProvider(this),
                getConfig().getString("locale", "zh_CN"), "lang/zh_CN.yml", "lang/en_US.yml");
        var dialogRoot = getDataFolder().toPath().resolve("dialogs");
        if (!java.nio.file.Files.exists(dialogRoot.resolve("transfer_confirm.yml"))) {
            saveResource("dialogs/transfer_confirm.yml", false);
        }
        dialogs = new DeclarativeDialogHost(this, dialogRoot, messages);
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
                getConfig().getConfigurationSection("currencies"), "Missing currencies");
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

        var database = getDataFolder().toPath().resolve("data/economy.db");
        var registry = new CurrencyRegistry(currencies);
        try {
            ledger = new SqliteLedger(database, registry, getLogger());
        } catch (IOException | SQLException e) {
            throw new IllegalStateException("Could not open the economy ledger", e);
        }

        // Bind any already-registered IslandRoutingPolicyProvider
        IslandRoutingPolicyProvider existingPolicy = getServer().getServicesManager().load(IslandRoutingPolicyProvider.class);
        if (existingPolicy != null) {
            ledger.registerRoutingPolicy(existingPolicy);
        }

        getServer().getServicesManager().register(EconomyLedgerService.class, ledger, this, ServicePriority.High);
        new VaultServices(this, ledger).register();
        reports = new SqliteEconomyReports(database, registry, ledger);
        getServer().getServicesManager().register(EconomyReports.class, reports, this, ServicePriority.High);

        long confirmThreshold = getConfig().getLong("pay-confirm-threshold-minor", 1_000_000L);
        new EconomyCommands(this, ledger, reports, confirmThreshold, dialogs, messages).register();
        getServer().getPluginManager().registerEvents(this, this);

        for (var online : getServer().getOnlinePlayers()) {
            ledger.onPlayerJoin(online.getUniqueId(), online.getName());
        }
        papiHandle = EconomyPlaceholders.register(this, ledger, reports);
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
            ledger.registerRoutingPolicy(getServer().getServicesManager().load(IslandRoutingPolicyProvider.class));
        }
    }

    @Override
    public void onDisable() {
        if (dialogs != null) {
            dialogs.close();
            dialogs = null;
        }
        if (papiHandle != null) {
            try {
                papiHandle.close();
            } catch (Exception ignored) {
            }
            papiHandle = null;
        }
        getServer().getServicesManager().unregisterAll(this);
        if (reports != null) {
            reports.close();
            reports = null;
        }
        if (ledger != null) {
            ledger.close();
            ledger = null;
        }
    }
}
