package com.aether.economy.plugin;

import com.aether.kernel.AetherPlugin;
import com.aether.kernel.ModuleGraph;

public final class AetherEconomyPlugin extends AetherPlugin {
    @Override
    protected void installModules(ModuleGraph graph) {
        var modules = new EconomyModules(this);
        graph.add("configuration", modules::configure);
        graph.add("ledger", modules::startLedger, "configuration");
        graph.add("reports", modules::startReports, "ledger");
        graph.add("vault", modules::registerVault, "ledger");
        graph.add("commands", modules::registerCommands, "reports", "vault");
        graph.add("placeholders", modules::registerPlaceholders, "commands");
    }
}
