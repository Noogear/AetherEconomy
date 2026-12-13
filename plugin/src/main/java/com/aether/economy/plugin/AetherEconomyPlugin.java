package com.aether.economy.plugin;

import com.aether.kernel.AetherPlugin;
import com.aether.kernel.ModuleGraph;

public final class AetherEconomyPlugin extends AetherPlugin {
    @Override
    protected void installModules(ModuleGraph graph) {
        var modules = new EconomyModules(this);
        graph.addModule("configuration", modules::configure);
        graph.addModule("ledger", modules::startLedger, "configuration");
        graph.addModule("reports", modules::startReports, "ledger");
        graph.addModule("vault", modules::registerVault, "ledger");
        graph.addModule("commands", modules::registerCommands, "reports", "vault");
        graph.addModule("placeholders", modules::registerPlaceholders, "commands");
    }
}
