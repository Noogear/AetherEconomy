plugins {
    id("com.aether.plugin")
}

dependencies {
    compileOnly(libs.aether.kernel)
    testImplementation(libs.aether.kernel)
    for (module in listOf(libs.aether.database, libs.aether.economy, libs.aether.runtime, libs.aether.text,
            libs.aether.hook, libs.aether.dialog, libs.aether.command, libs.aether.config, libs.caffeine, libs.paper.api)) {
        compileOnly(module)
        testImplementation(module)
    }
    testRuntimeOnly(libs.sqlite.jdbc)
}

aetherPlugin {
    pluginName.set("AetherEconomy")
    bundleProjects.set(emptyList())
}

tasks.test {
    doFirst {
        systemProperty("aethereco.testClasspath", sourceSets.test.get().runtimeClasspath.asPath)
    }
}
