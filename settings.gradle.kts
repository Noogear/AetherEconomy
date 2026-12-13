pluginManagement {
    val lib = listOf(file(".ci-aetherlib"), file("../.ci-aetherlib"), file("../AetherLib"))
        .first { it.resolve("build-logic/settings.gradle.kts").isFile }
    includeBuild(lib.resolve("build-logic"))
    settings.extra["aetherLibDir"] = lib
}

rootProject.name = "AetherEconomy"
include("plugin")
val aetherLibDir = extra["aetherLibDir"] as File
includeBuild(aetherLibDir)
dependencyResolutionManagement {
    versionCatalogs {
        create("libs") { from(files(aetherLibDir.resolve("gradle/libs.versions.toml"))) }
    }
}
gradle.beforeProject { extra["aetherLibDir"] = aetherLibDir }
