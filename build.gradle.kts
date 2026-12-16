plugins {
    id("com.aether.java25") apply false
    id("com.aether.plugin") apply false
    id("com.aether.purity")
}

subprojects {
    group = "com.aether.economy"
    version = providers.gradleProperty("version").orElse("0.1.0").get()
    repositories {
        mavenCentral()
        maven("https://repo.papermc.io/repository/maven-public/")
        maven("https://repo.codemc.io/repository/maven-releases/")
        maven("https://repo.momirealms.net/releases/")
        maven("https://repo.momirealms.net/snapshots/")
    }
}
