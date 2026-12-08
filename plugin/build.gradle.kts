plugins { java }

group = "com.aether.economy"
version = "0.1.0"

repositories {
    mavenLocal()
    mavenCentral()
    maven("https://repo.papermc.io/repository/maven-public/")
}

java.toolchain.languageVersion.set(JavaLanguageVersion.of(25))

dependencies {
    compileOnly("com.aether:aether-database:1.0.0")
    compileOnly("com.aether:aether-economy:1.0.0")
    compileOnly("com.aether:aether-runtime:1.0.0")
    compileOnly("com.aether:aether-text:1.0.0")
    compileOnly("com.aether:aether-dialog:1.0.0")
    compileOnly("com.github.ben-manes.caffeine:caffeine:3.2.3")
    compileOnly("io.papermc.paper:paper-api:26.3.build.273-stable")

    testImplementation("com.aether:aether-database:1.0.0")
    testImplementation("com.aether:aether-economy:1.0.0")
    testImplementation("com.aether:aether-runtime:1.0.0")
    testImplementation("com.aether:aether-text:1.0.0")
    testImplementation("com.aether:aether-dialog:1.0.0")
    testImplementation("com.github.ben-manes.caffeine:caffeine:3.2.3")
    testImplementation("io.papermc.paper:paper-api:26.3.build.273-stable")
    testImplementation("org.junit.jupiter:junit-jupiter:5.11.4")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testRuntimeOnly("org.xerial:sqlite-jdbc:3.49.1.0")
}

extra["aetherPluginName"] = "AetherEconomy"
extra["aetherPluginProjects"] = emptyList<String>()
apply(from = "../../AetherLib/gradle/aether-plugin-convention.gradle")

tasks.withType<JavaCompile>().configureEach { options.encoding = "UTF-8" }
tasks.test {
    useJUnitPlatform()
    systemProperty("aethereco.testClasspath", sourceSets.test.get().runtimeClasspath.asPath)
}
