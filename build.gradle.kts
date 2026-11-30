plugins {
    java
}

group = "com.isnsest"
version = "1.2.1"
description = "Denizen-Velocity bridge for Velocity"

repositories {
    mavenCentral()
    maven("https://repo.papermc.io/repository/maven-public/")
}

val nettyVersion = "4.1.97.Final"

dependencies {
    compileOnly("com.velocitypowered:velocity-api:3.4.0-SNAPSHOT")

    compileOnly("io.netty:netty-transport:$nettyVersion")
    compileOnly("io.netty:netty-buffer:$nettyVersion")
    compileOnly("io.netty:netty-handler:$nettyVersion")
    compileOnly("io.netty:netty-common:$nettyVersion")
    compileOnly("io.netty:netty-resolver:$nettyVersion")
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.release.set(17)
}

tasks.processResources {
    val props = mapOf(
        "version" to project.version.toString(),
        "description" to project.description.orEmpty()
    )
    inputs.properties(props)
    filteringCharset = "UTF-8"
    filesMatching("velocity-plugin.json") {
        expand(props)
    }
}

tasks.jar {
    archiveFileName.set("denizen-velocity-${project.version}.jar")
}
