package ru.wilddisk

import io.ktor.server.netty.EngineMain
import java.net.URISyntaxException
import java.nio.file.Paths

fun main() {
    EngineMain.main(arrayOf("-config=${resourcePath("application-service2.yaml")}"))
}

private fun resourcePath(name: String): String {
    val resource = requireNotNull(Thread.currentThread().contextClassLoader.getResource(name)) {
        "Resource '$name' not found"
    }

    return try {
        Paths.get(resource.toURI()).toString()
    } catch (_: URISyntaxException) {
        resource.path
    }
}
