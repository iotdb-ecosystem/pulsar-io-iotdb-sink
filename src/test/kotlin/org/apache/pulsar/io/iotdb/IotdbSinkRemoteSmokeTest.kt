package org.apache.pulsar.io.iotdb

import com.google.gson.JsonObject
import com.google.gson.JsonParser
import org.apache.pulsar.functions.api.Record
import org.apache.pulsar.io.core.SinkContext
import org.testng.Assert.assertEquals
import org.testng.Assert.assertTrue
import org.testng.SkipException
import org.testng.annotations.Test
import java.io.ByteArrayOutputStream
import java.net.HttpURLConnection
import java.net.URI
import java.nio.charset.StandardCharsets
import java.util.Base64
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.lang.reflect.InvocationHandler
import java.lang.reflect.Proxy

class IotdbSinkRemoteSmokeTest {
    @Test
    fun writesThroughSinkReadsBackAndCleansUp() {
        val restUrl = System.getenv("IOTDB_REST_URL") ?: throw SkipException("IOTDB_REST_URL is not set")
        val username = System.getenv("IOTDB_USERNAME") ?: "root"
        val password = System.getenv("IOTDB_PASSWORD") ?: "root"
        val database = "live_${UUID.randomUUID().toString().replace("-", "")}".lowercase()
        val config = mapOf(
            "restUrl" to restUrl,
            "database" to database,
            "username" to username,
            "password" to password,
            "timestampColumn" to "timestamp",
            "tagColumns" to listOf("device"),
            "fieldTypes" to mapOf("temperature" to "DOUBLE", "active" to "BOOLEAN"),
            "timestampPrecision" to "ms",
            "timezone" to "UTC",
        )
        val created = AtomicBoolean(false)
        val sink = IotdbSink()
        try {
            nonQuery(restUrl, username, password, "", "CREATE DATABASE IF NOT EXISTS $database")
            created.set(true)
            nonQuery(restUrl, username, password, database,
                "CREATE TABLE IF NOT EXISTS readings (device STRING TAG, temperature DOUBLE FIELD, active BOOLEAN FIELD)")

            sink.open(config.toMutableMap(), context())
            val timestamp = System.currentTimeMillis()
            val acked = AtomicBoolean(false)
            sink.write(record(acked, timestamp))
            assertTrue(acked.get(), "record should be acknowledged after the server accepts the write")

            val result = query(restUrl, username, password, database,
                "SELECT time, device, temperature, active FROM readings WHERE device = 'sensor_live'")
            val columns = result.getAsJsonArray("column_names").map { it.asString }
            val values = result.getAsJsonArray("values")
            assertEquals(values.size(), 1)
            val row = values[0].asJsonArray
            val columnIndex = { name: String -> columns.indexOfFirst { it.equals(name, true) } }
            assertEquals(row[columnIndex("time")].asLong, timestamp)
            assertEquals(row[columnIndex("device")].asString, "sensor_live")
            assertEquals(row[columnIndex("temperature")].asDouble, 24.75)
            assertTrue(row[columnIndex("active")].asBoolean)
        } finally {
            sink.close()
            if (created.get()) {
                nonQuery(restUrl, username, password, "", "DROP DATABASE IF EXISTS $database")
            }
        }
    }

    private fun nonQuery(baseUrl: String, username: String, password: String, database: String, sql: String) {
        val request = JsonObject().apply {
            addProperty("sql", sql)
            addProperty("database", database)
        }
        val response = post(baseUrl, username, password, "/rest/table/v1/nonQuery", request)
        assertEquals(response.get("code").asInt, 200, response.toString())
    }

    private fun query(baseUrl: String, username: String, password: String, database: String, sql: String): JsonObject {
        val request = JsonObject().apply {
            addProperty("sql", sql)
            addProperty("database", database)
            addProperty("row_limit", 10)
        }
        return post(baseUrl, username, password, "/rest/table/v1/query", request)
    }

    private fun post(baseUrl: String, username: String, password: String, path: String, request: JsonObject): JsonObject {
        val connection = URI.create(baseUrl.trimEnd('/') + path).toURL().openConnection() as HttpURLConnection
        try {
            connection.requestMethod = "POST"
            connection.connectTimeout = 5000
            connection.readTimeout = 10000
            connection.doOutput = true
            val token = Base64.getEncoder().encodeToString("$username:$password".toByteArray(StandardCharsets.UTF_8))
            connection.setRequestProperty("Authorization", "Basic $token")
            connection.setRequestProperty("Content-Type", "application/json; charset=utf-8")
            connection.outputStream.use { it.write(request.toString().toByteArray(StandardCharsets.UTF_8)) }
            val status = connection.responseCode
            val stream = if (status in 200..299) connection.inputStream else connection.errorStream
            val body = stream?.use { input ->
                val output = ByteArrayOutputStream()
                input.copyTo(output)
                String(output.toByteArray(), StandardCharsets.UTF_8)
            }.orEmpty()
            assertTrue(status in 200..299, "HTTP $status: $body")
            return JsonParser.parseString(body).asJsonObject
        } finally {
            connection.disconnect()
        }
    }

    private fun context(): SinkContext = proxy(SinkContext::class.java) { method, _ ->
        if (method == "getInstanceId") 1 else null
    }

    private fun record(acked: AtomicBoolean, timestamp: Long): Record<ByteArray> = proxy(Record::class.java) { method, _ ->
        when (method) {
            "getProperties" -> mapOf("ACTION" to "INSERT", "TARGET" to "readings")
            "getValue" -> """{"timestamp":$timestamp,"device":"sensor_live","temperature":24.75,"active":true}"""
                .toByteArray(StandardCharsets.UTF_8)
            "ack" -> { acked.set(true); null }
            else -> null
        }
    }

    @Suppress("UNCHECKED_CAST")
    private fun <T> proxy(type: Class<*>, handler: (String, Array<out Any?>?) -> Any?): T =
        Proxy.newProxyInstance(type.classLoader, arrayOf(type), InvocationHandler { _, method, args ->
            handler(method.name, args)
        }) as T
}
