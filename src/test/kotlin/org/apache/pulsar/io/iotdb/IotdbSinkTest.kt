/*
 * Copyright 2026 iotdb-ecosystem contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.io.iotdb

import com.google.gson.JsonParser
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import org.apache.pulsar.functions.api.Record
import org.apache.pulsar.io.core.SinkContext
import org.testng.Assert.assertEquals
import org.testng.Assert.assertFalse
import org.testng.Assert.assertTrue
import org.testng.annotations.Test
import java.io.ByteArrayOutputStream
import java.net.InetSocketAddress
import java.lang.reflect.InvocationHandler
import java.lang.reflect.Proxy
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class IotdbSinkTest {
    @Test
    fun configProvidesDefaultsAndRejectsUnsafeIdentifiers() {
        val config = IotdbSinkConfig.from(
            mapOf(
                "restUrl" to "http://localhost:18080/",
                "database" to "telemetry",
                "username" to "root",
                "password" to "secret",
            )
        )

        assertEquals(config.baseUrl(), "http://localhost:18080")
        assertEquals(config.timestampPrecision, "ms")
        assertEquals(config.timestampColumn, "timestamp")
        assertEquals(config.model, "table")
        var validationError: IllegalArgumentException? = null
        try {
            IotdbSinkConfig.from(
                mapOf(
                    "restUrl" to "http://localhost:18080",
                    "database" to "telemetry;DROP",
                    "username" to "root",
                    "password" to "secret",
                )
            )
        } catch (error: IllegalArgumentException) {
            validationError = error
        }
        assertTrue(validationError != null)
    }

    @Test
    fun payloadMapsTagsFieldsAndTimestampPrecision() {
        val config = config(timestampPrecision = "ns", tagColumns = listOf("device"))
        val entity = JsonParser.parseString("""{"timestamp":1700000000000,"temperature":21.5,"device":"sensor-1","active":true}""")

        val payload = IotdbPayload.build(config, "readings", entity)

        assertEquals(payload.get("database").asString, "telemetry")
        assertEquals(payload.get("table").asString, "readings")
        assertEquals(payload.getAsJsonArray("column_names").toString(), "[\"device\",\"temperature\",\"active\"]")
        assertEquals(payload.getAsJsonArray("column_categories").toString(), "[\"TAG\",\"FIELD\",\"FIELD\"]")
        assertEquals(payload.getAsJsonArray("data_types").toString(), "[\"STRING\",\"DOUBLE\",\"BOOLEAN\"]")
        assertEquals(payload.getAsJsonArray("timestamps").get(0).asLong, 1700000000000000000L)
        assertEquals(payload.getAsJsonArray("values").get(0).toString(), "[\"sensor-1\",21.5,true]")
    }

    @Test
    fun treePayloadMapsOneDeviceRowToTreeTabletShape() {
        val config = config(model = "tree")
        val entity = JsonParser.parseString("""{"timestamp":1700000000000,"temperature":21.5,"active":true}""")

        val payload = IotdbPayload.build(config, "workshop1.sensor1", entity)

        assertEquals(payload.get("deviceId").asString, "root.telemetry.workshop1.sensor1")
        assertEquals(payload.getAsJsonArray("measurements").toString(), "[\"temperature\",\"active\"]")
        assertEquals(payload.getAsJsonArray("dataTypes").toString(), "[\"DOUBLE\",\"BOOLEAN\"]")
        assertEquals(payload.getAsJsonArray("timestamps").get(0).asLong, 1700000000000L)
        assertEquals(payload.getAsJsonArray("values").get(0).toString(), "[21.5,true]")
    }

    @Test
    fun sinkPostsAuthenticatedTabletAndAcknowledgesOnlyAfterSuccess() {
        val status = AtomicInteger(200)
        val body = AtomicReferenceString("{\"code\":200,\"message\":\"SUCCESS_STATUS\"}")
        val requestBody = AtomicReferenceString("")
        val authorization = AtomicReferenceString("")
        val endpoint = AtomicReferenceString("")
        val server = server(status, body, requestBody, authorization, endpoint)
        try {
            val sink = IotdbSink()
            sink.open(configMap(server.address.port), context())
            val acked = AtomicBoolean(false)
            sink.write(record(acked))

            assertTrue(acked.get())
            assertEquals(authorization.get(), "Basic cm9vdDpzZWNyZXQ=")
            assertEquals(requestBody.get().let { JsonParser.parseString(it).asJsonObject.get("table").asString }, "readings")
            assertEquals(endpoint.get(), "/rest/table/v1/insertTablet")
            sink.close()
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun treeSinkUsesTreeEndpointAndAcknowledgesSuccess() {
        val status = AtomicInteger(200)
        val body = AtomicReferenceString("{\"code\":200,\"message\":\"SUCCESS_STATUS\"}")
        val requestBody = AtomicReferenceString("")
        val authorization = AtomicReferenceString("")
        val endpoint = AtomicReferenceString("")
        val server = server(status, body, requestBody, authorization, endpoint)
        try {
            val sink = IotdbSink()
            sink.open(configMap(server.address.port, "tree"), context())
            val acked = AtomicBoolean(false)
            sink.write(record(acked, "workshop1.sensor1"))

            val payload = JsonParser.parseString(requestBody.get()).asJsonObject
            assertTrue(acked.get())
            assertEquals(endpoint.get(), "/rest/v1/insertTablet")
            assertEquals(payload.get("deviceId").asString, "root.telemetry.workshop1.sensor1")
            assertEquals(payload.getAsJsonArray("measurements").toString(), "[\"device\",\"temperature\"]")
            sink.close()
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun sinkDoesNotAcknowledgeIoTdbApplicationErrors() {
        val status = AtomicInteger(200)
        val body = AtomicReferenceString("{\"code\":305,\"message\":\"schema unavailable\"}")
        val server = server(status, body, AtomicReferenceString(""), AtomicReferenceString(""), AtomicReferenceString(""))
        try {
            val sink = IotdbSink()
            sink.open(configMap(server.address.port), context())
            val acked = AtomicBoolean(false)

            var error: IllegalStateException? = null
            try {
                sink.write(record(acked))
            } catch (failure: IllegalStateException) {
                error = failure
            }

            assertTrue(error != null)
            assertTrue(error!!.message!!.contains("code 305"))
            assertFalse(acked.get())
            sink.close()
        } finally {
            server.stop(0)
        }
    }

    private fun config(
        timestampPrecision: String = "ms",
        tagColumns: List<String> = emptyList(),
        model: String = "table",
    ) =
        IotdbSinkConfig(
            restUrl = "http://localhost:18080",
            database = if (model == "tree") "root.telemetry" else "telemetry",
            model = model,
            username = "root",
            password = "secret",
            timestampColumn = "timestamp",
            tagColumns = tagColumns,
            fieldTypes = emptyMap(),
            timestampPrecision = timestampPrecision,
            timezone = "UTC",
            connectTimeoutMs = 1000,
            readTimeoutMs = 1000,
        ).validate()

    private fun configMap(port: Int, model: String = "table"): MutableMap<String, Any?> = mutableMapOf<String, Any?>(
        "restUrl" to "http://127.0.0.1:$port",
        "database" to if (model == "tree") "root.telemetry" else "telemetry",
        "model" to model,
        "username" to "root",
        "password" to "secret",
    ).apply {
        if (model == "table") put("tagColumns", listOf("device"))
    }

    private fun context(): SinkContext = proxy(SinkContext::class.java) { method, _ ->
        when (method) {
            "getInstanceId" -> 1
            else -> null
        }
    }

    private fun record(acked: AtomicBoolean, target: String = "readings"): Record<ByteArray> = proxy(Record::class.java) { method, _ ->
        when (method) {
            "getProperties" -> mapOf("ACTION" to "INSERT", "TARGET" to target)
            "getValue" -> """{"timestamp":1700000000000,"device":"sensor-1","temperature":21.5}""".toByteArray(StandardCharsets.UTF_8)
            "ack" -> {
                acked.set(true)
                null
            }
            else -> null
        }
    }

    @Suppress("UNCHECKED_CAST")
    private fun <T> proxy(type: Class<*>, handler: (String, Array<out Any?>?) -> Any?): T =
        Proxy.newProxyInstance(type.classLoader, arrayOf(type), InvocationHandler { _, method, args ->
            handler(method.name, args)
        }) as T

    private fun server(
        status: AtomicInteger,
        body: AtomicReferenceString,
        requestBody: AtomicReferenceString,
        authorization: AtomicReferenceString,
        endpoint: AtomicReferenceString,
    ): HttpServer {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { exchange ->
            requestBody.set(String(readAll(exchange), StandardCharsets.UTF_8))
            authorization.set(exchange.requestHeaders.getFirst("Authorization") ?: "")
            endpoint.set(exchange.requestURI.path)
            val response = body.get().toByteArray(StandardCharsets.UTF_8)
            exchange.responseHeaders.set("Content-Type", "application/json")
            exchange.sendResponseHeaders(status.get(), response.size.toLong())
            exchange.responseBody.use { it.write(response) }
        }
        server.start()
        return server
    }

    private fun readAll(exchange: HttpExchange): ByteArray {
        val output = ByteArrayOutputStream()
        exchange.requestBody.use { input ->
            val buffer = ByteArray(1024)
            while (true) {
                val count = input.read(buffer)
                if (count < 0) break
                output.write(buffer, 0, count)
            }
        }
        return output.toByteArray()
    }

    private class AtomicReferenceString(initial: String) {
        @Volatile private var current = initial
        fun get(): String = current
        fun set(value: String) { current = value }
    }
}
