/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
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

import com.google.gson.JsonObject
import com.google.gson.JsonParser
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URI
import java.nio.charset.StandardCharsets
import java.util.Base64

internal class IotdbRestWriter(private val config: IotdbSinkConfig) {
    private val authorization = "Basic " + Base64.getEncoder().encodeToString(
        (config.username + ":" + config.password).toByteArray(StandardCharsets.UTF_8)
    )

    fun insert(payload: JsonObject) {
        val body = payload.toString().toByteArray(StandardCharsets.UTF_8)
        val connection = try {
            URI.create(config.baseUrl() + "/rest/table/v1/insertTablet").toURL()
                .openConnection() as HttpURLConnection
        } catch (error: IOException) {
            throw IllegalStateException("Could not connect to the configured IoTDB REST endpoint", error)
        }
        try {
            connection.requestMethod = "POST"
            connection.connectTimeout = config.connectTimeoutMs
            connection.readTimeout = config.readTimeoutMs
            connection.doOutput = true
            connection.setRequestProperty("Authorization", authorization)
            connection.setRequestProperty("Accept", "application/json")
            connection.setRequestProperty("Content-Type", "application/json; charset=utf-8")
            connection.setFixedLengthStreamingMode(body.size)
            connection.outputStream.use { it.write(body) }

            val status = connection.responseCode
            val responseStream = if (status in 200..299) connection.inputStream else connection.errorStream
            val responseBody = responseStream?.use { String(it.readBytes(), StandardCharsets.UTF_8) }.orEmpty()
            if (status !in 200..299) {
                throw IllegalStateException("IoTDB REST insert failed with HTTP $status")
            }
            val response = try {
                JsonParser.parseString(responseBody)
            } catch (error: RuntimeException) {
                throw IllegalStateException("IoTDB REST insert returned invalid JSON", error)
            }
            require(response.isJsonObject && response.asJsonObject.has("code")) {
                "IoTDB REST insert response is missing application code"
            }
            val code = response.asJsonObject.get("code")
            require(code.isJsonPrimitive && code.asJsonPrimitive.isNumber) {
                "IoTDB REST insert response contains an invalid application code"
            }
            val codeValue = code.asInt
            if (codeValue != 200) {
                val message = response.asJsonObject.get("message")?.takeUnless { it.isJsonNull }?.asString ?: "request rejected"
                throw IllegalStateException("IoTDB REST insert failed with code $codeValue: ${message.take(256)}")
            }
        } catch (error: IOException) {
            throw IllegalStateException("IoTDB REST insert request failed", error)
        } finally {
            connection.disconnect()
        }
    }
}
