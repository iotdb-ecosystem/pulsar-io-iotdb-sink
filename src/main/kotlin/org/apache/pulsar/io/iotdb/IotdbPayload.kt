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

import com.google.gson.JsonArray
import com.google.gson.JsonElement
import com.google.gson.JsonNull
import com.google.gson.JsonObject
import com.google.gson.JsonPrimitive
import java.math.BigDecimal
import java.math.BigInteger
import java.time.Instant
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.OffsetDateTime
import java.time.ZoneId
import java.util.LinkedHashMap
import java.util.Locale

internal object IotdbPayload {
    fun build(config: IotdbSinkConfig, target: String, entity: JsonElement): JsonObject {
        if (config.model.equals("table", true)) {
            require(IotdbSinkConfig.isIdentifier(target)) {
                "TARGET must be a simple IoTDB table identifier"
            }
        } else {
            val pathParts = target.split('.')
            require(pathParts.firstOrNull() != "root" && pathParts.all(IotdbSinkConfig::isIdentifier)) {
                "TARGET must be a relative IoTDB Tree device path"
            }
        }
        require(entity.isJsonObject) { "IoTDB sink messages must contain a JSON object" }

        val valuesByName = LinkedHashMap<String, JsonElement>()
        val normalizedNames = HashSet<String>()
        for ((name, value) in entity.asJsonObject.entrySet()) {
            require(IotdbSinkConfig.isIdentifier(name)) { "Message field '$name' is not a valid IoTDB identifier" }
            val normalized = name.lowercase(Locale.ROOT)
            require(normalizedNames.add(normalized)) { "Message contains duplicate field '$name' ignoring case" }
            valuesByName[name] = value
        }

        val timestampName = valuesByName.keys.firstOrNull { it.equals(config.timestampColumn, true) }
            ?: throw IllegalArgumentException("Message is missing timestamp field '${config.timestampColumn}'")
        val timeValue = valuesByName.remove(timestampName)
            ?: throw IllegalArgumentException("Message timestamp field '${config.timestampColumn}' is null")
        require(!timeValue.isJsonNull) { "Message timestamp field '${config.timestampColumn}' is null" }
        require(valuesByName.isNotEmpty()) { "Message must contain at least one data field in addition to its timestamp" }

        if (config.model.equals("tree", true)) {
            return buildTreePayload(config, target, timeValue, valuesByName)
        }

        val payload = JsonObject()
        payload.addProperty("database", config.database)
        payload.addProperty("table", target)
        val columnNames = JsonArray()
        val categories = JsonArray()
        val dataTypes = JsonArray()
        val row = JsonArray()

        val resolvedTags = config.tagColumns.map { configured ->
            val actualName = valuesByName.keys.firstOrNull { it.equals(configured, true) }
                ?: throw IllegalArgumentException("Message is missing configured TAG field '$configured'")
            actualName to valuesByName.getValue(actualName)
        }
        for ((name, value) in resolvedTags) {
            columnNames.add(name)
            categories.add("TAG")
            dataTypes.add("STRING")
            row.add(JsonPrimitive(toTagValue(value, name)))
        }
        val tagNames = resolvedTags.map { it.first }.toSet()
        for ((name, value) in valuesByName) {
            if (tagNames.contains(name)) continue
            columnNames.add(name)
            categories.add("FIELD")
            val explicitType = config.fieldTypes.entries.firstOrNull { it.key.equals(name, true) }?.value
            val type = explicitType?.uppercase(Locale.ROOT) ?: inferType(value, name)
            dataTypes.add(type)
            row.add(toFieldValue(value, type, name))
        }
        payload.add("column_names", columnNames)
        payload.add("column_categories", categories)
        payload.add("data_types", dataTypes)
        val timestamps = JsonArray()
        timestamps.add(toIotdbTime(toEpochMillis(timeValue, ZoneId.of(config.timezone)), config.timestampPrecision))
        payload.add("timestamps", timestamps)
        val rows = JsonArray()
        rows.add(row)
        payload.add("values", rows)
        return payload
    }

    private fun buildTreePayload(
        config: IotdbSinkConfig,
        target: String,
        timeValue: JsonElement,
        valuesByName: Map<String, JsonElement>,
    ): JsonObject {
        val payload = JsonObject()
        payload.addProperty("deviceId", "${config.database}.$target")
        val measurements = JsonArray()
        val dataTypes = JsonArray()
        val row = JsonArray()
        for ((name, value) in valuesByName) {
            measurements.add(name)
            val explicitType = config.fieldTypes.entries.firstOrNull { it.key.equals(name, true) }?.value
            val type = explicitType?.uppercase(Locale.ROOT) ?: inferType(value, name)
            dataTypes.add(type)
            row.add(toFieldValue(value, type, name))
        }
        payload.add("measurements", measurements)
        payload.add("dataTypes", dataTypes)
        payload.add("timestamps", JsonArray().apply {
            add(toIotdbTime(toEpochMillis(timeValue, ZoneId.of(config.timezone)), config.timestampPrecision))
        })
        payload.add("values", JsonArray().apply { add(row) })
        payload.addProperty("isAligned", false)
        return payload
    }

    private fun toTagValue(value: JsonElement, name: String): String {
        require(!value.isJsonNull) { "TAG field '$name' cannot be null" }
        return if (value.isJsonPrimitive) value.asString else value.toString()
    }

    private fun inferType(value: JsonElement, name: String): String {
        require(!value.isJsonNull) {
            "FIELD '$name' is null and has no entry in fieldTypes; configure its IoTDB type"
        }
        if (!value.isJsonPrimitive) return "STRING"
        val primitive = value.asJsonPrimitive
        if (primitive.isBoolean) return "BOOLEAN"
        if (primitive.isString) return "STRING"
        if (primitive.isNumber) {
            val number = try {
                primitive.asString.toBigDecimal()
            } catch (error: NumberFormatException) {
                throw IllegalArgumentException("FIELD '$name' is not a supported number", error)
            }
            if (number.stripTrailingZeros().scale() <= 0) {
                val integer = try {
                    number.toBigIntegerExact()
                } catch (error: ArithmeticException) {
                    throw IllegalArgumentException("FIELD '$name' is outside the supported integer range", error)
                }
                if (integer in Int.MIN_VALUE.toBigInteger()..Int.MAX_VALUE.toBigInteger()) return "INT32"
                require(integer >= Long.MIN_VALUE.toBigInteger() && integer <= Long.MAX_VALUE.toBigInteger()) {
                    "FIELD '$name' is outside the supported integer range"
                }
                return "INT64"
            }
            require(number.toDouble().isFinite()) { "FIELD '$name' is outside the supported floating-point range" }
            return "DOUBLE"
        }
        throw IllegalArgumentException("FIELD '$name' has an unsupported JSON value")
    }

    private fun toFieldValue(value: JsonElement, type: String, name: String): JsonElement {
        if (value.isJsonNull) return JsonNull.INSTANCE
        try {
            return when (type) {
                "BOOLEAN" -> JsonPrimitive(if (value.asJsonPrimitive.isBoolean) value.asBoolean else parseBoolean(value.asString))
                "INT32" -> JsonPrimitive(decimal(value).toBigIntegerExact().intValueExact())
                "INT64" -> JsonPrimitive(decimal(value).toBigIntegerExact().longValueExact())
                "FLOAT" -> {
                    val number = decimal(value).toFloat()
                    require(number.isFinite())
                    JsonPrimitive(number)
                }
                "DOUBLE" -> {
                    val number = decimal(value).toDouble()
                    require(number.isFinite())
                    JsonPrimitive(number)
                }
                "STRING" -> JsonPrimitive(if (value.isJsonPrimitive) value.asString else value.toString())
                else -> throw IllegalArgumentException("Unsupported IoTDB type '$type'")
            }
        } catch (error: RuntimeException) {
            throw IllegalArgumentException("FIELD '$name' cannot be converted to $type", error)
        }
    }

    private fun decimal(value: JsonElement): BigDecimal {
        require(value.isJsonPrimitive && value.asJsonPrimitive.isNumber) { "value must be a JSON number" }
        return value.asBigDecimal
    }

    private fun parseBoolean(value: String): Boolean {
        require(value.equals("true", true) || value.equals("false", true)) { "value must be true or false" }
        return value.equals("true", true)
    }

    private fun toEpochMillis(value: JsonElement, zone: ZoneId): Long {
        if (value.isJsonPrimitive && value.asJsonPrimitive.isNumber) {
            return try {
                value.asBigDecimal.longValueExact()
            } catch (error: ArithmeticException) {
                throw IllegalArgumentException("Numeric timestamp must be an integer epoch-millisecond value", error)
            }
        }
        require(value.isJsonPrimitive && value.asJsonPrimitive.isString) {
            "Timestamp must be an epoch-millisecond number or ISO-8601 string"
        }
        val text = value.asString
        return try {
            Instant.parse(text).toEpochMilli()
        } catch (_: Exception) {
            try {
                OffsetDateTime.parse(text).toInstant().toEpochMilli()
            } catch (_: Exception) {
                try {
                    LocalDateTime.parse(text).atZone(zone).toInstant().toEpochMilli()
                } catch (_: Exception) {
                    try {
                        LocalDate.parse(text).atStartOfDay(zone).toInstant().toEpochMilli()
                    } catch (error: Exception) {
                        throw IllegalArgumentException("Timestamp '$text' is not a supported ISO-8601 value", error)
                    }
                }
            }
        }
    }

    private fun toIotdbTime(epochMillis: Long, precision: String): Long = when (precision.lowercase(Locale.ROOT)) {
        "ms" -> epochMillis
        "us" -> Math.multiplyExact(epochMillis, 1_000L)
        "ns" -> Math.multiplyExact(epochMillis, 1_000_000L)
        else -> throw IllegalArgumentException("Unsupported IoTDB timestamp precision '$precision'")
    }
}
