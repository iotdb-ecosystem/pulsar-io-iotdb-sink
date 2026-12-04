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

import com.google.gson.Gson
import com.google.gson.JsonObject
import org.apache.pulsar.io.core.annotations.FieldDoc
import java.net.URI
import java.time.ZoneId
import java.util.Locale

data class IotdbSinkConfig(
    @FieldDoc(required = true, defaultValue = "", sensitive = false, help = "IoTDB REST service base URL")
    val restUrl: String,

    @FieldDoc(required = true, defaultValue = "", help = "IoTDB Table model database")
    val database: String,

    @FieldDoc(required = false, defaultValue = "table", help = "IoTDB data model: table or tree")
    val model: String = "table",

    @FieldDoc(required = true, defaultValue = "", sensitive = true, help = "IoTDB REST username")
    val username: String,

    @FieldDoc(required = true, defaultValue = "", sensitive = true, help = "IoTDB REST password")
    val password: String,

    @FieldDoc(required = false, defaultValue = "timestamp", help = "JSON field containing epoch milliseconds or an ISO-8601 timestamp")
    val timestampColumn: String,

    @FieldDoc(required = false, defaultValue = "[]", help = "JSON fields mapped to IoTDB TAG columns")
    val tagColumns: List<String>,

    @FieldDoc(required = false, defaultValue = "{}", help = "Optional JSON field-to-IoTDB type mapping, useful for nullable values")
    val fieldTypes: Map<String, String>,

    @FieldDoc(required = false, defaultValue = "ms", help = "IoTDB timestamp precision: ms, us, or ns")
    val timestampPrecision: String,

    @FieldDoc(required = false, defaultValue = "GMT+8", help = "Timezone used for local ISO timestamps")
    val timezone: String,

    @FieldDoc(required = false, defaultValue = "10000", help = "HTTP connect timeout in milliseconds")
    val connectTimeoutMs: Int,

    @FieldDoc(required = false, defaultValue = "30000", help = "HTTP read timeout in milliseconds")
    val readTimeoutMs: Int,
) {
    fun validate(): IotdbSinkConfig {
        val uri = try {
            URI.create(restUrl.trimEnd('/'))
        } catch (error: IllegalArgumentException) {
            throw IllegalArgumentException("restUrl must be a valid HTTP or HTTPS URL", error)
        }
        require(uri.scheme?.equals("http", true) == true || uri.scheme?.equals("https", true) == true) {
            "restUrl must use HTTP or HTTPS"
        }
        require(!uri.host.isNullOrBlank() && uri.userInfo == null && uri.query == null && uri.fragment == null) {
            "restUrl must contain a host and must not embed credentials, a query, or a fragment"
        }
        require(model.equals("table", true) || model.equals("tree", true)) {
            "model must be table or tree"
        }
        if (model.equals("table", true)) {
            require(isIdentifier(database)) { "database must be a simple IoTDB Table database identifier" }
        } else {
            require(isTreePath(database)) { "database must be a root-qualified IoTDB Tree path" }
            require(tagColumns.isEmpty()) { "tagColumns is only supported in table model" }
        }
        require(username.isNotBlank()) { "username is required" }
        require(password.isNotEmpty()) { "password is required" }
        require(isIdentifier(timestampColumn)) { "timestampColumn must be a simple JSON field name" }
        val normalizedTags = tagColumns.map { it.lowercase(Locale.ROOT) }
        require(normalizedTags.distinct().size == normalizedTags.size) { "tagColumns contains duplicate names" }
        require(normalizedTags.none { it == timestampColumn.lowercase(Locale.ROOT) }) {
            "timestampColumn cannot also be a TAG"
        }
        require(tagColumns.all(::isIdentifier)) { "tagColumns must contain simple identifiers" }
        require(fieldTypes.keys.all(::isIdentifier)) { "fieldTypes keys must be simple identifiers" }
        val normalizedTypes = fieldTypes.keys.map { it.lowercase(Locale.ROOT) }
        require(normalizedTypes.distinct().size == normalizedTypes.size) {
            "fieldTypes contains case-insensitive duplicates"
        }
        require(fieldTypes.keys.none { it.equals(timestampColumn, true) || tagColumns.any { tag -> tag.equals(it, true) } }) {
            "fieldTypes can only define non-TAG data fields"
        }
        val allowedTypes = setOf("BOOLEAN", "INT32", "INT64", "FLOAT", "DOUBLE", "STRING")
        require(fieldTypes.values.all { it.uppercase(Locale.ROOT) in allowedTypes }) {
            "fieldTypes values must be BOOLEAN, INT32, INT64, FLOAT, DOUBLE, or STRING"
        }
        require(timestampPrecision.lowercase(Locale.ROOT) in setOf("ms", "us", "ns")) {
            "timestampPrecision must be ms, us, or ns"
        }
        try {
            ZoneId.of(timezone)
        } catch (error: Exception) {
            throw IllegalArgumentException("timezone must be a valid Java time-zone ID", error)
        }
        require(connectTimeoutMs in 1..600000) { "connectTimeoutMs must be between 1 and 600000" }
        require(readTimeoutMs in 1..600000) { "readTimeoutMs must be between 1 and 600000" }
        return this
    }

    fun baseUrl(): String = restUrl.trimEnd('/')

    companion object {
        private val gson = Gson()

        fun from(values: Map<String, Any?>): IotdbSinkConfig {
            val json = gson.toJsonTree(values).asJsonObject
            return IotdbSinkConfig(
                restUrl = json.string("restUrl"),
                database = json.string("database"),
                model = json.string("model", "table"),
                username = json.string("username"),
                password = json.string("password"),
                timestampColumn = json.string("timestampColumn", "timestamp"),
                tagColumns = json.stringList("tagColumns"),
                fieldTypes = json.stringMap("fieldTypes"),
                timestampPrecision = json.string("timestampPrecision", "ms"),
                timezone = json.string("timezone", "GMT+8"),
                connectTimeoutMs = json.int("connectTimeoutMs", 10000),
                readTimeoutMs = json.int("readTimeoutMs", 30000),
            ).validate()
        }

        internal fun isIdentifier(value: String): Boolean = value.matches(Regex("[A-Za-z_][A-Za-z0-9_]*"))

        internal fun isTreePath(value: String): Boolean =
            value.split('.').let { parts -> parts.size >= 2 && parts.first() == "root" && parts.all(::isIdentifier) }

        private fun JsonObject.string(name: String, default: String? = null): String {
            val value = get(name)
            if (value == null || value.isJsonNull) return default
                ?: throw IllegalArgumentException("Required IoTDB sink setting '$name' is missing")
            return value.asString
        }

        private fun JsonObject.stringList(name: String): List<String> {
            val value = get(name) ?: return emptyList()
            require(value.isJsonArray) { "$name must be an array of strings" }
            return value.asJsonArray.map { it.asString }
        }

        private fun JsonObject.stringMap(name: String): Map<String, String> {
            val value = get(name) ?: return emptyMap()
            require(value.isJsonObject) { "$name must be an object of field names to IoTDB types" }
            return value.asJsonObject.entrySet().associate { it.key to it.value.asString }
        }

        private fun JsonObject.int(name: String, default: Int): Int {
            val value = get(name) ?: return default
            require(value.isJsonPrimitive && value.asJsonPrimitive.isNumber) { "$name must be an integer" }
            return value.asInt
        }
    }
}
