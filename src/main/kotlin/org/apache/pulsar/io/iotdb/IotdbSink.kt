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

import com.google.gson.JsonParser
import org.apache.pulsar.functions.api.Record
import org.apache.pulsar.io.core.Sink
import org.apache.pulsar.io.core.SinkContext
import org.slf4j.LoggerFactory
import java.nio.charset.StandardCharsets

@Suppress("unused")
class IotdbSink : Sink<ByteArray> {
    private lateinit var sinkConfig: IotdbSinkConfig
    private lateinit var writer: IotdbRestWriter

    override fun open(config: MutableMap<String, Any?>, context: SinkContext) {
        sinkConfig = IotdbSinkConfig.from(config)
        writer = IotdbRestWriter(sinkConfig)
        LOGGER.info("IoTDB sink instance {} configured for database {}", context.instanceId, sinkConfig.database)
    }

    override fun close() {
    }

    override fun write(record: Record<ByteArray>) {
        val action = record.properties["ACTION"] ?: "INSERT"
        require(action.equals("INSERT", true)) {
            "IoTDB Table sink supports ACTION=INSERT only; received '$action'"
        }
        val target = record.properties["TARGET"]
            ?: throw IllegalArgumentException("Required property 'TARGET' for action '$action' not set")
        val entity = try {
            JsonParser.parseString(String(record.value, StandardCharsets.UTF_8))
        } catch (error: RuntimeException) {
            throw IllegalArgumentException("Pulsar message is not valid JSON", error)
        }
        writer.insert(IotdbPayload.build(sinkConfig, target, entity))
        record.ack()
    }

    companion object {
        private val LOGGER = LoggerFactory.getLogger(IotdbSink::class.java)
    }
}
