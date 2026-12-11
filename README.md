# Pulsar IoTDB Table Sink

English | [中文](README_ZH.md)

An Apache Pulsar IO sink connector that writes JSON messages into an IoTDB Table-model database through the REST Table v1 API (`/rest/table/v1/insertTablet`).

[![CI](https://github.com/iotdb-ecosystem/pulsar-io-iotdb-sink/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/iotdb-ecosystem/pulsar-io-iotdb-sink/actions/workflows/ci.yml)

## What it does

- Implements the Pulsar IO `Sink<ByteArray>` interface; every record must carry the property `TARGET` (an unqualified table name) and accepts `ACTION=INSERT`, other actions are rejected.
- Turns the JSON payload into one Table `insertTablet` request: the configured timestamp field becomes `timestamps`, `tagColumns` become TAG columns and the remaining fields become FIELD values.
- Acknowledges a record only when the endpoint returns HTTP success with application code `200`; any other outcome throws so Pulsar redelivers the message (at-least-once).
- Applies optional `fieldTypes` overrides, a `timestampPrecision` of `ms`, `us` or `ns`, a `timezone` for local ISO timestamps and HTTP timeouts.

## Compatibility

| IoTDB version | Data model | Protocol | JDK |
|---|---|---|---|
| 2.x | Table | HTTP REST, Table v1 (`/rest/table/v1/insertTablet`) | Java 8 or newer |

- Written in Kotlin 2.2 against Pulsar IO 2.8.0 (`pulsar-io-core`, `pulsar-functions-api`); Gson parses the payload.
- Packaged as a Pulsar IO NAR, so the sink is deployed next to a Pulsar 2.8 broker.

## Build

Prerequisites: a JDK 8 or newer and Maven 3.8 or newer. CI builds with Temurin 8.

```sh
git clone https://github.com/iotdb-ecosystem/pulsar-io-iotdb-sink.git
cd pulsar-io-iotdb-sink
mvn -B -ntp verify
```

The build produces the NAR archive `target/pulsar-io-iotdb-sink-2.8.0.nar`.

## Test

```sh
mvn -B -ntp verify
```

Five unit tests run the sink against a local HTTP server, with `Record` and `SinkContext` doubles built on the test-scope `pulsar-client` dependency; no broker and no IoTDB instance are needed, and this is exactly the command CI runs. `IotdbSinkRemoteSmokeTest` is skipped unless `IOTDB_REST_URL` (optionally `IOTDB_USERNAME` and `IOTDB_PASSWORD`) points at a live server; it then writes to a uniquely named database and drops it again.

## Configuration

| Key | Default | Meaning |
|---|---|---|
| `restUrl` | required | IoTDB REST base URL, HTTP or HTTPS |
| `database` | required | Target table-model database |
| `username`, `password` | required | Basic-auth credentials |
| `timestampColumn` | `timestamp` | JSON field with epoch milliseconds or an ISO-8601 timestamp |
| `tagColumns` | `[]` | JSON fields mapped to TAG columns |
| `fieldTypes` | `{}` | Optional JSON field to IoTDB type mapping, useful for nullable values |
| `timestampPrecision` | `ms` | `ms`, `us` or `ns` |
| `timezone` | `GMT+8` | Timezone used for local ISO timestamps |
| `connectTimeoutMs` | `10000` | HTTP connect timeout |
| `readTimeoutMs` | `30000` | HTTP read timeout |

```json
{
  "restUrl": "http://iotdb:18080",
  "database": "telemetry",
  "username": "root",
  "password": "replace-me",
  "timestampColumn": "timestamp",
  "tagColumns": ["device"],
  "fieldTypes": {"note": "STRING"},
  "timestampPrecision": "ms",
  "timezone": "UTC"
}
```

## Usage

```sh
pulsar-admin sinks create --name iotdb-table \
  --archive target/pulsar-io-iotdb-sink-2.8.0.nar \
  --inputs persistent://public/default/telemetry \
  --sink-config-file iotdb-sink.json
```

A record then carries its routing information as properties and its data as a JSON value:

```text
TARGET=readings
ACTION=INSERT
{"timestamp":"2026-11-19T09:15:00Z","device":"sensor-1","temperature":21.5,"note":null}
```

The table must exist with compatible TAG and FIELD columns. Delivery is at least once: if Pulsar retries after an uncertain network outcome, the same timestamp can be written twice.

## Project status

Upstream candidate. Intended for the Apache Pulsar IO connector catalog; maintainers of that catalog are welcome to adopt this code — open an issue and we will transfer or co-maintain it.

## Provenance

This project is the Apache IoTDB counterpart of [`JueShanCoder/pulsar-io-tdengine`](https://github.com/JueShanCoder/pulsar-io-tdengine), a TDengine sink integration. The upstream repository publishes no reusable license, so this is an independent implementation written for Apache IoTDB and referenced for scope and behaviour only; no upstream code is included.

## License

Apache-2.0. See [LICENSE](LICENSE).

The Java package `org.apache.pulsar.io.iotdb` follows the Pulsar IO connector naming convention and does not indicate
ownership by or affiliation with the Apache Software Foundation.

