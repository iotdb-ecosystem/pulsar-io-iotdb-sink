# Pulsar IoTDB Table Sink

This Pulsar sink writes JSON messages to an existing IoTDB Table database through the Table REST v1 API. It validates the message shape and maps fields to TAG and FIELD columns before sending an insert request. Records are acknowledged only when the REST endpoint returns HTTP success and application code `200`; failed writes throw so Pulsar can redeliver them.

## Build and test

Requirements: JDK 8 or later, Maven, and access to Maven Central.

```sh
mvn clean verify
```

The build produces a `.nar` archive under `target/`.

## Configuration

The sink requires `restUrl`, `database`, `username`, and `password`. Optional settings select the timestamp field, TAG columns, explicit field types, timestamp precision, timezone for local ISO timestamps, and HTTP timeouts. See `src/main/kotlin/org/apache/pulsar/io/iotdb/IotdbSinkConfig.kt` for defaults and validation rules.

Each record must have the `TARGET` property set to an unqualified table name. `ACTION` defaults to `INSERT`; other actions are rejected. The message value must be a JSON object with the configured timestamp field and at least one data field. A table with compatible TAG and FIELD columns must exist before the sink starts.

Example configuration:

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

Example record:

```text
TARGET=readings
ACTION=INSERT
{"timestamp":"2026-11-19T09:15:00Z","device":"sensor-1","temperature":21.5,"note":null}
```

## Live verification

The unit tests use a local HTTP server and do not require a database. The optional round-trip smoke test uses a uniquely named database and cleans it up after the test. Configure `IOTDB_REST_URL`, and optionally `IOTDB_USERNAME` and `IOTDB_PASSWORD`, before running it.

```sh
mvn -Dtest=IotdbSinkRemoteSmokeTest test
```

Delivery is at least once. If Pulsar retries a message after an uncertain network outcome, the same timestamp may be written again.
