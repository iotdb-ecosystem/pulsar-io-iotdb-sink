# Pulsar IoTDB Table Sink

[English](README.md) | 中文

一个 Apache Pulsar IO sink 连接器，通过 REST Table v1 API（`/rest/table/v1/insertTablet`）把 JSON 消息写入 IoTDB 的 Table 模型数据库。

[![CI](https://github.com/iotdb-ecosystem/pulsar-io-iotdb-sink/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/iotdb-ecosystem/pulsar-io-iotdb-sink/actions/workflows/ci.yml)

## 功能说明

- 实现 Pulsar IO 的 `Sink<ByteArray>` 接口；每条记录必须带 `TARGET` 属性（不带限定的表名），并接受 `ACTION=INSERT`，其它动作会被拒绝。
- 把 JSON 负载转换成一次 Table `insertTablet` 请求：配置的时间戳字段变成 `timestamps`，`tagColumns` 变成 TAG 列，其余字段变成 FIELD 值。
- 只有端点返回 HTTP 成功且应用码为 `200` 时才确认记录；其它结果都会抛异常，交由 Pulsar 重新投递（至少一次语义）。
- 支持可选的 `fieldTypes` 类型覆盖、`timestampPrecision`（`ms`、`us`、`ns`）、用于本地 ISO 时间戳的 `timezone` 以及 HTTP 超时。

## 兼容性

| IoTDB 版本 | 数据模型 | 协议 | JDK |
|---|---|---|---|
| 2.x | Table | HTTP REST，Table v1（`/rest/table/v1/insertTablet`） | Java 8 及以上 |

- 使用 Kotlin 2.2 针对 Pulsar IO 2.8.0（`pulsar-io-core`、`pulsar-functions-api`）编写；由 Gson 解析负载。
- 打包为 Pulsar IO NAR，因此 sink 部署在 Pulsar 2.8 broker 旁边。

## 构建

前置条件：JDK 8 及以上、Maven 3.8 及以上。CI 使用 Temurin 8 构建。

```sh
git clone https://github.com/iotdb-ecosystem/pulsar-io-iotdb-sink.git
cd pulsar-io-iotdb-sink
mvn -B -ntp verify
```

构建产出 NAR 归档 `target/pulsar-io-iotdb-sink-2.8.0.nar`。

## 测试

```sh
mvn -B -ntp verify
```

5 个单元测试针对本地 HTTP 服务器运行 sink，其中的 `Record` 与 `SinkContext` 替身由 test 作用域的 `pulsar-client` 依赖构造；不需要 broker，也不需要 IoTDB 实例，这正是 CI 执行的命令。`IotdbSinkRemoteSmokeTest` 在未设置 `IOTDB_REST_URL`（以及可选的 `IOTDB_USERNAME`、`IOTDB_PASSWORD`）时跳过；设置后会写入一个唯一命名的数据库并在结束后删除。

## 配置

| 配置项 | 默认值 | 含义 |
|---|---|---|
| `restUrl` | 必填 | IoTDB REST 基础 URL，支持 HTTP 或 HTTPS |
| `database` | 必填 | 目标 Table 模型数据库 |
| `username`、`password` | 必填 | Basic 认证凭据 |
| `timestampColumn` | `timestamp` | 保存毫秒时间戳或 ISO-8601 时间戳的 JSON 字段 |
| `tagColumns` | `[]` | 映射为 TAG 列的 JSON 字段 |
| `fieldTypes` | `{}` | 可选的 JSON 字段到 IoTDB 类型映射，便于处理 null 值 |
| `timestampPrecision` | `ms` | `ms`、`us` 或 `ns` |
| `timezone` | `GMT+8` | 解析本地 ISO 时间戳使用的时区 |
| `connectTimeoutMs` | `10000` | HTTP 连接超时 |
| `readTimeoutMs` | `30000` | HTTP 读取超时 |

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

## 使用

```sh
pulsar-admin sinks create --name iotdb-table \
  --archive target/pulsar-io-iotdb-sink-2.8.0.nar \
  --inputs persistent://public/default/telemetry \
  --sink-config-file iotdb-sink.json
```

随后记录通过属性携带路由信息，通过 JSON 值携带数据：

```text
TARGET=readings
ACTION=INSERT
{"timestamp":"2026-11-19T09:15:00Z","device":"sensor-1","temperature":21.5,"note":null}
```

目标表必须已经存在，且 TAG 列与 FIELD 列兼容。投递语义为至少一次：如果网络结果不确定后 Pulsar 重试，同一时间戳可能被写入两次。

## 项目状态

上游候选项目。计划进入 Apache Pulsar IO 连接器目录；该目录的维护者欢迎接收本代码——请提交 issue，我们会转移代码或共同维护。

## 上游来源

本项目是 [`JueShanCoder/pulsar-io-tdengine`](https://github.com/JueShanCoder/pulsar-io-tdengine) 的 Apache IoTDB 对应实现，该上游是面向 TDengine 的数据管道集成。上游仓未声明可复用的开源协议，因此本项目是面向 Apache IoTDB 独立编写的实现，仅参考上游的功能范围与行为，不含上游代码。

## 许可证

Apache-2.0，详见 [LICENSE](LICENSE)。

Java 包名 `org.apache.pulsar.io.iotdb` 沿用 Pulsar IO 连接器命名约定，不代表 Apache 软件基金会拥有该项目，也不表示与之存在隶属关系。

