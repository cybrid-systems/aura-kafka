# Changelog

## 0.3.0（2026-12-07）

- 事务生产者（#12）：`kafka:tx-init` / `tx-begin` / `tx-commit` / `tx-abort` / `tx-send-offsets`；`tx-send-offsets` 把消费者当前位点与 group metadata 放进同一事务，支持 consume-transform-produce。CI 在 Kafka 3.7.2 / 3.9.1 上验证 abort 不可见、commit 恰好一次、位点随事务提交。
- 管理 API（#12）：`kafka:admin` + create/delete topic、alter/describe config、list/describe consumer groups；返回带 error code / message 的 alist。CI 用真实 broker 建题、改 `cleanup.policy`、查消费组、删题。
- Schema Registry（#12）：新模块 `aura-kafka/schema-registry`，经 `std/net` 实现 client、register、get-schema、subjects、versions、version、compatibility、check-compatibility；CI 用 `ci/mock_schema_registry.py` 跑协议测试。
- 版本 0.3.0；新增 `tests/admin_test.aura`、`tests/tx_test.aura`、`tests/schema_registry_test.aura`。

## 0.2.0（2026-12-07）

- 预编译 / 签名制品（#6）：`native/package.sh` 构建 `linux-x86_64-gnu`、`linux-arm64-gnu` 的 `tar.zst`（`libaura_kafka_ext.so` + `MANIFEST.json`，动态依赖 `librdkafka.so.1`）；release workflow 用 ed25519 签制品原始 SHA-256 并上传 Release；`tests/artifact_test.sh` 验证 `aura add` 下载、sha256、验签、`aura.lock`、加载，以及篡改 sha256 / 签名被拒。
- 压缩 / SASL / 幂等（#11）：`tests/conf_test.aura` 覆盖 gzip、lz4、zstd、snappy 往返，并用 `kafka:mock-push-errors` 注入 Produce 错误验证幂等生产者重试不重复；`tests/sasl_test.aura` 在 Kafka 3.9.1 SASL_PLAINTEXT/PLAIN 上做往返；CI 新增 SASL job。
- 包管理全链路（#9）：`run-tests.sh` 断言 `aura.lock`、无 `[allow-native]` 时拒绝加载并给出可查询错误；artifact 测试走本地索引的 lock / 验签 / 加载。
- 新增 `native/MANIFEST.json`、`native/package.sh`、`scripts/sign_artifact.py`、`scripts/sign_index_line.py`、`ci/sasl-client.properties`。

## 0.1.0（2026-12-06）

- librdkafka 绑定（aura_ext ABI 1）：消费者 / 消费组 / 批量 poll / 同步 commit，生产者 / flush / 投递报告。
- poll 在队列唤醒 fd 上 `wait_fd`，commit / flush 为 BLOCKING。
- mock 集群辅助函数、单测、客户端测试、10 万条 × 1 KiB 基准；CI 跑 mock 与 Kafka 3.7 / 3.9。
- 消息体零拷贝（#5）：原生 `poll_msgs` 一次返回消息向量列表（aura#5841），value 是指向 librdkafka 缓冲区的外部 bytes（aura#5842 `make_external_bytes`），不再可达时 release 回调里 `rd_kafka_message_destroy`，每条恰好一次；消费者句柄引用计数，最后一个 payload 释放后才 `rd_kafka_destroy`。旧 host 自动退回打包批次。新增 `kafka:released`。
