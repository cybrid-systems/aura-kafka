# aura-kafka

Aura 的 Kafka 客户端包。经 aura_ext 绑定系统的 [librdkafka](https://github.com/confluentinc/librdkafka)，不在 Aura 里重写消费组协议。

- 消费者：订阅、消费组、批量 `kafka:poll`、同步 `kafka:commit`（默认关闭自动提交）
- 生产者：`kafka:send`（队列满时自动重试）、`kafka:flush`、投递成功 / 失败计数
- `kafka:poll` 等在消费队列的唤醒 fd 上（`wait_fd`）：当前 fiber 挂起，同一进程里其他 fiber 照常运行；`commit` / `flush` 标为 BLOCKING，从调度 fiber 调用时走 offload 池
- 测试用 librdkafka 自带的进程内 mock 集群，不需要 broker

设计与验收见 [aura#5706](https://github.com/cybrid-systems/aura/issues/5706)，总跟踪 [aura#5691](https://github.com/cybrid-systems/aura/issues/5691)。

## 安装

需要系统 librdkafka（≥ 2.0；Debian / Ubuntu：`librdkafka-dev`）和 Aura 的 `aura_ext.h`：

```sh
AURA_INCLUDE=/path/to/aura/include native/build.sh     # → native/libaura_kafka_ext.so
```

应用的 aura.toml：

```toml
[dependencies]
aura-kafka = { path = "../aura-kafka" }

[allow-native]
aura-kafka = true      # 原生代码完全受信，跑在 Aura 沙箱之外
```

运行时授予 `network` 和 `ffi`：`aura run --grant network,ffi main.aura`。没有授权时加载原生部分会被拒（`effect-denied`）。原生库路径默认是工作目录下的 `native/libaura_kafka_ext.so`，可用 `AURA_KAFKA_EXT` 或 `(kafka:load "/path/libaura_kafka_ext.so")` 指定。

## 用法

```scheme
(require "aura-kafka/kafka" all:)

(define p (kafka:producer '(("bootstrap.servers" . "127.0.0.1:9092"))))
(kafka:send p "orders" "k1" "hello")            ; key / value：字符串、bytes 或 #f
(kafka:flush p 5000)                             ; => 仍在队列里的条数

(define c (kafka:consumer '(("bootstrap.servers" . "127.0.0.1:9092")
                            ("group.id" . "billing")
                            ("auto.offset.reset" . "earliest"))
                          '("orders")))
(kafka:poll c 500 1000)   ; 最多 500 条，最多等 1 秒
;; => (((topic . "orders") (partition . 0) (offset . 0) (timestamp . 1765…)
;;      (key . <bytes "k1">) (value . <bytes "hello">)) …)
(kafka:commit c)          ; 提交已消费到的位置
(kafka:close c) (kafka:close p)
```

配置项是 librdkafka 的原样属性（`("key" . "value")`）。消费错误作为 `((error . code) (message . text) (topic . …) (partition . …))` 混在结果里返回。

### 事务、管理 API、Schema Registry

```scheme
;; 事务生产者（transactional.id 必填）；读端用 isolation.level=read_committed
(define p (kafka:producer '(("bootstrap.servers" . "127.0.0.1:9092")
                            ("transactional.id" . "billing-1")
                            ("transaction.timeout.ms" . "10000"))))
(kafka:tx-init p 30000)
(kafka:tx-begin p)
(kafka:send p "orders" #f "only-if-committed")
(kafka:tx-commit p 30000)

;; 管理 API：建题 / 改配置 / 查消费组
(define a (kafka:admin '(("bootstrap.servers" . "127.0.0.1:9092"))))
(kafka:admin-create-topic a "orders" 3 1 '(("cleanup.policy" . "compact")))
(kafka:admin-alter-config a "topic" "orders" '(("cleanup.policy" . "delete")))
(kafka:admin-groups a)

;; Schema Registry（新模块）
(require "aura-kafka/schema-registry" all:)
(define sr (schema-registry:client "http://127.0.0.1:8081"))
(schema-registry:register! sr "orders-value" "{\"type\":\"string\"}")
(schema-registry:get-schema sr 1)
```

`tests/tx_test.aura` 在真实 broker 上验证 abort 对 `read_committed` 不可见、commit 恰好一次、`tx-send-offsets` 后同组从已提交位点继续；`tests/admin_test.aura` 建题、改 `cleanup.policy`、列/查消费组、删题。Schema Registry 的协议测试在 `tests/schema_registry_test.aura`，CI 用 `ci/mock_schema_registry.py`。

### 压缩、SASL、幂等

```scheme
;; 压缩：gzip / lz4 / zstd / snappy，往返后 payload 不变
(kafka:producer '(("bootstrap.servers" . "127.0.0.1:9092")
                  ("compression.type" . "zstd")))

;; 幂等生产者：重试不重复写入
(kafka:producer '(("bootstrap.servers" . "127.0.0.1:9092")
                  ("enable.idempotence" . "true")
                  ("acks" . "all")))

;; SASL PLAIN（SASL_PLAINTEXT）
(kafka:consumer '(("bootstrap.servers" . "127.0.0.1:9093")
                  ("group.id" . "billing")
                  ("security.protocol" . "SASL_PLAINTEXT")
                  ("sasl.mechanism" . "PLAIN")
                  ("sasl.username" . "admin")
                  ("sasl.password" . "admin-secret"))
                '("orders"))
```

`tests/conf_test.aura` 在 mock 集群上跑四种压缩编码，并用 `kafka:mock-push-errors` 让前三个 Produce 请求失败（`NOT_LEADER_OR_FOLLOWER`），确认幂等生产者重试后仍只有 50 条。`tests/sasl_test.aura` 在 CI 的 Kafka 3.9.1 SASL_PLAINTEXT/PLAIN broker 上做一次生产 / 消费往返。

## 函数

| 函数 | 说明 |
|---|---|
| `(kafka:consumer conf topics)` | 建消费者并订阅 |
| `(kafka:poll c max timeout-ms)` | 一批消息（alist 列表）；key / value 为 bytes 或 `#f` |
| `(kafka:poll-raw c max timeout-ms)` / `(kafka:unpack b)` / `(kafka:batch-count b)` | 不拆分的打包批次及其拆分 |
| `(kafka:commit c)` | 同步提交，返回 `#t` |
| `(kafka:producer conf)` / `(kafka:send p topic key value)` / `(kafka:flush p ms)` | 生产 |
| `(kafka:delivered p)` / `(kafka:failed p)` | 投递报告计数 |
| `(kafka:close h)` | 关闭（消费者会先离开消费组） |
| `(kafka:mock-cluster n)` / `(kafka:mock-bootstraps m)` / `(kafka:mock-topic m topic parts)` | 测试用 mock 集群 |
| `(kafka:mock-push-errors m api-key count error-code)` | 测试用：让接下来 count 个协议请求失败（Produce=0） |
| `(kafka:admin conf)` | 管理 API 句柄（`kafka:close` 关闭） |
| `(kafka:admin-create-topic a topic parts replication [configs] [timeout])` | 建题；返回 `((error . code) (topic . name) (message . text))` 列表 |
| `(kafka:admin-delete-topic a topic [timeout])` | 删题 |
| `(kafka:admin-alter-config a type name configs [timeout])` | 改配置（type: `"topic"` / `"broker"` / `"group"`） |
| `(kafka:admin-describe-config a type name [timeout])` | 查配置，返回每个资源的 configs alist |
| `(kafka:admin-groups a [timeout])` | 列消费组（group / state / type / simple） |
| `(kafka:admin-describe-group a group [timeout])` | 查消费组状态、assignor、成员 |
| `(kafka:tx-init p [timeout])` | 初始化事务生产者（conf 需 `transactional.id`） |
| `(kafka:tx-begin p)` / `(kafka:tx-commit p [timeout])` / `(kafka:tx-abort p [timeout])` | 事务边界 |
| `(kafka:tx-send-offsets p c [timeout])` | 把消费者当前位点放进同一事务 |

## 预编译制品与验签

`native/package.sh` 产出 `aura-kafka-<version>-<target>.tar.zst`：里面的 `libaura_kafka_ext.so` 动态链接系统 `librdkafka.so.1`（`MANIFEST.json` 声明该 soname 与 ABI），不把 librdkafka 打进制品。目标为 `linux-x86_64-gnu`、`linux-arm64-gnu`。

推 `v*` tag 会触发 `.github/workflows/release.yml`：两个目标各自构建、用 ed25519 签原始 SHA-256（`scripts/sign_artifact.py`），把 `.tar.zst`、`.sig.json` 和合并后的 `native-index.json` 上传到该 tag 的 GitHub Release。`native-index.json` 的每一项就是索引行 `native` 数组的元素（`target`、`url`、`sha256`、`sig`、`key`）。

```sh
AURA_INCLUDE=/path/to/aura/include RDKAFKA_INCLUDE=/usr/include \
  native/package.sh --target linux-arm64-gnu --dest dist
python3 scripts/sign_artifact.py --key-file key.pem --url-base "$URL" dist/*.tar.zst
python3 scripts/sign_index_line.py --key-file key.pem line.json   # 索引行 sig
```

`aura add` 从索引取 `native` 条目，下载后比对 sha256、验签，写进 `aura.lock`；`aura run` 再按 lock 校验主机目标的制品。`tests/artifact_test.sh` 用临时 ed25519 密钥和本地索引走完整条链路（`aura add` → lock → 加载 → mock 生产），并验证篡改 sha256 / 签名会被拒绝。

当前 Aura 还没把解包后的 `.so` 路径传给 `ext:load`，应用需用 `AURA_KAFKA_EXT` 指向缓存里的 `libaura_kafka_ext.so`；测试脚本会从 `~/.aura/pkg` 找到它。

## 测试与性能

```sh
AURA_INCLUDE=… RDKAFKA_INCLUDE=/usr/include native/build.sh
./run-tests.sh                                   # 解包 / 客户端 / conf / 制品验签加载 / 无 [allow-native] 被拒
KAFKA_BOOTSTRAP=127.0.0.1:9092 ./run-tests.sh   # 客户端测试改连真实 broker
AURA_KAFKA_BENCH=1 ./run-tests.sh               # 再加 10 万条 × 1 KiB 吞吐
KAFKA_SASL=1 KAFKA_BOOTSTRAP=127.0.0.1:9093 \
  KAFKA_SASL_USERNAME=admin KAFKA_SASL_PASSWORD=admin-secret ./run-tests.sh   # 只跑 SASL
```

`run-tests.sh` 会在临时目录建一个依赖本仓库（path 依赖 + `[allow-native]`）的应用再运行测试；`tests/artifact_test.sh` 另建本地索引，验证 `aura add` 的下载、sha256、ed25519 验签、`aura.lock` 和实际加载。制品测试需要 `patchelf`、`openssl`、`jq`、`zstd`。`KAFKA_BOOTSTRAP` 设置时额外跑事务与管理 API 测试；`SCHEMA_REGISTRY_URL` 设置时跑 Schema Registry 测试。CI 跑 mock 集群（含 mock schema registry）、Kafka 3.7 / 3.9 两个 broker（含事务/管理），以及 Kafka 3.9.1 的 SASL_PLAINTEXT/PLAIN。

10 万条 × 1 KiB，mock 集群 64 分区，解释器（x86-64，8 核，Aura main ab9f0566a）：

| 阶段 | 耗时 | 吞吐 | 每条 |
|---|---|---|---|
| 生产（send + flush） | 5.5 s | 1.8 万条/s | 55 µs |
| 消费 + 转 alist（零拷贝 value） | 1.6 s | 6.3 万条/s | 16.0 µs |
| 只算 poll 边界（旧的打包路径，对照） | 1.1 s | 8.9 万条/s | 11.2 µs |

`poll` 直接返回消息向量列表（[aura#5841](https://github.com/cybrid-systems/aura/issues/5841)），消息体是 `make_external_bytes` 包着的 librdkafka 缓冲区，不拷贝；Aura 侧 bytes 被回收时 release 回调才调用 `rd_kafka_message_destroy`（[aura#5842](https://github.com/cybrid-systems/aura/issues/5842)）。旧版逐字段拆包是 284 µs/条。

### 所有权

- 消息 value 引用 librdkafka 内部缓冲区，存活期由 Aura GC 决定；长期持有 value 会让对应消息一直占用 librdkafka 内存。需要长期保存时请复制一份。
- `kafka:close` 不会等未释放的消息：客户端引用计数归零（最后一条消息被回收）后才真正 `rd_kafka_destroy`。
- `kafka:released` 返回已释放的消息数，便于排查泄漏。
- host 不支持 `make_external_bytes` 的旧版 Aura 上自动退回打包路径。

## 现有限制

- bytes 类型的 key / value 发送时先转十六进制。
- Aura 还没把解包后的原生库路径交给 `ext:load`，应用用 `AURA_KAFKA_EXT` 指定缓存里的 `.so`（制品本身已按 lock 验签）。
- mock 集群每个分区最多保留 5 MiB，超过会丢最早的消息；离开消费组的成员要等 session 超时才被移除（测试里设了 `session.timeout.ms=6000`）。


## 许可

[Apache License 2.0](LICENSE)
