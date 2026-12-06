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

## 测试与性能

```sh
AURA_INCLUDE=… native/build.sh
./run-tests.sh                                   # 解包单测 + mock 集群客户端测试 + 无授权被拒
KAFKA_BOOTSTRAP=127.0.0.1:9092 ./run-tests.sh   # 客户端测试改连真实 broker
AURA_KAFKA_BENCH=1 ./run-tests.sh               # 再加 10 万条 × 1 KiB 吞吐
```

`run-tests.sh` 会在临时目录建一个依赖本仓库（path 依赖 + `[allow-native]`）的应用再运行测试。CI 跑 mock 集群和 Kafka 3.7 / 3.9 两个 broker。

10 万条 × 1 KiB，mock 集群 64 分区，解释器（x86-64，8 核，Aura main 4036d23b1）：

| 阶段 | 耗时 | 吞吐 | 每条 |
|---|---|---|---|
| 生产（send + flush） | 7.1 s | 1.4 万条/s | 71 µs |
| 消费 + 拆成 alist | 28.4 s | 3.5 千条/s | 284 µs |
| 只算 poll 边界（原生取消息 + 打包 + 一次字符串拷贝） | 1.1 s | 8.9 万条/s | 11.3 µs |

时间主要花在 Aura 侧逐字段拆分（解释器每次调用约 2 µs，见 [aura#5838](https://github.com/cybrid-systems/aura/issues/5838)）。

## 现有限制

- 消息体不是零拷贝：host API 的 `make_bytes` 返回的是 blob 编号而不是 Aura bytes，也没有带 release 回调的外部 bytes 构造（[aura#5842](https://github.com/cybrid-systems/aura/issues/5842)）。现在一批消息打包成一个字节串返回，Aura 侧再拆；bytes 类型的 key / value 发送时先转十六进制。
- 不能直接返回消息向量：host API 没有混合值 vector / list 构造（[aura#5841](https://github.com/cybrid-systems/aura/issues/5841)）。
- 还没有预编译 / 签名的原生制品，需要本地编译；包管理器也还不会把解包后的原生库路径交给 `ext:load`，所以用 `AURA_KAFKA_EXT` 指定。
- mock 集群每个分区最多保留 5 MiB，超过会丢最早的消息；离开消费组的成员要等 session 超时才被移除（测试里设了 `session.timeout.ms=6000`）。

## 许可

[Apache License 2.0](LICENSE)
