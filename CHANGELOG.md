# Changelog

## 0.1.0（2026-12-06）

- librdkafka 绑定（aura_ext ABI 1）：消费者 / 消费组 / 批量 poll / 同步 commit，生产者 / flush / 投递报告。
- poll 在队列唤醒 fd 上 `wait_fd`，commit / flush 为 BLOCKING。
- mock 集群辅助函数、单测、客户端测试、10 万条 × 1 KiB 基准；CI 跑 mock 与 Kafka 3.7 / 3.9。
- 消息体零拷贝（#5）：原生 `poll_msgs` 一次返回消息向量列表（aura#5841），value 是指向 librdkafka 缓冲区的外部 bytes（aura#5842 `make_external_bytes`），不再可达时 release 回调里 `rd_kafka_message_destroy`，每条恰好一次；消费者句柄引用计数，最后一个 payload 释放后才 `rd_kafka_destroy`。旧 host 自动退回打包批次。新增 `kafka:released`。
