# Changelog

## 0.1.0（未发布）

- librdkafka 绑定（aura_ext ABI 1）：消费者 / 消费组 / 批量 poll / 同步 commit，生产者 / flush / 投递报告。
- poll 在队列唤醒 fd 上 `wait_fd`，commit / flush 为 BLOCKING。
- mock 集群辅助函数、单测、客户端测试、10 万条 × 1 KiB 基准；CI 跑 mock 与 Kafka 3.7 / 3.9。
