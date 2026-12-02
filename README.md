# aura-kafka

Aura 的 Kafka 客户端包。经 [aura_ext](https://github.com/cybrid-systems/aura/issues/5699) 绑定 [librdkafka](https://github.com/confluentinc/librdkafka)：用队列 fd 唤醒 fiber，批量消费与生产。不在 Aura 里重写消费组协议。

**状态：初始化阶段。** 尚未实现。设计与验收见 [cybrid-systems/aura#5706](https://github.com/cybrid-systems/aura/issues/5706)；总跟踪单 [aura#5691](https://github.com/cybrid-systems/aura/issues/5691)。`aura.toml` 字段是草案，以 [aura#5694](https://github.com/cybrid-systems/aura/issues/5694) 为准。

本包是三方包，由 cybrid-systems 维护，经 Aura 包管理器获取，与社区包机制相同。加载原生扩展需要应用在 aura.toml 中声明 `[allow-native]`，并在系统上提供 librdkafka（soname 与最低版本将写在制品清单里）。

目标平台：`linux-x86_64-gnu`、`linux-arm64-gnu`（含 openEuler）。预编译制品将放在本仓库的 GitHub Releases。

## 许可

[Apache License 2.0](LICENSE)
