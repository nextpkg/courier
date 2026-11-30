# Courier MQ

**基于 Apache Thrift 的 Go RPC 框架，支持通过 NATS、Kafka 进行服务调用。**

Courier 根据 Thrift 接口生成强类型客户端，通过消息系统传递请求和回复，并提供超时控制与并发限制；业务代码负责接口定义和方法实现，框架负责消息订阅与请求关联，另提供进程内传输用于本地开发和测试。

## 适用场景

- **适合**：Go 服务之间需要通过 NATS 或 Kafka 完成请求—回复调用，并希望使用生成的强类型客户端；也可用内存传输做本地开发和测试。
- **调用方式**：直接调用 `client.Get(ctx, ...)` 等待结果；需要与其他工作并行时，可使用异步方法。
- **环境要求**：Go 1.27.4+；接入业务接口需安装 Thrift 0.25.0 编译器；跨进程运行需自行准备和配置 NATS 或 Kafka。
- **关键限制**：只支持一次请求对应一个最终结果，不支持流式 RPC，也不提供持久化任务状态或跨客户端重启的结果恢复；不保证业务恰好执行一次，有副作用的方法需要实现幂等。

如果只需要直接网络 RPC、无需经过消息系统，Courier 会增加 Broker 的部署和运维成本；它也不替代业务事件订阅或持久化任务队列。

## 工作原理

```mermaid
flowchart LR
    C[Go 客户端] -->|方法调用| CC[Courier]
    CC -->|请求| MQ[NATS / Kafka / 内存]
    MQ -->|请求| CS[Courier 服务端]
    CS --> H[业务方法]
    H -->|返回值或异常| CS
    CS -->|回复| MQ
    MQ -->|回复| CC
    CC -->|调用结果| C
```

Thrift 定义接口并编解码参数和结果，Courier 用请求标识匹配回复；业务方法无需感知底层消息路由，传输配置在应用启动时完成，详见 [架构与传输语义](docs/ARCHITECTURE.md)。

## 快速开始

准备 Go **1.27.4 或以上**和 Git，执行：

```sh
git clone https://github.com/nextpkg/courier.git
cd courier
CGO_ENABLED=0 go run ./examples/cmd/memory-demo
```

预期输出：

```text
result: id=order-42 source=Orders values=[1 2 3]
```

示例在同一进程中启动 Orders 服务并调用 `Get`，完成后自动关闭资源并退出；无需安装 Broker 或 Thrift 编译器，生成代码已包含在仓库中。

其中的核心调用如下（省略错误处理和资源关闭，完整代码见 [memory-demo](examples/cmd/memory-demo/main.go)）：

```go
server, err := demo.ListenOrders(ctx, bus, &handlers.Orders{})
client, conn, err := demo.DialOrders(ctx, bus)
result, err := client.Get(ctx, "order-42", 0)
```

内存传输只用于同一进程；需要独立服务端和客户端时，按 [NATS / Kafka 示例](docs/EXAMPLES.md) 运行。

## 业务接入

**定义 `.thrift` → 生成 Go 代码 → 实现 handler → `Listen` 启动服务 → `Dial` 后调用业务方法。**

服务端与客户端共享生成的接口代码，客户端不需要引入 handler；完整依赖安装、两条生成命令和可运行 `main.go` 见 [从零创建 Hello 服务](docs/GETTING-STARTED.md)。

## 技术手册

手册对应当前检出版本；接入教程固定使用已发布版本（核心 `v1.0.2`，各传输适配器 `v1.0.1`），仅主分支提供的功能在对应手册中单独标明。

| 主题 | 文档 |
| --- | --- |
| 业务接口接入 | [接入教程](docs/GETTING-STARTED.md) |
| 跨进程示例部署 | [NATS / Kafka 示例](docs/EXAMPLES.md) |
| 原理、调用语义、超时及传输差异 | [架构与传输语义](docs/ARCHITECTURE.md) |
| 二进制线格式、字段校验与缓冲所有权 | [协议规范](docs/BINARY_ENVELOPE.md) |
| 依赖版本、模块结构与代码生成 | [依赖与生成工具](docs/DEPENDENCIES.md) |
| Kafka topic、消费组与故障处理 | [Kafka 路由与资源配置](docs/KAFKA.md) |
| Kafka 并发、worker 与资源取舍 | [容量规划](docs/KAFKA-CAPACITY.md) |
| 测试分层、运行命令与故障验证 | [测试说明](docs/TESTING.md) |
| 优化历程、性能图表与测量条件 | [性能优化记录](docs/benchmarks/README.md) |

## 代码检查与 Lint

安装 [golangci-lint v2.15.0](https://github.com/golangci/golangci-lint/releases/tag/v2.15.0)（需使用 Go 1.27 及以上版本构建），然后在仓库根目录执行一次 `make install-hooks` 安装提交前检查钩子。`pre-commit` 钩子会在每次提交前运行 `make check`，遇到格式、导入顺序或 lint 错误时阻止提交；如仓库已存在 `pre-commit` 钩子，脚本不会覆盖它，请手动将 `make check` 加入其中。CI 同样会对每个 PR 和 `main` 分支推送运行 `make check`。

- `make fmt`：运行 `gofmt`、`goimports` 和 `gci`（导入按标准库、第三方包、Courier 内部包分组），修改后重新暂存。
- `make fmt-check`：仅检查格式与导入顺序，不改动文件。
- `make lint`：仅运行静态检查；`make check` 同时运行格式检查与静态检查。
- 如二进制不在 `PATH` 中，可通过 `GOLANGCI_LINT=/path/to/golangci-lint make check` 指定路径，入口脚本会校验版本号。

检查范围覆盖核心、`transport/memory`、`transport/nats`、`transport/kafka` 与 `examples` 全部模块及测试文件，先以默认构建标签运行，再以 `--build-tags integration` 运行（仅做静态分析，不启动 Broker）。检查规则涵盖错误处理、`go vet`、无效赋值、`staticcheck`、未使用代码与 `testify` 用法；仅带有标准 Go 生成标记的生成代码会被豁免。
