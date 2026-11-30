# Kafka 路由、资源与故障语义

实现使用 franz-go v1.22.2 和匹配的 kmsg v1.15.0；源码在 `transport/kafka`，部署工具在 `examples/brokeradmin`，集成测试位于 `examples/kafka/*_test.go`。

首次运行请先完成 [Kafka 示例](EXAMPLES.md#kafka)；本文供部署与运维查阅，参数的容量选择依据见 [容量规划](KAFKA-CAPACITY.md)。

并发与阶段耗时数据见 [Kafka 网关并发测量](benchmarks/README.md)，其中注明测量版本和条件。

## 部署模型

下图为默认直读模式；消费组回复网关见后文 [嵌入式回复路由](#嵌入式回复路由)。

客户端通过服务名调用，不指定服务实例；同服务的多个副本加入同一消费组，由 Kafka 分区分配决定接收请求的副本，分区内的 worker 可并发执行，因此不保证业务完成顺序。

```mermaid
flowchart LR
    C[3 个独立 Client session] --> O[Orders 请求 topic：3 分区]
    C --> I[Inventory 请求 topic：3 分区]
    O --> O1[Orders 实例 1]
    O --> O2[Orders 实例 2]
    I --> I1[Inventory 实例 1]
    I --> I2[Inventory 实例 2]
    O1 & O2 & I1 & I2 --> R[共享回复 topic：1 分区]
    R --> C
```

图中独立 Transport 会各自读取回复分区；同一 Transport 内的 Client 共享分区 reader，由 reader 按 session 分发。请求消费组负责分工，回复 reader 不加入共同消费组。跨进程验证范围与运行命令见 [测试与性能](TESTING.md)。

部署顺序为：准备 Broker 及认证 → 创建请求/回复 topic → 配置一致的服务映射和回复分区 → 注册并启动服务端 → 创建客户端并调用；停止时先停止业务接入，再关闭 client/server、适配器，最后由运维决定是否关闭 Broker。

## Topic 与消费组

默认请求 topic 为 `<Prefix>.request.<注册服务名>`，默认回复 topic 为 `<Prefix>.replies`。所有方法都在消息中携带方法名，不按方法建 topic。

| 注册名 | 请求 topic | 请求消费组 | 副本必须实现 |
|---|---|---|---|
| Orders | courier.request.Orders | courier.servers.courier.request.Orders | Orders 的全部已注册方法 |
| Inventory | courier.request.Inventory | courier.servers.courier.request.Inventory | Inventory 的全部已注册方法 |

两个独立服务加一个共享回复域，共 **3 个业务 topic**。topic 数随独立服务部署单元和回复权限域增长，与方法数、调用数、客户端数无关。Kafka 内部 topic 不计入业务 topic 预算。topic 与 partition 的容量应按 Broker/controller 资源制定预算。

`RequestTopics map[string]string` 可以改变物理映射。若将 Orders 和 Inventory 都映射到 `commerce.requests`，每个消费副本必须同时注册这两个服务。适配器在 `Server.Start` 时检查完整注册集合，拒绝仅注册其中一项的副本。所有进程必须使用一致的映射与 Prefix；这不是跨进程配置一致性协议。默认每服务独立 topic 可避免把 A 请求竞争分配给只实现 B 的副本。更新方法也需要正常的兼容发布策略，旧副本收到新方法会返回 method_not_found。

运行时没有创建 topic 的入口。`examples/cmd/kafka-demo -mode provision` 是明确执行的部署动作，示例创建两个 3-partition 请求 topic 和一个 1-partition 回复 topic，副本因子 1 仅用于本地演示。生产 topic 的复制、保留、ACL 和 partition 预算由部署配置确定。

## 共享回复与准备顺序

1. 每个 `courier.Client` 生成独立随机 session，并从配置的 `ReplyPartitions` 选择一个 partition。
2. 原生 ListOffsets 查询该 partition 当前的具体结束 offset；首次注册时创建从该位置开始的直接 reader 并验证连接，后续注册复用 reader，但仍按各自注册时的结束 offset 过滤历史记录。
3. 每个请求记录原始回复 topic、partition、session 和 request ID；服务器按这些字段回复。
4. 每个 Transport 对每个回复 partition 只有一个 reader，不加入共享消费组；每条记录只解码一次，再按 session/route 分发给本 Transport 的对应 inbox，核心匹配 request ID、service、method。未知、迟到和重复回复不会匹配其他调用。

不能直接把各实例的 reader 放到同一个共享消费组，否则回复可能被没有对应等待状态的实例读走。多个生成的服务客户端可以共享一个 `courier.Client`；需要独立 Client 生命周期时，也应复用同一个 `*kafka.Transport`，这样同一回复分区仍只读取一次。不同 Transport 不会自动合并，以保持认证、连接、hook 和资源所有权边界。

```go
tr, err := kafka.New(ctx, opts)
if err != nil { return err }
// c1、c2 可以独立关闭；进程退出时再关闭 tr。
c1, err := courier.NewClient(ctx, tr, clientOptions)
if err != nil { _ = tr.Close(ctx); return err }
c2, err := courier.NewClient(ctx, tr, clientOptions)
if err != nil { _ = c1.Close(ctx); _ = tr.Close(ctx); return err }
```

关闭 Client 会注销对应 session 并等待其正在执行的回复回调结束，不影响其他 Client；同一 Transport 不允许重复注册活跃 session。reader 在最后一个 Client 关闭后仍保留到 Transport.Close，数量受配置的回复分区数量限制。回复回调应快速返回，避免阻塞同分区其他会话；核心 Client 的回调负责关联结果，不执行用户业务处理。

复用 Transport 也会复用生产者：`PublishBuffers`、`MaxSubscriptions` 等是整个 Transport 的总预算，不是每个 Client 的预算；从多个 Transport 合并时，应按总并发配置容量并保留过载保护，不能期待原来每个 Transport 的缓冲自动累加。

跨进程隔离可静态指定实例 A/B/C 的 `ReplyPartitions` 分别为 `[0]`、`[1]`、`[2]`，并预建相应分区；服务端允许列表配置为 `[0,1,2]`。部署方须保证分区归属不重复，本适配器不提供租约或自动独占分配；仅把所有客户端都配置成 `[0,1,2]` 并不能保证无碰撞。session 过滤仍保留，用于拒绝分区复用后迟到的旧回复。

扩容时保留原 partition，先让服务端允许新增 partition，再让新客户端选择新增 partition。已存在客户端及在途请求保留原地址。不同权限域使用不同的回复 topic/ACL；session 过滤不是数据保密机制，同 partition 的其他 reader 能读取消息内容。

## 确认、重投递与提交

`GetAsync` 返回表示本地接受；`Sent` 表示 Kafka all-ISR 发布确认；`Await` 表示业务结果。all-ISR 的实际容灾能力取决于 Broker 的复制与 min.insync.replicas 配置。原生 producer 的幂等性不等于 handler 恰好执行一次。

每个请求 topic 使用一个独立 group consumer。关闭自动提交；固定数量 worker 处理有界 window。每个 partition 按读取顺序维护未完成记录，只有已成功回复或按下述策略丢弃的连续前缀才可提交。前面的请求未完成或回复失败，即使后面的请求已返回，也不能跳过前面的 offset。控制记录造成的 offset 数值空洞不会被误判为丢失记录。

回复发布或提交失败后停止读取新工作，排空当前窗口，关闭并以退避方式重新加入消费组，从 Broker 已提交位置重读。如果副作用已执行而回复发布失败，重投递会再次执行 handler，业务需要用幂等键避免重复副作用。核心不自动重新创建或重试业务调用。

服务端在执行 handler 前检查请求绝对截止时间。过期重投递返回 deadline 错误，不再次执行 handler。取消本地调用不保证撤销远端执行。服务关闭时允许已经生成的回复在有限时间内完成发布，再提交安全前缀；先关 server/client，再关 transport。

没有有效回复路由、错误服务或无法解码的消息会记录 topic/partition/offset、增加 `DiscardedRecords`，然后丢弃并提交，以免毒消息永久堵塞分区。有效路由内的 Thrift 协议错误由核心返回错误。不会自动建立 DLQ。

入站元数据必须为错误回复预留帧预算，否则同样视为不可回复毒消息；handler 返回 `ErrTooLarge`（包括核心帧上限小于适配器）或原始回复超过适配器上限也属于永久大小错误，会记录并丢弃，允许提交，客户端可能等待至超时；这些情况不会靠重投递恢复，其他处理错误和回复发布失败仍保留原重试策略。

## 资源预算

| 配置 | 默认 | 范围与含义 |
|---|---:|---|
| 核心 Client MaxInFlight / PublishWorkers | 256 / 4 | 每个 core client 的在途数 / 固定发送 worker |
| 核心 Server MaxConcurrent | 32 | 每个 server 的 handler 并发；超额返回 overloaded |
| Workers / Window | 16 / 64 | 每个本地请求 topic 订阅的 worker 数 / 未提交工作数，不是全消费组总额 |
| PublishBuffers | 256 | 每个 transport 的原生 producer 缓冲记录数；满则 ErrOverloaded |
| MaxFrameBytes | 1 MiB | 包含外层二进制信封；适配器配置允许 512 B–16 MiB |
| MaxTopics | 128 | 每个 transport 的有界 topic metadata 项数，包含回复 topic |
| MaxTopicPartitions | 64 | metadata 检查时允许的每 topic partition 数 |
| MaxSubscriptions | 128 | 每个 transport 的 inbox + 请求 topic 订阅数 |
| MetadataMinAge | 250 ms | Leader 错误等情况下 metadata 刷新的最小间隔，可通过适配器 Options 调整 |
| OperationTimeout / ProcessingTimeout | 5 s / 30 s | 发布、提交等操作 / 单个 handler 的期限 |
| StartupTimeout | 15 s | 启动连接、reader、消费组准备的等待上限 |
| RebalanceTimeout | 默认 150 s | 自动按整个 Window 的 worker 批数计算，见下式 |

多个进程或多个 transport 订阅同一请求 topic 时，各自分配 worker 与 window；计算整机预算时需要累加，增加 Broker 分区不会自动增加这些本地名额。

重平衡预算必须严格大于 `ceil(Window/Workers) × (ProcessingTimeout + OperationTimeout) + OperationTimeout`，默认再加 5 秒余量。该预算覆盖排队的所有 handler 批次、回复确认和最终提交。部署必须将该预算与 Broker group/max-poll 策略匹配；缩小 window 和单次处理期限可缩短排空时间。忽略 context 的业务 handler 无法被 Go 强制终止，可能妨碍关闭与重平衡；Close 的 context 仅限制调用方等待。

SDK 同时限制缓冲字节、单连接读取 32 MiB、单次 fetch 数量及解压批次大小；fetch 字节目标最多 24 MiB，Kafka 为读取首个大批次可能超过 fetch 目标，仍受读取/解压上限约束。这些是局部资源上限，不是整进程 RSS 保证。各 reader、topic consumer 和 transport 会分别持有 SDK 连接/缓冲，部署应限制总实例数。metadata 缓存 30 秒；外部扩容的预算检查可能在刷新时才反映，不能用它替代 Broker 侧预算治理。

## 断线与保留时间

回复 reader 重连沿用原 offset，不重新跳到末尾。超出保留范围时禁止自动 reset，reader 失败会终止本客户端的未完成调用；应用需要建立新客户端。客户端进程重启产生新 session，既有 Future 不恢复。请求消费组从已提交位置继续；Broker 保留时间必须覆盖期望排队/离线窗口，已被清理的请求无法恢复。请求与回复 topic 都不能随意删除重建并期待在途调用继续。

`TLSConfig`、`SASL`、`Dialer`、`Hooks` 复用原生 SDK 类型；不开放能覆盖消费组、partition、自动建 topic 等约束的任意 `kgo.Opt`。连接参数应与目标 Broker 的认证和加密配置一致。

`Stats()` 暴露读到/匹配的回复记录和载荷字节、处理/发送/提交数、丢弃数、重启和分配/撤销次数。匹配数可能包含重复回复，不等于唯一业务完成数。读取放大与监控建议见 [容量规划](KAFKA-CAPACITY.md)。

## 故障定位

| 现象 | 优先检查 | 处理方式 |
| --- | --- | --- |
| 启动失败 | topic 是否存在、分区列表、ACL、Broker 地址、完整服务注册 | 修正部署配置后重建对应对象 |
| `Sent` 失败 | Broker 可用性、发布权限、帧大小、producer 缓冲 | 按错误原因恢复；未知投递结果下重试须考虑幂等 |
| `Sent` 成功但 `Await` 超时 | 服务消费延迟、handler 耗时、回复发布与读取链路 | 结合服务日志和 `Stats()` 定位，勿将发送确认视为业务完成 |
| 重复副作用 | 处理后回复失败、提交失败或重平衡 | 在业务存储层使用幂等键和原子写入 |
| `DiscardedRecords` 增长 | 日志中的 topic/partition/offset 与丢弃原因 | 修复非法路由、协议或超大帧；系统不自动建立 DLQ |
| 回复 reader 永久失败 | 保留时间导致 offset 丢失、topic 被删除重建 | 排除原因后创建新 Client，旧 Future 不恢复 |

Kafka 日志、消费位置与投递保证的基础见 [Apache Kafka Design](https://kafka.apache.org/41/design/design/)；本适配器的提交策略以本文和 `transport/kafka/server.go` 为准，不提供跨业务存储与消息提交的原子事务。

## Leader 变化与 metadata 刷新

`Options.MetadataMinAge` 默认 250 ms，最小值 10 ms，控制原生客户端 metadata 刷新的节流间隔，适用于调用端和服务端应用内的 producer、请求 consumer 及回复 reader，不修改 Kafka Broker 配置；它不是固定轮询周期，也不是故障恢复时间保证，不改变 producer 的攒批设置。间隔较大可减少错误期间的 metadata 请求，但可能延长新分区就绪或 Leader 切换后的恢复，配置时应留足调用期限和发送操作期限。

Metadata 已报告 Leader 不代表该分区立即可接受 Produce；新建 topic 或 Leader 切换期间仍可能短暂返回 `NOT_LEADER_FOR_PARTITION`，SDK 在刷新 metadata 后重试发布，幂等 producer 保持启用。该机制只处理发布层重试，不提供业务副作用的恰好一次保证。

## 按 CPU 选择启动配置

小消息吞吐场景可显式使用 `AutoCapacityProfile()`，在初始化前统一选择客户端发送、服务端处理、窗口和缓冲配置；1 核与 2 核的实测值、使用示例及适用边界见 [容量规划](KAFKA-CAPACITY.md#启动时自动选择配置)。原有默认值不变，不提供运行中的自动扩缩容。

## 显式选择转发协议

`ReplyRouterOptions.ForwardProtocol` 接受 `"http"`（默认）或 `"thrift"`。HTTP 路径支持所配置的 TLS；Thrift 是可信内部网络的明文 framed TCP，要求 http 形式的实例地址和 AllowInsecureHTTP，不能同时配置 TLS。生产适配器不读取 REPLY_MODE；该变量仅由负载/集成测试映射到显式选项。

## 嵌入式回复路由

`Options.ReplyRouter` 启用基于消费组的嵌入式回复路由，无需额外注册中心或独立 Broker。共享同一路由回复 topic 的所有客户端 Transport 必须使用同一个消费组。请为路由模式配置**独立于直读手动分区模式的回复 topic**：混用两种模式可能导致无法路由的回复被丢弃，或重新引入读取放大。默认仍为直读模式。

```go
opts.DynamicReplyPartitions = true // 仅作服务端的 Transport 也需启用
opts.ReplyRouter = &kafka.ReplyRouterOptions{
    ListenAddress: "0.0.0.0:8443",
    AdvertiseURL:  "https://instance-specific-host:8443",
    Group:         "courier-reply-router",
    ServerTLS:     serverTLS,    // 本实例专属主机名证书
    ClientTLS:     clientTLS,    // 校验对端证书的信任配置
}
```

每个通告地址（`AdvertiseURL`）必须指向单个可直接访问的进程实例，不能填经过负载均衡的 Service 地址。`AllowInsecureHTTP` 可在可信内网或测试环境中显式允许明文 HTTP。该路由器面向可信企业内网服务，不对路由元数据或转发请求体做应用层 HMAC；Kafka 写入方、路由器端点和参与服务须属于同一可信部署域。HTTP 转发路径支持配置 TLS/mTLS；Thrift TCP 转发路径不实现 TLS/mTLS。转发不跟随 HTTP 重定向，也不读取环境变量代理。本地测试支持监听端口 `0`，可通过 `ReplyEndpoint()` 获取实际监听地址。仅作服务端的 Transport 无需启动监听，保持 `ReplyRouter` 为 `nil` 并开启 `DynamicReplyPartitions` 即可。

二进制回复路由元数据采用 v1 格式。

```mermaid
flowchart LR
    S[RPC 服务端] --> K[共享回复 topic：1 至 N 分区]
    K --> G[嵌入客户端进程的共享消费组]
    G -->|本地交付或网络转发| O[发起请求的实例与 session]
    O --> C[在途 RPC]
```

请求在 Kafka Header 中携带路由元数据（含实例 nonce、session、请求 ID、分区与过期时间）。Kafka 服务端适配器会把该元数据复制到响应中（部署时需同步升级服务端适配器）。消费组校验元数据后执行本地交付，或通过复用长连接转发到目标实例，并仅提交已完成的连续 offset 前缀。回复在目标回调返回后才算确认，而不仅是排入网络写缓冲。核心 Client 会移除已完成的 pending 调用；路由器还会按收件箱抑制最近 `DedupEntries` 个重复 ID（默认 4096）。该有界去重表不是持久化恰好一次交付：超出缓存窗口仍可能重放，重启后的源实例也已丢失旧 pending 状态。

重启后的进程即使复用原地址或 session 也会生成新的 nonce，从而拒绝发往旧实例的回复；转发端会在有界缓存中记住该终态结果。缺失 session 与已过期回复同样视为终态。不可达对端与瞬时转发失败会在路由截止时间内重试，受 `MaxReplyAge` 约束（默认 30s，不超过 `ProcessingTimeout`）。转发进程在交付完成前退出时，offset 保持未提交并由同组其他成员接手。过期属于主动终态，允许 offset 前进，但不向 RPC 调用方报告成功。

现有的 `Workers` 与 `Window` 同时限制并发转发数和在途拉取记录数，HTTP 服务端 handler 也限制并发交付数。去重缓存按收件箱有界，全局空闲连接池有界，过期实例缓存上限 1024。慢目标或不可达目标仍可能拖慢对应分区的连续提交并占满共享窗口，在过期前影响同消费组分配的其他分区，应结合业务设定合理的超时与并发上限。回调须尽快返回，不得在回调内同步关闭自身收件箱。

路由模式下，新请求按请求 ID 对实时分区元数据取哈希（每秒刷新一次），已发请求保持原回复分区。消费者按 topic 订阅，自动发现扩容的新分区并重平衡，未提交的新分区从起始位置消费以避免漏读新回复。`MaxTopicPartitions` 仍限制可接受的最大分区数。扩容属于最终生效而非瞬时切换，producer 元数据收敛期间可能产生有限重试与请求重执行，符合框架的至少一次服务端契约。topic 创建与分区扩容仍属于部署运维操作。

优雅停机时，应先对所有自持 Client 调用 `Client.Drain(ctx)`，再调用 `Transport.Close(ctx)`。`Drain` 拒绝新调用并等待已准入调用完成，超时则中止剩余调用；排空期间须保持 Transport 和转发端点运行。进程异常崩溃无法恢复内存中的 pending 调用，业务重试仍须保证幂等。

`Stats().ReplyRecords` 统计消费组从 Kafka 读取的回复数，`ReplyMatched` 统计目标端实际匹配交付数；`RouterStats()` 暴露完成转发数、过期数、去重抑制数、过期实例回复数和重试次数。按全集群进程求和即可评估读取放大；故障恢复重放时读放大可能合理大于 1。吞吐、CPU 与内存净收益取决于节省的重复读取是否大于转发开销。

## 就绪回复批转发

`ReplyRouterOptions.BatchSize` 可选开启批转发（范围 2–32；为 0 时保持单条转发）。仅在所有接收端均支持 `/courier/replies` 后再启用，无旧版本自动回退；改回 0 可恢复单条转发且无需变更 topic。

队列中首条就绪回复会立即发出，不设等待定时器；在途转发期间到达同一目标的回复则聚合成下一批。默认每目标 1 个活跃发送者，设置 `BatchConcurrency=2` 时最多 2 批在飞；消费者 worker 约束排队消息总量。单批同时受消息条数与总帧字节预算限制。慢目标仍可能占用共享消费窗口，该选项不提供按目标公平调度。

接收端为批内每条回复返回独立状态。成功交付、过期实例、超时与格式错误沿用单条转发语义；网络故障在单条回复有效期内重试。丢失批响应可能触发重放，因此收件箱去重仍然必需。Kafka offset 提交仍由连续完成窗口控制，发出批次本身不等于确认。`RouterStats.HTTPRequests` 和 `HTTPMessages` 统计远程尝试次数（含重试），可用于观测实际每批消息密度。

### 有界双批并行转发

面向高吞吐专用客户端 Transport，已测配置为 `Options.Workers = 128` 配合 `ReplyRouterOptions{BatchSize: 32, BatchConcurrency: 2}`（服务端 worker 独立调优）。`BatchConcurrency` 取 `0`/`1` 表示串行发送（默认），取 `2` 表示每个目标最多两批在飞，仅在 `BatchSize > 1` 时生效。

每个目标队列由单一协调者统一出队：无在途批次时，不足整批也立即发出以控延迟；已有一批在飞时，需队列积满 `BatchSize` 条才启动第二批（受字节上限与取消约束可能缩减实际批大小）。两批结果可乱序返回并各自通知对应的 `done` 通道；Kafka 提交仍由连续完成窗口把关。协调者会跟踪所有在途发送直至结束（含已取消等待方），不引入 linger 定时器或无界发送队列。

## 对象复用与关闭

发布完成槽缓存最多 min(PublishBuffers,1024) 个空闲对象，调用方和 SDK 回调各持一个引用；取消仅释放调用方，迟到回调结束后才能清除结果并回池。转发条目遵循相同的等待方/发送方双引用规则，清除消息与 context 后复用。缓存满时交给 GC；公开 Future 不池化，也不调整全局 GC。关闭时解除缓存引用，在途操作保留必要所有权。

## 内部代码边界

`transport/kafka/internal/wire` 负责路由头、转发批次和状态列表的二进制编码、结构校验及编解码缓冲复用，不依赖 Transport 或回复路由器。实例、会话、期限、目标匹配等交付语义，以及身份缓存、批调度、确认和 offset 提交仍由 `kafka` 包管理。
