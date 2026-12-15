# we-net 游戏网络库实现设计

面向游戏长连接的 Go 网络库。`transport` 在一条物理链路上按写入顺序交付完整记录。会话层负责消息确认、背压和跨链路续传。每个客户端固定使用一个端点，断线后重拨原地址。恢复成功后，游戏逻辑仍然通过同一个 `session.Session` 发送消息，通过 `OnMessage` 按序接收完整载荷。

参考实现位于 `~/code/server/test-demo/misc/net`。本文沿用它"适配器 + 事件回调 + `WithXxx` 选项"的组织方式和命名习惯，但把物理连接与逻辑会话拆开：参考实现里的 `transport.Session` 是物理连接，新库把它改名为 `transport.Link`，`Session` 这个名字留给跨链路存活的逻辑会话。

实现使用撰写时可用的最新稳定 Go 工具链，`go.mod` 固定版本，CI 与压测报告记录完整工具链版本。运行时第三方依赖限定为 `kcp-go/v5`、`gorilla/websocket`、`pierrec/lz4/v4`。握手和加密使用标准库，保证 linux/darwin/windows 可构建。

## 1. 目标与边界

### 1.1 目标

- 明确分层：`transport` → `session` 契约 → `internal/protocol` → `server` / `client`。
- TCP、WebSocket、KCP 共用有序可靠的 `Link` 契约。新增驱动应通过第 4.1 节的记录流契约测试。
- 每个方向独立序号，累计 ACK + 发送缓冲区，保证有序、去重、重传、背压。
- 断线后按指数退避策略重拨原端点，用 `SessionID + token` 恢复原会话。
- 服务端默认接受匿名会话，明文传输未压缩的消息。玩家认证、逐消息 LZ4 压缩和 AES-GCM 加密可独立启用。
- 提供压测工具 `wenetbench`，覆盖吞吐、延迟、断线恢复、弱网和慢消费场景。
- 各层通过 `Stats` 提供诊断信息，应用可订阅掉线和恢复通知，也可接入 pprof。

### 1.2 非目标

- 不做游戏业务 RPC、协议代码生成、房间/匹配等框架能力；这些可以像参考目录的 `mrpc`、`mnet` 一样建在本库之上。
- 会话支持单进程内恢复，同一进程的多个监听端点共享会话索引。业务负责选择端点，以及切换端点或服务进程重启后的登录和状态同步。
- UDP 承载使用 KCP。原始数据报接入需要额外的可靠、有序交付机制，见第 4.3 节。
- 不内置 NAT 穿透、中继、网关集群。

每个会话的每个方向只有一条有序消息流。大消息或底层丢包重传会阻塞同方向后续消息（队头阻塞，HOL）。对延迟要求不同的聊天和位置同步可使用独立会话与链路。单条消息超过对端 `maxPlain` 时由业务分片和重组，默认上限为 60 KiB。

首版交付 Go 服务端和 Go 客户端。浏览器通过 WS/WSS 接入，需要实现所选模式的链路握手、帧编解码和恢复状态机。AES-GCM 模式可使用同一组互操作向量验证。

### 1.3 设计原则

1. 适配器识别记录边界。会话引擎解析帧类型、传输序号和 ACK。业务决定 `[]byte` 的编码，自行解析消息号。
2. 序号水位、发送缓冲和接收队列属于逻辑会话，在宽限期和容量预算内跨链路保留。
3. 链路两端各使用一个读者和一个写者。共享状态串行提交，网络 I/O 与业务回调在锁外执行。
4. 网关先下发配置，客户端默认自动适配，也可以预置身份公钥启用严格模式。首次建链选定的加密方式、外层 TLS 和认证要求在整个会话内固定。
5. **预算优先**：所有队列有上限，满了就背压，不允许无界增长。

## 2. 分层与目录

服务端的握手提交、逻辑会话、物理链路与回调分工见 [Server 与 Engine 职责迁移](server-engine-migration.md)。

```mermaid
flowchart TD
    Game[游戏业务] --> S[server]
    Game --> C[client]
    S --> P[internal/protocol<br/>会话协议]
    C --> P
    P --> SC[session<br/>公共契约]
    P --> L[transport.Link]
    L --> T[tcp]
    L --> W[ws / wss]
    L --> K[kcp]
```

| Go 包 | 责任 | 允许依赖 |
| --- | --- | --- |
| `transport` | `Link`/`Listener`/`Driver` 契约、端点解析、记录读写、链路统计 | 仅标准库和协议库 |
| `transport/tcp`、`transport/ws`、`transport/kcp` | 各协议的 `Driver` 实现 | `transport` + 原生库 |
| `session` | 应用会话 `Session`、两端共有的 `EventHandler` 方法，以及可选的 `BatchSender` 和 `Diagnostics` | 无 |
| `internal/protocol` | 两端共享的会话引擎：握手、帧、序号、ACK、缓冲、恢复 | `transport`、`session` |
| `internal/protocol/wire` | 帧编解码、压缩、长度校验 | `session` |
| `internal/protocol/secure` | 明文和 AES-GCM 握手、记录加解密、令牌校验 | `session` |
| `server` | 监听器、认证、会话索引、宽限期、容量与停服 | `session`、`internal/protocol`、`transport` |
| `client` | 单端点拨号、退避重试、会话恢复 | 同上 |
| `cmd/wenetbench` | 压测服务端和客户端 | 只走公开 API |

目录：

```text
we-net/
├── go.mod
├── transport/
│   ├── transport.go        # Link / Listener / Driver / Stats
│   ├── endpoint.go         # scheme://host:port/path 解析与注册表
│   ├── tcp/
│   ├── ws/
│   └── kcp/
├── session/
│   ├── session.go          # Session / EventHandler / BatchSender
│   ├── stats.go            # State / Stats / Diagnostics
│   ├── limits.go           # 会话配额
│   └── reason.go           # 关闭与拒绝原因
├── server/
│   ├── server.go
│   ├── serve.go            # 监听、接入与停服
│   ├── admission.go        # 连接与握手名额、控制帧限速
│   ├── handshake.go        # 握手与身份校验
│   ├── candidate.go        # OPEN / RESUME 预留、提交和放弃
│   ├── registry.go         # 会话索引、首次启动、冻结与排空
│   ├── offline.go          # 挂起计费与淘汰
│   ├── expiry.go           # 到期时间索引
│   ├── session.go          # 服务端发送和同步配额检查
│   ├── stats.go            # 服务统计
│   └── options.go
├── client/
│   ├── client.go
│   ├── connect.go          # 登录、会话交付、后台恢复和关闭
│   ├── handshake.go        # 拨号和 OPEN / RESUME 握手
│   ├── reconnect.go        # 重试、退避和恢复截止时间
│   └── options.go
├── internal/protocol/
│   ├── engine.go           # 逻辑会话和链路绑定
│   ├── session.go          # 暴露给应用的会话句柄
│   ├── handler.go          # 按序交付业务消息
│   ├── events.go           # 首次激活与恢复事件派发
│   ├── changes.go          # 跨会话的状态变更集合
│   ├── active.go           # 活动链路的读写循环
│   ├── timer.go            # 心跳、超时和延迟 ACK
│   ├── inbound.go          # 入站帧校验、接收与 ACK 处理
│   ├── outbound.go         # 出站帧选择、准备与写入结果
│   ├── lifecycle.go        # 状态变化、快照与停服
│   ├── recovery.go         # 游标、预留、绑定提交与重放完成
│   ├── sendbuf.go          # 发送窗口、队列与历史
│   ├── recvbuf.go          # 接收队列与流控
│   ├── wire/
│   └── secure/
├── cmd/example/echo/       # 单进程回显示例
├── cmd/wenetbench/
└── docs/
```

依赖方向由 CI 检查：`transport` 不得 import `session`/`server`/`client`；`session` 不得 import 其他内部包；`internal/protocol` 不得 import 具体适配器。

## 3. 命名约定（对齐参考 net）

| 参考实现 | we-net 对应 | 说明 |
| --- | --- | --- |
| `transport.Session` / `netSession` | `transport.Link` | 一次物理连接。上层已有逻辑 `Session`，避免同名。 |
| `transport.EndPoint` | `transport.Driver` + `server.Server` / `client.Client` | 参考里 EndPoint 同时抽象服务端与客户端；新库按职责拆开。 |
| `EventHandler.OnBoot/OnShutdown` | `server.EventHandler.OnBoot/OnShutdown` | 业务可嵌入 `server.BuiltinHandler`，按需实现启动和停服事件。 |
| `OnOpen/OnConnect/OnClose/OnError/OnMessage` | `server.EventHandler`、`client.EventHandler` | 两端都按逻辑会话串行调用 `OnOpen`、`OnMessage`、`OnClose`。`OnDisconnect` 通知掉线，`OnReconnect` 通知新链路建立，`OnResumeComplete` 通知双向补发处理完成。 |
| `Msg_App` | `DATA` | 每条 DATA 承载一次发送的业务字节串。握手、确认和心跳由协议引擎处理。 |
| `Codec` / `SimpleCodec` | 业务自行编解码 | 应用可在 `Send` 前编码，在 `OnMessage` 中解析消息号、protobuf 或 JSON。 |
| `Action(ActNone/ActClose/ActShutdown)` | `error` + `context.Context` | Go 惯例：返回错误或取消 ctx，不复制三态枚举。 |
| `SessionStats` / `Server` 计数 | `session.Diagnostics`、`transport.Stats`、`server.Stats`、`client.Stats` | `Stats()` 提供单会话、物理链路或端点的统计快照。 |
| `WithLocalAddress` / `WithServerAddress` | `server.New` / `client.New` 的第一个参数 | `server.New` 传入非空的监听地址列表，`client.New` 传入一个地址字符串。 |
| `EndPointType` 常量 | `transport.Scheme`（`"tcp"`/`"ws"`/`"wss"`/`"kcp"`） | 用 URL scheme 表达，避免枚举膨胀。 |

## 4. transport 层

### 4.1 契约

```go
package transport

// Link 是双向有序可靠记录流（ordered record stream）。
type Link interface {
    // ReadRecord 按对端写入顺序返回下一条完整记录，切片归调用方所有。
    ReadRecord(ctx context.Context) ([]byte, error)
    // WriteRecord 成功返回表示记录已交给链路；返回后调用方可复用切片。
    WriteRecord(ctx context.Context, record []byte) error
    LocalAddr() net.Addr
    RemoteAddr() net.Addr
    Stats() Stats
    Close() error
}

type Listener interface {
    Accept(ctx context.Context) (Link, error)
    Addr() net.Addr
    Close() error
}

type Driver interface {
    Scheme() string
    Listen(ctx context.Context, endpoint string) (Listener, error)
    Dial(ctx context.Context, endpoint string) (Link, error)
}
```

语义约定：

- 每个方向各自有序。对端依次写 A、B、C，成功读取的序列只能是该序列的连续前缀，每条恰好出现一次。遇到截断、记录丢失或无法确定边界时驱动必须终止链路，禁止跳过该记录再交付后续记录。
- 一个 `Link` 同时允许一个读者和一个写者。并发 `Close` 幂等，并唤醒阻塞中的 I/O。记录边界上的正常关闭返回 `io.EOF`，其他错误包装为 `*LinkError`，记录方向、协议和是否临时。
- `WriteRecord` 成功表示整条记录已交给本地协议栈。断链时对端可能只读到前缀，只有会话 ACK 能确认消息已在对端入队。驱动负责完成一条记录所需的短读短写，重拨和心跳由上层负责。
- 记录长度 1～65,535 字节；超出返回 `ErrRecordTooLarge` 并关闭链路。

### 4.2 端点与注册表

端点统一写成 `scheme://host:port[/path]`：

```text
tcp://0.0.0.0:7000
ws://0.0.0.0:7001/game
wss://0.0.0.0:7443/game
kcp://0.0.0.0:7002
```

`transport.Registry` 按 scheme 选择 `Driver`，默认注册上述四种。`server` 可同时监听多个端点。`client.New` 校验单个地址并选定 `Driver`，首次连接和恢复复用该驱动及地址。恢复需要回到原服务进程（第 7.4 节）。

### 4.3 适配器

| 协议 | 一条记录如何映射 | 关键实现点 |
| --- | --- | --- |
| TCP | `uint16` 大端长度 + 记录体 | 先校验长度再 `io.ReadFull`，正确处理拆包、粘包、短写；`TCP_NODELAY`、keepalive 可配。 |
| WS | 一条二进制 WebSocket message | 接收端重组分片、拒绝文本帧；关闭 permessage-deflate（压缩由会话层统一做）；`SetReadLimit(65535)`。 |
| WSS | 同 WS，外层 TLS | TLS 可由 Go HTTP server 终止，也可由网关终止；客户端注入 `*tls.Config`/`*http.Client` 校验证书。 |
| KCP | 有序字节流 + 同样的 `uint16` 长度前缀 | 基于 `kcp-go/v5` 流模式；FEC、窗口、MTU 可配；KCP 的分片和丢包重传属于其原生行为，不与会话序号混淆。 |

WS 的 `Origin` 校验、路径和读超时由 `transport/ws` 配置。服务端关闭 `EnableCompression`，避免与业务压缩重复。AES-GCM 对每个方向的记录使用独立的隐式计数器。跳过一条密文会使下一条的计数器错位，重复和失序也会导致认证失败。未来在 UDP 上复用此模式，必须先实现丢失恢复、去重、重排和记录边界，或使用 QUIC 的可靠有序流。直接使用数据报需要另行设计安全与交付协议，例如 DTLS 配合可靠交付层。

### 4.4 统计

```go
type Stats struct {
    RecordsIn    uint64 `json:"records_in"`
    RecordsOut   uint64 `json:"records_out"`
    BytesIn      uint64 `json:"bytes_in"`
    BytesOut     uint64 `json:"bytes_out"`
    MaxRecordIn  uint32 `json:"max_record_in"`
    MaxRecordOut uint32 `json:"max_record_out"`
    ReadErrors   uint64 `json:"read_errors"`
    WriteErrors  uint64 `json:"write_errors"`
}
```

计数器原子累加，最大记录长度取本链路的观测最大值。

## 5. 线协议、加密与压缩

### 5.1 帧格式

链路握手完成后，每条记录承载一帧。AES-GCM 模式加密整帧，明文模式直接发送帧。整数均为无符号大端，公共帧头为 18 字节。两种模式均在握手阶段确认协议版本，见第 5.2 节。

| 偏移 | 字段 | 含义 |
| --- | --- | --- |
| 0 | `kind u8` | 帧类型。 |
| 1 | `flags u8` | 位 0 `Compressed` 仅用于 DATA。位 2 `Paused` 用于 READY、READY_OK 和独立 ACK。位 1 `Gap` 仅用于独立 ACK，与 `Paused` 互斥。其余位写 0，非法组合按 `ProtocolError` 处理。 |
| 2 | `seq u64` | 本方向 DATA 序号，从 1 开始；控制帧为 0。 |
| 10 | `ack u64` | 本端已连续接收入队的对向 DATA 序号，初始 0。 |

| 类型 | 帧体（按线序） |
| --- | --- |
| `0x01 OPEN` | `compressionMask:u8, maxPlain:u32, credential:bytes16`。`maxPlain` 为客户端接收上限（S→C）。 |
| `0x02 OPEN_OK` | `epoch:u64, sid:16B, token:32B, compression:u8, maxPlain:u32, graceMs:u32`。`maxPlain` 为服务端接收上限（C→S）。 |
| `0x03 RESUME` | `sid:16B, token:32B, txAck:u64, txTried:u64, credential:bytes16`。头部 `ack` 为客户端快照的 `rx`。 |
| `0x04 RESUME_OK` | `epoch:u64, txAck:u64, txTried:u64`。头部 `ack` 为服务端快照的 `rx`。 |
| `0x05 READY` / `0x06 READY_OK` | 帧头用 `ack` 和 `flags` 通告接收进度和初始流控。首次登录帧体为 `epoch:u64`（值为 1）。恢复时携带 `epoch:u64, replayEnd:u64`，`epoch > 1`，`replayEnd` 是本端补发截止序号。 |
| `0x07 REJECT` / `0x0F CLOSE` | `reason:u16`。REJECT 只关闭候选链路，CLOSE 结束逻辑会话。 |
| `0x10 DATA` | 业务帧，帧体自偏移 18 开始。无标志时直接携带一次 `Send` 的原始字节串，长度可为 0。置 `Compressed` 时携带 `plainLen:u16` 和一个独立的原始 LZ4 块（LZ4 block，无帧头、无字典）。 |
| `0x11 ACK` | 空帧体。`Paused` 暂停该方向的 DATA，flags 为 0 表示放行。收到有效的 `Gap` 时解绑并走 RESUME。 |
| `0x12 PING` / `0x13 PONG` | `id:u64`，PONG 原样回显，发送端用本地单调时钟算 RTT。 |
| `0x14 RESUME_DONE` | `epoch:u64`。本端已发完补发区间，且成功处理了对端截至 `replayEnd` 的所有消息。头部 `ack` 必须等于对端的 `replayEnd`。 |

`bytes16` 是 `u16` 长度前缀加字节串，凭据上限 2 KiB，控制帧体上限 4 KiB。`recordLen` 是适配器的记录体长度。下文的 AES-GCM 示例包含 16 B 认证标签，未压缩载荷长度为 `recordLen - 18 - 16`。明文模式直接发送同一帧，因此记录短 16 B。两种模式使用相同的 `maxPlain` 上限。

`maxPlain` 限制**一条 DATA 解压后的业务载荷字节数**，合法范围为 1～65,501 B（65,535 − 18 − 16），默认 60 KiB。两端各保存自己的接收上限和对端的接收上限。`Send` 按对端上限校验，读者按本端上限校验。例如 OPEN 报 60 KiB、OPEN_OK 报 8 KiB，服务端可下发 60 KiB 快照，客户端每条上行最多 8 KiB。

压缩编号为 `0=none, 1=lz4`，mask 第 n 位表示支持编号 n，双方必须支持 `none`。服务端从交集中选一个编号用于双向 DATA，客户端校验 OPEN_OK 的选择。该编号和两个方向的 `maxPlain` 仅在 OPEN/OPEN_OK 确定，双方按 SessionID 保存至关闭。RESUME 和 RESUME_OK 都沿用这三个值。服务端无法履行原参数时返回 `REJECT(Incompatible)`。

`epoch` 是会话内的链路绑定代次，只出现在 OPEN_OK、RESUME_OK、READY、READY_OK、RESUME_DONE 的帧体中。DATA、ACK、PING、PONG 不携带。接收端按"帧来自哪条链路"的本地绑定判断代次，旧链路的迟到帧在提交前被丢弃。这样公共帧头不必为每次重连付 8 字节。

OPEN、OPEN_OK、REJECT 的头部 `ack` 为 0。READY 和 READY_OK 分别携带发送方冻结的 `rx`（首次 OPEN 时为 0），接收方核对与候选快照相等。恢复水位仅在第 7.2 节的提交点生效。活动帧（含 CLOSE）报告发送方当前 `rx`。

收到帧后校验类型与标志、绑定状态、字段和长度（含解压结果），再在当前代次提交。活动帧的 `ack` 上限为本绑定已交给写者的序号，初值为握手确认的对端 `rx`。跳号 DATA 整帧丢弃，包括捎带的 ACK。处理合法 CLOSE 时先并入累计确认，再终止等待者。

`seq=42, ack=18` 的未压缩 DATA 携带 `hi` 时，加密前共 20 B，加密后 `recordLen=36`。

```text
10 00 000000000000002a 0000000000000012 6869
```

同方向下一条 DATA 携带 512 个 ASCII `a` 时，以下是一种合法的压缩编码。`0200` 为大端原长，后面 12 B 是 LZ4 块，加密后 `recordLen=48`。

```text
10 01 000000000000002b 0000000000000012 0200 1f610100ffe8506161616161
```

### 5.2 链路握手

#### we-net/4 服务端先发配置

网关在每条新链路上先发 `SERVER_HELLO`，一次说明加密方式、压缩能力、是否需要玩家凭据、接收上限和离线宽限期。加密时同一条记录还携带本次选中的 RSA 换钥公钥、Ed25519 身份公钥和签名。TCP、WS、WSS 可直接下发。当前 KCP 驱动需要客户端先写一条 `START` 才能建立对端连接。

| 网关要求 | 客户端收到配置后的动作 | 随后的会话流程 |
| --- | --- | --- |
| 关闭协议层加密 | 自动模式直接用 `OPEN` 报告本端能力，重连时发 `RESUME`。严格模式立即拒绝。 | `OPEN_OK` 或 `RESUME_OK` → `READY`（客户端接收状态）→ `READY_OK`（服务端接收状态）。 |
| RSA + AES-GCM | 验证配置和公钥，发送 `KEY_REQ`，验证 `KEY_ACK` 后启用双向加密。 | 从 `OPEN` 或 `RESUME` 起加密整帧，沿用同一套会话流程。 |

[完整时序、密钥交换与恢复规则](handshake-v4.md) 说明了客户端如何验证网关、拒绝降级，以及断线后如何换密钥并沿用消息序号。

| 客户端模式 | 首次连接 | 同一次登录的重拨和会话恢复 |
| --- | --- | --- |
| 默认自动模式 `client.New(endpoint, handler)` | 接受明文或加密。加密时用首包携带的 Ed25519 公钥验签，检查 RSA 公钥后记住身份公钥。 | 已选加密时必须保持加密并匹配记住的身份公钥。会话建立后也禁止从明文切换到加密。 |
| 严格模式 `client.WithServerPublicKey(pub)` | 只接受加密，要求下发的 Ed25519 公钥与预置值一致且签名有效。 | 继续使用预置公钥，新的登录也执行相同检查。 |

加密服务端在 `server.New` 时生成仅存内存的 RSA-3072 密钥池，默认一对。每次接入随机选一对，用本实例的 Ed25519 身份私钥签署配置、随机数和两把公钥。身份私钥可以由服务端自动生成，也可以由应用传入。客户端在发 `KEY_REQ` 前完成验签，校验 `KEY_ACK` 成功后才按需取凭据，发送 `OPEN` 或 `RESUME`。即使 `KEY_ACK` 或 `OPEN_OK` 丢失，后续重试也拒绝降级。签名公钥仅在本次自动登录期间保留，结束后显式发起的新登录可以接受新身份。

每条加密链路独立派生上下行密钥，每方向每 2²⁰ 条记录更换一次派生密钥。控制帧和 DATA 共用该方向的计数器。标签校验失败、写入结果不确定或计数器即将耗尽时关闭该物理链路，保留上一次有效进度。恢复时重新换钥，重建帧头并重新加密补发。RSA 密钥池可手动轮换，无法提供逐连接前向保密。

**首次连接的信任边界**　自动模式下，首包的公钥和签名来自同一条链路。中间人可能替换整个首包，诱导客户端使用另一把公钥或接受明文。TCP、WS、KCP 的明文模式会暴露凭据、恢复令牌和业务消息。需要独立验证身份时，使用可信渠道预置的 Ed25519 公钥，或使用已验证证书和主机名且信任终止点的 WSS。匿名会话同样校验恢复令牌，服务端仅保存摘要并以恒定时间比较。

### 5.3 压缩

- 两端在 OPEN 中协商 `lz4` 后，DATA 按载荷大小尝试编码，默认阈值 512 B。仅当 `2 + LZ4 块长度 < 原始长度` 且整条记录可写入时设置 `Compressed`，其余发送原始载荷。空载荷使用未压缩格式。
- 控制帧使用原始编码。服务端默认选择 `none`。开启 `server.WithCompression(true)` 且客户端允许时选择 `lz4`。客户端默认允许 LZ4，可用 `client.WithCompression(false)` 只接受 `none`。恢复链路沿用首次握手结果。逐消息重置仍会暴露单条消息的压缩长度，业务应将秘密和不可信输入分开发送，避免进入同一压缩上下文。
- 收到压缩 DATA 时，先检查算法、两个长度字节和 `plainLen ≤ 本端 maxPlain`，再将剩余帧体作为一个 LZ4 块解码到 `plainLen` 字节的缓冲区。解码必须成功且输出长度恰为 `plainLen`。未压缩 DATA 直接检查推导出的长度。
- 发送缓冲入队时拥有原始载荷。首次发送完成编码时，用最终选定的帧体替换原条目，保留原长和压缩标志，并归还旧存储。未压缩时沿用原切片。每个序号长期只保留一份载荷。补发和恢复复用此帧体，写者重建带当前 `ack` 的帧头，AES-GCM 模式下再重新加密。
- 进程最多并发执行 `min(GOMAXPROCS, 16)` 次 LZ4 编解码。编码器和块缓冲区按需分配并在消息间复用，池里保留的编码器数量受同一上限约束。解码直接写入接收方拥有的载荷缓冲区。

## 6. 消息顺序、累计 ACK 与重传

每个会话有两条独立有序流：C→S 和 S→C。每端只维护本地水位：

| 状态 | 含义 |
| --- | --- |
| `txLast` | 已成功提交到发送缓冲的最大序号，包含断线期间排队的数据。 |
| `txTried` | 已交给当前或历史链路写者尝试发送的最大序号；首次交给写者前推进，部分写入后也保留。 |
| `txAck` | 已从活动帧或成功握手获知的对端累计接收序号。 |
| `rx` | 本端已连续接收入会话队列的最大对端序号，初值为 0。 |

每个方向满足 `0 ≤ txAck ≤ txTried ≤ txLast`。设本端缓存深度为 N，通常按滚动历史 `(max(0, txLast − N), txLast]` 恢复。假如已经编号到 45，N 为 3，则保留 43、44、45。对端报告 42 时可补三包，报告 45 时补零包，报告 41 时缺少 42。

### 6.1 发送

`Send`、`TrySend` 和 `SendBatch` 在同一会话锁内取得配额、拷贝载荷、按提交顺序编号并存入环形缓存。批量提交失败不占号。写者取出原序号和不可变帧体，在调用底层写入前推进 `txTried`。断在记录中间或整条记录刚到对端时，均由下一次握手的对端 `rx` 决定是否重发。

每次编号都会使历史向前推进，已确认的最近 N 包也保留。活动链路的待发和在途条目可以额外占用发送队列。一次发送只保存一份载荷，最后一个写者归还引用后才能释放被淘汰条目的实际字节。普通挂起期间仍可连续编号超过 N。若滚动淘汰了对端需要的序号，该会话下一次恢复将失败。

预留补发区间后，握手失败或再次断线都保留原截止序号和有界发送队列。恢复校验使用队列实际保留的最早序号，新增消息只能替换已确认且超出历史范围的条目。双向确认完成时记录当时的队尾，直到对端累计确认到该序号才解除保护。这样即使本端已写出 `RESUME_DONE`、对端尚未收到就断线，刚放行的消息也能按序恢复。队列始终计入会话和全局配额，离线时还计入挂起会话预算。

### 6.2 接收与流控

取得队列所有权及推进 `rx` 是同一个提交点，应用按 FIFO 消费。确认队列入队，不要求游戏已处理该消息。

| 收到 DATA | 动作 |
| --- | --- |
| `seq == rx+1` 且有额度 | 入队并推进 `rx`。可由反向帧捎带 ACK，最迟 20 ms 或累计 16 条触发独立 ACK。 |
| `seq == rx+1` 但接收暂停或额度不足 | 通告 `Paused`。读者至多持有一条已解密记录，待额度恢复后直接入队。期间断链则丢弃这一条，保留此前的 `rx`。 |
| `seq ≤ rx` | 丢弃重复载荷、累计重复计数并重报当前 ACK。 |
| `seq > rx+1` | 立即隔离并关闭物理链路，保持双向水位和此前的接收队列，客户端自动重拨。 |

首次连接和重连时，客户端用 READY 通告下行接收状态，服务端用 READY_OK 通告上行接收状态。提交绑定时按对端的 `flags` 初始化发送状态。`0` 放行，`Paused` 暂停该方向的 DATA（包括补发），控制帧仍可通过。服务端写者先写 READY_OK。流控状态未变时双方省去初始独立 ACK。

本端保存握手帧中的接收状态，提交时在会话锁内重新检查。如果应用在握手期间消费了积压消息，或全局配额恢复使暂停解除，写者会用独立 ACK 更新状态。运行中独立 `ACK(Paused)` 暂停该方向，等值或更新的零标志 ACK 可重新放行。DATA、PING、PONG、RESUME_DONE 和 CLOSE 捎带累计水位，回退的 ACK 及其流控位失效。PING 触发 PONG 和独立的流控 ACK。

### 6.3 补发与探测

会话只在成功的 RESUME 后补发。网络层由 TCP、WS 或 KCP 按各自的机制恢复底层丢失。活动绑定有在途数据且允许发送时，前两次确认超时各触发一次 PING，第三次仍无进展则解绑。初始超时 500 ms，有心跳样本时取 `clamp(2×SRTT + AckDelay, 200ms, 3s)`。确认前进或流控改变后重置计时。读者因本地背压持有一条 DATA 时，随后的控制帧可能还在链路上等待，期间继续发探测，读取恢复后重新计算确认与入站超时。

### 6.4 流控与预算

| 预算 | 默认值 |
| --- | --- |
| 发送队列 / 会话发送字节 | 512 条 / 1 MiB |
| 恢复历史 `ReplayMessages` | 默认配置每方向 16 条 |
| 在途窗口 | 64 条 / 256 KiB |
| 接收队列 | 256 条 / 512 KiB |
| 服务端全局收发 | 各 256 MiB（可配） |
| 服务端 Detached 会话合计 | 64 MiB / 4,096 个，均可配 |
| 并发握手与编解码工作区 | 握手上限见第 8.3 节。工作区按进程限制并发数和保留字节。 |

通过 `client.WithLimits` 和 `server.WithLimits` 分别配置 `ReplayMessages`。零值在 OPEN 时取 `min(16, SendMessages, floor(可用发送字节上限 / 对端 maxPlain))`，其中字节上限取会话和适用的服务端全局配置上限中的较小值。原有命名字段的配置沿用零值规则，未命名字段的 `session.Limits{...}` 位置字面量须适配新增字段。负值配置无效。显式正值指定精确 N，若任一发送字节上限无法容纳 N 个对端最大载荷，握手返回 `Incompatible`。`SendMessages` 限制整批大小及活动队列背压，`InflightMessages` 限制物理链路在途数量。三者可分别配置。历史、额外待发条目和写者固定的载荷共用现有发送字节配额，`SendBufBytes` 包含仍保留的已确认载荷。

接收队列配置为 `B` 字节、`N` 个槽，本端通告的接收上限为 `M`。要求 `B ≥ M`、`N ≥ 1`。正常接收时，剩余字节 `< M`、槽位耗尽或无法取得本次入队的全局额度，任一条件满足即发 `Paused`。暂停后须同时满足剩余字节 `≥ max(M, ceil(B/2))`、空槽 `≥ ceil(N/2)` 及全局接收额度可容纳 `M`，才恢复。消费出队和全局额度归还都会唤醒等待者复查。默认 60 KiB 上限、512 KiB 队列对应的字节阈值分别为 60 KiB 和 256 KiB。读者持有的一条待入队记录占用至多本端 `maxPlain` 的解码空间。

发送缓冲、在途窗口及适用的全局发送限额须容纳对端 `maxPlain` 的单条载荷，接收队列及适用的全局接收限额须容纳本端 `maxPlain`。固定配置在 `New` 时校验，对端参数在 OPEN/OPEN_OK 时校验。`TrySend` 暂无额度时返回 `ErrWouldBlock`，`Send` 等待额度归还、会话终止或 ctx 取消。收发缓冲按实际持有的存储容量记账，编码替换的临时副本、解密/解压及池内闲置工作区另受有界预算约束。控制帧预留独立写额度。

Detached 会话的收发缓冲同时占用原有全局配额。另按会话合计收发存储、队列槽和会话条目开销，计入 `DetachedBytes`。首次解绑或挂起期间追加数据时，若字节或数量将超限，按首次 `detachedAt` 从旧到新淘汰，时间相同按 SessionID 排序。未提交的恢复候选继续计费并保留原排位。淘汰与 READY 提交串行裁决，淘汰执行最终关闭、撤销令牌并唤醒等待者，之后 RESUME 返回 `SessionGone`。成功提交只解除 Detached 计费，实际缓冲继续占用全局额度。

例如 10,000 个会话各积压 1 MiB 发送和 512 KiB 接收载荷，需要约 14.65 GiB。默认 64 MiB 的 Detached 配额仅按载荷最多容纳 42 个这样满载的会话。实际容量还要计入槽位和会话开销，进程容量还需单列链路与编解码工作区。

## 7. 会话生命周期与恢复

### 7.1 状态

服务端用随机 128 位 `SessionID` 索引内存会话。首次 OPEN 时业务 `Authenticator` 返回玩家/租户身份，服务端用 `crypto/rand` 生成 256 位恢复令牌，只保存摘要并恒时比较。

| 状态 | 进入条件与对外行为 |
| --- | --- |
| `Opening` | 新建候选绑定；OPEN_OK 返回 ID、令牌、协商参数和离线宽限期；客户端先保存，再发 READY。 |
| `Active` | 首次绑定提交或双向补发处理完成后，按第 6.2 节的流控规则发送新 DATA。每个 SessionID 只启动一次业务处理函数。 |
| `Detached` | 链路 EOF、写失败、DATA 跳号、心跳超时或失去确认进展。按第 6.4 节预算保留会话水位和队列，默认宽限期 120 s。 |
| `Resuming` | 替代链路完成所选模式的握手，双方核对水位并等待 READY 提交。业务仍可在预算内 `Send`，`OnMessage` 继续交付已入队消息。 |
| `Recovering` | 恢复链路已提交。写者只发控制帧和预留区间的 DATA。新的业务消息可在容量内入队，等双方处理完补发消息再发送。 |
| `Closed` | 业务关闭、停服、到期、容量淘汰或状态不可恢复。唤醒阻塞调用，撤销令牌并回收缓冲。新登录取得新 SessionID。 |

### 7.2 双向续传握手

```mermaid
sequenceDiagram
    participant C as client / 客户端会话
    participant S as server / 服务端会话
    opt KCP
        C->>S: START
    end
    S->>C: SERVER_HELLO
    opt 启用协议加密
        C->>S: KEY_REQ
        S->>C: KEY_ACK
    end
    C->>C: 核对原会话的保护方式和参数，再按需取凭据
    C->>S: RESUME(sid, token, C.rx, C.txAck, C.txTried, 凭据)
    S->>S: 校验身份与双向水位，预留新 epoch，隔离旧链路
    S->>C: RESUME_OK(epoch, S.rx, S.txAck, S.txTried)
    C->>C: 校验双向水位与本地缓冲连续性
    C->>S: READY(epoch, C.rx, C.replayEnd, 客户端接收状态)
    S->>C: READY_OK(epoch, S.rx, S.replayEnd, 服务端接收状态)
    Note over C,S: Recovering，通知 OnReconnect
    par 上行补发
        C->>S: DATA，序号 S.rx+1 至 C.replayEnd
    and 下行补发
        S->>C: DATA，序号 C.rx+1 至 S.replayEnd
    end
    par 客户端已发完上行并处理完下行
        C->>S: RESUME_DONE(epoch, ack=S.replayEnd)
    and 服务端已发完下行并处理完上行
        S->>C: RESUME_DONE(epoch, ack=C.replayEnd)
    end
    Note over C,S: 各自收发完成后进入 Active，通知 OnResumeComplete，放行新 DATA
```

`epoch` 是本次候选绑定的编号：服务端分配并放入 RESUME_OK，客户端在 READY 中原样带回，服务端在 READY_OK 中确认。它同时是本地围栏 token：旧链路的读循环、写完成和定时器都带着旧 epoch，提交后其状态更新自然失效。epoch 只在上述控制帧体中出现，DATA/ACK 不带。

1. 客户端发送 RESUME，头部 `ack = C.rx` 表示最后连续接收的下行序号。服务端验证令牌、保护方式、固定参数和水位，启用玩家认证时还需核对凭据与原身份。服务端检查自己的历史覆盖完整下行区间 `(C.rx, S.txLast]`。通过后隔离旧链路、预留该区间，响应 RESUME_OK。响应头部的 `ack = S.rx` 表示最后连续接收的上行序号。两端仍核对 `本地.txAck ≤ 对端.rx ≤ 本地.txTried` 及 `对端.txAck ≤ 本地.rx ≤ 对端.txTried`，防止确认回退或超前。
2. 客户端检查自己的历史覆盖完整上行区间 `(S.rx, C.txLast]`。任一端缺一包就发 `REJECT(CursorMismatch)`。服务端可在 RESUME 后拒绝，客户端可在 RESUME_OK 后用 REJECT 结束候选。两端都通过才交换 READY / READY_OK，在此之前候选不承载业务 DATA。新包在正常配额内追加到预留区间之后，已经承诺的包保持有效。
3. 两端首次预留时各自固定 `replayEnd = txLast`，通过 READY 和 READY_OK 交换。未完成的恢复重试时沿用原值。对端的截止序号至少覆盖它在 RESUME 或 RESUME_OK 中报告的 `txTried`。服务端收到匹配的 READY 后提交，先写 READY_OK。客户端收到匹配的 READY_OK 后提交。各自进入 `Recovering`，向业务报告 `OnReconnect`，按握手通告的流控状态补发 `(对端.rx, 本端.replayEnd]`。`Retransmits` 累计这个区间成功写出的 DATA，包括离线已编号而首次上链的包。
4. 业务协程按序记录 `OnMessage` 成功返回的最后序号 `handled`。它跨链路保留，可能落后于已经确认入队的 `rx`。写者发完自己的补发区间，且 `handled == 对端.replayEnd` 时，发送一次 RESUME_DONE。即使双方补发区间均为空，也要等待此前已入队的回调处理完并交换确认。ACK、PING、PONG、CLOSE 和流控在此期间正常工作。
5. 每端等自己的 RESUME_DONE 写成功，并收到对端同一代次的 RESUME_DONE 后进入 `Active`，通知 `OnResumeComplete`，按序发送排队的新消息。确认须覆盖本端截止序号，且对端的补发 DATA 已收齐。错误代次、重复确认、提前确认或提前发送新 DATA 都会导致 `ProtocolError`。校验失败的帧不推进 ACK。
6. 同一时刻只允许一个候选绑定，其他尝试返回 `Busy`。每次预留的 `epoch` 单调递增。旧链路的 DATA、ACK、RESUME_DONE、写完成和定时器事件不能修改新绑定。若补发途中再次断线，本端放弃未完成的确认，保留原补发截止序号。下次按最新 `rx` 和现存缓存重新校验，已入队的消息无需重复投递。上轮等待发送的新消息仍在原截止序号之后。
7. 候选中断或握手超时会释放候选槽。客户端从 OPEN_OK 起持有恢复资料，即使丢失首次 READY_OK 也能恢复。首次通过 RESUME 建立的本端会话仍只触发 `OnOpen`，同样执行双向确认。OPEN_OK 丢失的未公布会话按期限回收，客户端可重新 OPEN。失败尝试沿用原离线截止时间，已提交会话再次断线才开启新宽限期。

**恢复示例**　客户端已编号到 45，服务端已编号到 105。客户端上报 `C.rx=104`，服务端上报 `S.rx=42`。双方均可覆盖时，客户端补 43、44、45，服务端补 105。若客户端只剩 44、45，即使服务端还保留 105，两端也都发送零条恢复 DATA。[实测序号与验收命令](bidirectional-resume.md)

### 7.3 拒绝、关闭与客户端动作

`REJECT` 作用于候选链路，拒绝后服务端按原宽限期保留挂起会话。若服务端尚未接受候选，原有活动绑定可继续运行。已绑定链路上的 `CLOSE` 终止逻辑会话。客户端按原因决定下一步。

| reason | 使用场景 | 客户端动作 |
| --- | --- | --- |
| `1 AuthDenied` | 凭据无效，或恢复令牌、租户、玩家身份不匹配。 | 停止本次登录或恢复，向业务返回认证错误。更新凭据后可重新登录。 |
| `2 SessionGone` | 原进程找不到可恢复的 ID，包括到期、被淘汰或进程重启。 | 结束旧 Session。新 OPEN 登录，由业务同步状态。 |
| `3 CursorMismatch` | 双向水位或缓冲连续性检查失败。 | 结束旧 Session，新 OPEN 后全量同步。 |
| `4 Incompatible` | 链路握手成功后，端点不能满足合法的压缩或容量参数，例如监听器已禁用原会话选定的 LZ4。 | 保留已有会话，按第 9 节的退避策略在原端点重试 OPEN 或 RESUME。 |
| `5 Busy` | 候选槽已被占用，或端点暂时无认证资源。 | 在 `Connect` 的 ctx 或恢复宽限期内退避重试。临时 I/O 错误同样处理。 |
| `6 Shutdown` | 停服端点可回 `REJECT(Shutdown)`，活动会话收到 `CLOSE(Shutdown)`。所有者撤销旧 ID 的恢复资格。 | 停止重试。尚未交付会话时 `Connect` 返回 `session.Shutdown`，已交付时由 `OnClose` 报告。业务决定何时重新登录并同步状态。 |
| `7 Normal` | 业务正常关闭，发送 `CLOSE(Normal)`。 | 结束当前 Session 和自动重拨，向等待者报告正常关闭。 |
| `8 ProtocolError` | 帧含非法类型、标志、长度、状态或未来 ACK。 | 候选上结束本次握手并报告协议错误。活动绑定检测到违规时尽力发 `CLOSE(ProtocolError)`。发送或收到此 CLOSE 都终止会话并上报。 |
| `9 EncryptionMismatch` | 模式不被允许、网关身份公钥不匹配、签名或换钥确认校验失败，或恢复时加密、外层 TLS、认证要求发生变化。 | 立即停止重试。首次连接通过 `Connect` 返回错误，已交付的会话通过 `OnClose` 报告原因。 |

### 7.4 恢复边界

恢复部署单位是**单个服务进程**。重拨同一地址也可能被路由到不同进程。要恢复原会话，请确保重拨能到达持有该会话的进程及其 `registry`。启用 AES-GCM 时，SessionID 和令牌位于密文中，普通负载均衡器无法据此把重拨分配给原实例。进程退出后，在其他实例上发起新 OPEN 并同步游戏状态。将来的跨节点迁移还需一致地移交双向水位、未确认载荷、已确认未消费的队列、身份和所有者租约。

## 8. 公共 API

### 8.1 session

```go
package session

type ID [16]byte

type EventHandler interface {
    OnMessage(ctx context.Context, s Session, payload []byte) error
    OnDisconnect(s Session, cause error)
    OnReconnect(s Session)
    OnResumeComplete(s Session)
    OnClose(s Session, cause error)
}

type Session interface {
    ID() ID
    Context() any
    SetContext(value any)
    Send(ctx context.Context, payload []byte) error
    TrySend(payload []byte) error
    Close(ctx context.Context) error
}

type BatchSender interface {
    SendBatch(ctx context.Context, payloads [][]byte) error
}

type Diagnostics interface {
    Stats() Stats
}
```

| 入口 | 可依赖的行为 |
| --- | --- |
| `Send` / `TrySend` | 成功返回 `nil`，此时本地已复制载荷，调用方可复用切片。`nil` 和零长度切片都发送一条空 DATA。`Send` 在容量不足时等到有空间或 ctx 结束。处于 `Recovering` 或带受保护队列的 `Detached` 时，`Send`、`SendBatch` 若无法立即入队则返回 `session.ErrWouldBlock`，已等待空间的调用也会醒来重新检查。`TrySend` 在暂时缺少容量时立即返回 `ErrWouldBlock`。单条载荷超过对端上限返回 `ErrTooLarge`。 |
| `session.BatchSender` | 通过类型断言取得 `SendBatch`，一次按顺序提交整批。空批返回 `nil`，单条超长或整批超过固定容量返回 `ErrTooLarge`。其余失败也不会部分入队。 |
| `session.Diagnostics` | `Stats()` 提供当前状态、累计入队和确认数、收发缓冲占用、重发次数及 RTT。监控可等待快照中的 `AckChanged` 观察下一次累计确认推进或会话关闭。 |
| `Context` / `SetContext` | 读写该逻辑会话在本端关联的业务值。初值为 `nil`，断线恢复时保留。方法可并发调用，业务负责同步对值内容的并发修改。 |
| `OnOpen` | 每个成功建立的逻辑会话调用一次，可在回调中直接发送。回调的 ctx 在逻辑会话终止时取消。 |
| `OnMessage` | 每次交付一条完整的业务载荷。wire 已验证并按需解压，应用可修改或长期持有字节切片。返回错误会结束当前会话，并将这个错误交给本端 `OnClose`。 |
| `OnDisconnect` | 本端检测到已建立的链路中断时调用，`cause` 给出掉线原因。每段离线期只通知一次，整个重试期间保留逻辑会话。 |
| `OnReconnect` | 原会话绑定新链路，开始补发。继续使用原来的 `Session`、业务值和 ctx。 |
| `OnResumeComplete` | 同一轮 `OnReconnect` 后双方都处理完补发消息时调用一次。中断或失败的恢复在本端没有完成通知。首次登录不触发。 |
| `OnClose` | 逻辑会话结束时调用一次。正常关闭的 cause 为 `nil`，协议终止时为对应的 `session.Reason`。应用错误保留在产生错误的一端，对端收到 `CLOSE(Normal)` 时按正常关闭处理。 |
| `Close` | 停止接受新发送，等待对端确认此前入队的数据，再发送 `CLOSE(Normal)`。断线期间允许恢复并继续排空。同步等待期间 ctx 取消或到期会结束本地会话并返回 `ctx.Err()`，恢复失败则返回会话原因。补发时可能依赖回调返回的关闭按下文异步处理。 |

从预留到双向确认完成，若仍有未确认的发送，且对端的补发截止序号尚未确定或本端尚未处理到该序号，`Close` 需要防止等待回调自身返回。使用回调 ctx、其子上下文或任何无截止时间的上下文关闭时，`Close` 会返回 `session.ErrWouldBlock`。此时已经停止接收新发送，后台继续使用原 ctx 等待 ACK 并关闭。回调应处理这个错误并返回 `nil`，让补发继续。ctx 取消或到期会中止排空。`Client.Close` 同样立即返回该错误，避免等待自身参与的恢复流程。

两端都在每个逻辑会话独立的 goroutine 中依次调用 `OnOpen`、各次 `OnMessage`、`OnClose`。`OnOpen` 返回后，`OnDisconnect`、`OnReconnect`、`OnResumeComplete` 在独立的 goroutine 中按序交付，可以与 `OnMessage` 并发执行。写者无需等待完成通知回调返回。`OnMessage` 内可以为补发消息生成回复，但不能同步等待这些回复的确认或 `OnResumeComplete`。需要排空回复时请在 `OnResumeComplete` 或独立协程中用有期限的 ctx 调用 `Close`。网络库以 `OnMessage` 成功返回为处理完成，业务自行启动的异步工作需要自行同步。

`OnClose` 在这些通知结束后调用。不同会话可以并发调用同一个 handler。慢处理占满有界接收队列时，协议流控会暂停对端发送。收到 `CLOSE(Normal)` 时，会话取消业务 ctx。接收端仍按序将已入队的载荷交给 `OnMessage`，直到队列耗尽或方法返回错误，然后调用 `OnClose`。因此最后几次 `OnMessage` 可能收到已取消的 ctx。

#### 线协议版本

当前只支持 `we-net/4`。`we-net/3` 要求初始独立 ACK，并拒绝带 `Paused` 的 READY 或 READY_OK。客户端和服务端须配套升级并建立新会话。自研客户端可使用[握手与记录测试向量](../internal/protocol/secure/testdata/handshake-v4.json)和第 5.1 节的 [DATA 样例](#51-帧格式)核对实现。

### 8.2 server

```go
package server

type Principal struct {
    TenantID string
    PlayerID string
}

type Authenticator func(ctx context.Context, credential []byte) (Principal, error)

type EventHandler interface {
    session.EventHandler
    OnBoot(s *Server)
    OnShutdown(s *Server)
    OnOpen(ctx context.Context, s session.Session, principal Principal)
}

type BuiltinHandler struct{ session.BuiltinHandler }
type Option func(*Server) error

type Stats struct {
    ActiveSessions     uint64 `json:"active_sessions"`
    DetachedSessions   uint64 `json:"detached_sessions"`
    DetachedBytes      uint64 `json:"detached_bytes"`
    HandshakesInFlight uint64 `json:"handshakes_in_flight"`
    SendBufBytes       uint64 `json:"send_buf_bytes"`
    RecvBufBytes       uint64 `json:"recv_buf_bytes"`
    ResumeAttempts     uint64 `json:"resume_attempts"`
    ResumeSuccesses    uint64 `json:"resume_successes"`
    ResumeFailures     uint64 `json:"resume_failures"`
    DetachedEvictions  uint64 `json:"detached_evictions"`
    Retransmits        uint64 `json:"retransmits"`
    Duplicates         uint64 `json:"duplicates"`
}

func New(listen []string, handler EventHandler, opts ...Option) (*Server, error)
func WithAuthenticator(fn Authenticator) Option
func WithEncryption(enabled bool) Option
func WithServerKey(key ed25519.PrivateKey) Option
func WithRSAKeyPoolSize(n int) Option
func (s *Server) RotateRSAKeys() error
func WithCompression(enabled bool) Option
func (s *Server) Serve(ctx context.Context) error
func (s *Server) Shutdown(ctx context.Context) error
func (s *Server) Stats() Stats
```

`New` 要求至少一个监听端点和一个 `EventHandler`。使用 `BuiltinHandler{}` 可接受默认的空实现。玩家认证、压缩、协议加密默认都关闭。`WithAuthenticator(fn)` 开启玩家认证，`WithCompression(true)` 允许协商 LZ4。

| 服务端加密选项 | `New` 的行为 |
| --- | --- |
| 省略加密选项或仅传 `WithEncryption(false)` | 关闭协议加密，跳过密钥生成。 |
| `WithEncryption(true)` | 开启 RSA 换钥和 AES-GCM，为本实例生成一对仅存于内存的 Ed25519 身份密钥。 |
| `WithServerKey(key)`，可同时传 `WithEncryption(true)` | 开启加密，使用传入的 Ed25519 身份私钥，选项顺序不限。 |
| `WithEncryption(false)` 与 `WithServerKey(key)` | 两项冲突，返回错误，选项顺序不限。 |

同一实例的所有监听地址、首次连接和重连共用一个身份。自动生成的身份随实例重建而改变。需要固定身份时，由应用保存私钥并在重启时再次传入。会话仍保存在进程内，重启后玩家需要重新登录。

`WithRSAKeyPoolSize(n)` 只在加密模式下有效，要求正整数。`RotateRSAKeys()` 生成新的完整密钥池后一次切换，进行中的握手保留原先选中的密钥，Ed25519 身份保持不变。其他配置包括 `WithDriver(...)`、`WithGracePeriod(d)`、`WithLimits(limits)`、`WithLogger(l)`。`WithLimits` 包含本端接收上限、各项预算及握手和控制帧限制。

`Serve` 打开所有监听器后调用一次 `OnBoot`，随后开始接入。部分监听失败则回收已打开的监听器并返回错误。首次 READY 提交后，服务端调用 `OnOpen(ctx, s, principal)`。匿名会话传入 `Principal{}`，启用认证时传入校验函数返回的身份。业务可用 `s.SetContext` 保存玩家数据，后续的事件方法可用 `s.Context()` 取回。首条 DATA 可以提前在预算内入队。恢复绑定提交后，服务端调用 `OnReconnect(s)`，完成双向补发处理后调用 `OnResumeComplete(s)`，沿用原会话和身份。

`Shutdown(ctx)` 停止监听、候选绑定和新的发送入队，撤销恢复资格并回收挂起会话。活动绑定继续发送已入队消息、接收确认，直到 `txAck == txLast` 或 ctx 到期。对仍可写的绑定尽力发 `CLOSE(Shutdown)` 后关闭，终止会话等待和业务 ctx。完成回收并等待业务回调结束后，同一次成功启动的服务调用一次 `OnShutdown`，并发停服共用此次关闭。客户端动作见第 7.3 节。

`Stats()` 返回进程内该 Server 的快照。活动数包含 `Active` 和 `Recovering`。活动数、挂起数、挂起字节、在握手数和收发缓冲字节为当前值。挂起数含尚未提交的恢复候选。其余字段是 Server 生命周期累计值，接到 RESUME 计尝试，READY 提交计成功，失败或超时计失败。

### 8.3 server 内部流程

- 每个监听端点一个 accept 循环。按远端 IP 限制同时打开的连接（默认 128）和未完成的握手（默认 8），每进程最多 256 个并发握手。开始高成本操作前取得额度，超限立即关闭。失败、超时和正常退出均归还对应额度。
- 自接入起，链路模式握手、OPEN/RESUME 到 READY 的候选握手共享 5 s 截止时间。开启认证时，`Authenticator` 接受派生 ctx，默认最多 2 s 且受握手剩余时间限制。OPEN 保存返回的租户/玩家，RESUME 再次校验身份。匿名和认证会话均需校验恢复令牌。
- 每条链路对握手后的入站控制帧使用令牌桶，默认 256 帧/s、突发 512 帧，超限终止该链路。出站合并相同状态的 ACK，心跳与必需的流控通告使用控制额度。日志、错误和跟踪对 `token`、`credential` 脱敏，不记录原值、原始认证帧或带凭据的错误正文。
- `registry` 以 `SessionID` 分片索引 `*entry`（所有者、状态、最后活跃、宽限定时器、协议引擎）。路由到同一进程的多个监听器共享该索引。
- 协议引擎负责水位、缓冲和链路代次。每个会话的业务回调在独立 goroutine 中消费接收队列，通过 `Session` 发送。
- 宽限期由共享时间轮管理；过期条目在注册表锁内摘除，再由引擎执行最终关闭和令牌撤销。

### 8.4 client

```go
package client

type EventHandler interface {
    session.EventHandler
    OnOpen(ctx context.Context, s session.Session)
}

type BuiltinHandler struct{ session.BuiltinHandler }
type Option func(*Client) error

type Stats struct {
    DialAttempts     uint64        `json:"dial_attempts"`
    ResumeAttempts   uint64        `json:"resume_attempts"`
    ResumeSuccesses  uint64        `json:"resume_successes"`
    ResumeFailures   uint64        `json:"resume_failures"`
    Retransmits      uint64        `json:"retransmits"`
    Duplicates       uint64        `json:"duplicates"`
    SendBufBytes     uint64        `json:"send_buf_bytes"`
    RecvBufBytes     uint64        `json:"recv_buf_bytes"`
    RTT              time.Duration `json:"rtt"`
}

func New(endpoint string, handler EventHandler, opts ...Option) (*Client, error)
func WithServerPublicKey(key ed25519.PublicKey) Option
func WithTrustedWSS() Option
func WithCompression(enabled bool) Option
func (c *Client) Connect(ctx context.Context) (session.Session, error)
func (c *Client) Close(ctx context.Context) error
func (c *Client) Stats() Stats
```

`New` 要求一个 `scheme://host:port[/path]` 地址和一个 `EventHandler`。默认使用[自动模式](#52-链路握手)，按服务端配置选择加密、协商压缩和判断是否需要玩家凭据。使用 `WithServerPublicKey(key)` 启用严格模式。可选的 `WithTrustedWSS()` 仅约束传输层，要求内置 WSS 驱动启用证书验证，不影响严格模式。服务端请求玩家凭据时调用 `WithCredentials(fn)` 提供的函数，省略该选项时由服务端校验空凭据。匿名服务端跳过此回调。其他配置包括 `WithDriver(...)`、`WithReconnect(policy)`、`WithLimits(limits)`、`WithCompression(enabled)`、`WithTLSConfig(cfg)`、`WithLogger(l)`。

`Connect(ctx)` 等待首次握手完成。并发调用共享一次登录，发起者的 ctx 限制整个登录过程，其他调用方可独立取消等待。收到 OPEN_OK 后先保存会话 ID、令牌、代次和宽限期。即使 READY_OK 丢失，下一次也用 RESUME 恢复同一会话。首次登录超时或取消时返回 `ctx.Err()`，释放未交付的会话，不调用业务回调。

首次登录成功后调用一次 `OnOpen`。会话存续期间，`Connect` 返回同一对象。断线后由后台恢复。重新绑定时调用 `OnReconnect`，双向补发处理完成时调用 `OnResumeComplete`，最终失败时由 `OnClose` 报告原因。会话结束后可再次 `Connect` 发起新的 OPEN。切换地址或协议时，业务用新地址创建另一个 `Client`，重新登录并同步游戏状态。

`Client.Close(ctx)` 永久关闭客户端。若仍在首次登录，取消登录并等待清理。若已交付会话，先用 `Session.Close(ctx)` 排空，再等待恢复循环退出。客户端 `Stats` 中的缓冲字节数和 RTT 为瞬时值，其余为 Client 生命周期累计值。发起 RESUME 计尝试，收到有效 READY_OK 并激活绑定后计成功。

## 9. 重连与退避

`Client` 保存固定的地址、驱动和配置，以及当前 `login` 和累计统计。一次 `login` 持有会话引擎、网关身份公钥、恢复凭据和退避进度。`ready` 通知等待者首次登录的结果，`done` 表示该次登录和后续恢复已结束。一次只有一个拨号循环。

1. 首次 `Connect` 立即拨号。临时 I/O 错误、`Busy` 和 `Incompatible` 在原地址退避重试。收到 `Shutdown`、`EncryptionMismatch` 等终止原因时按第 7.3 节处理。
2. 默认初始 `n=0`，令 `base = min(5 s, 100 ms × 2ⁿ)`。每次可重试的失败后在 `[base/2, base]` 中均匀取等待时长，再递增 `n`（达到上限后保持）。首次等待为 50～100 ms。连续 Active 不足 30 s 又断线时先退避再重拨。连续 Active 满 30 s 后断线则将 `n` 清零，并立即尝试恢复。
3. 每次拨号和候选握手分别最多 5 s。交付会话前受 `Connect(ctx)` 约束，交付后由会话生命周期控制。已有会话 ID 时，同一次掉线期间的所有退避、重拨和恢复握手共用首次离线时间加宽限期这一截止时间。到期后以 `SessionGone` 结束会话。
4. 活动链路空闲 10 s 发 PING，等待流控放行时也至少每 10 s 探测一次。读者可继续读链路时，30 s 内无有效入站帧则解绑。两端使用各自的单调时钟，服务端独立执行到期回收。

协议引擎跟踪 `Opening → Active → Detached → Resuming → Recovering → Active` 及最终的 `Closed` 状态。应用可从 `session.Diagnostics` 读取当前状态。事件方法在协议锁外执行，宽限期由服务端共享定时器管理。

## 10. 并发模型与关闭

- 每条活动链路一个读循环、一个写循环；会话状态（水位、缓冲、绑定）只有一个串行修改入口。
- 网络 I/O、压缩、解密和业务代码都在锁外运行。
- 读取者完成解压后，在提交消息与水位的临界区再次核对链路代次。写者在锁外编码，提交载荷替换时复核条目是否仍有效。
- 写者持有缓冲条目的独立引用。ACK 释放在途额度，环槽按最近 N 条和当前待发范围复用。实际发送字节额度在最后一个引用归还时释放。
- 解绑时隔离旧代次、记录离线起点，随后取消 I/O 并回收旧循环。过期与容量淘汰共用同一最终关闭路径。
- 应用调用 `Close(ctx)` 后，协议层等待发送队列的累计确认并尽力发送 `CLOSE(Normal)`。`Shutdown` 按第 8.2 节保留活动写者直到排空或到期。会话终止会取消业务 ctx、唤醒等待者并释放发送历史。
- 所有 goroutine 都有 ctx 或 done 通道出口；测试用 `goleak` 检查。

## 11. 压测工具 wenetbench

```sh
wenetbench serve -listen tcp://127.0.0.1:7000 -listen ws://127.0.0.1:7001/game \
  -listen kcp://127.0.0.1:7002 -public-key-out ./bench.pub \
  -max-conns-per-ip 2048 -max-handshakes-per-ip 64

wenetbench run -endpoint tcp://127.0.0.1:7000 \
  -server-key ./bench.pub -scenario resume -clients 1000 -ramp 30s -duration 2m \
  -rate 20 -payload 256 -disconnect-every 15s -seed 42 -json run.json
```

| 参数 | 含义 |
| --- | --- |
| `-max-conns-per-ip` / `-max-handshakes-per-ip` | `serve` 的单 IP 连接和并发握手上限。示例为同一回环 IP 的 1,000 个客户端设定压测额度。 |
| `-server-key` | `run` 默认自动适配。示例传入 `serve` 导出的 Ed25519 公钥文件来启用严格模式。 |
| `-endpoint` | `run` 使用的单个地址。`serve` 可多次指定 `-listen`。 |
| `-rate` | 每个活跃玩家每秒计划发送的消息数。 |
| `-duration` | 爬坡后的稳态时长。 |
| `-scenario` | `echo`、`push`、`resume`、`slow`、`compress`、`mixed`。 |
| `-disconnect-every` | 周期性主动断链，验证恢复。 |
| `-seed` | 固定负载与故障注入序列，保证可复现。 |

`resume` 场景每次断线后重拨原地址，校验 SessionID 保持不变。不同传输协议可分别运行一次，报告中的 `config.endpoint` 记录本次选定的地址。虚拟玩家在载荷内放独立业务流水号；接收端按 `(runID, playerID, direction)` 计数，记录缺口、重复、乱序和内容校验失败。结束时停止生成新消息，限时等待双方排空，再核对所有成功 `Send` 的流水号；任一缺失、重复、乱序、内容不符或排空超时都返回非零退出码，并在 JSON 中保留首个出错方向和序号。

| 场景 | 回答的问题 |
| --- | --- |
| 空载长连、匀速小包、固定速率突发 | 每连接内存、心跳开销、排队延迟、每秒消息数与有效载荷字节数。 |
| 双向推送、慢消费者 | 双方队列满时 ACK、探测与流控是否继续；消费恢复后能否按序排空。 |
| 断线风暴、原端点恢复 | 首次失联→READY_OK、→积压排空的耗时；宽限期内恢复成功率；旧连接迟到是否影响新会话。 |
| 压缩对照、不同消息大小 | `none`/`lz4` 对可压缩与随机数据的链路字节、CPU、分配量、p99 延迟。 |
| 弱网与丢 ACK | `tc netem` 作用于真实传输。会话层故障注入在认证解密后、状态机提交前操作 DATA/ACK，在指定序号上截断、跳号或阻塞。 |
| 小包与挂起容量 | 比较单条与批量 16 条的分配数、系统调用/消息、p99 延迟。记录断线风暴下的 `DetachedBytes`、淘汰数与堆峰值。 |

报告输出计划发送、成功入缓冲、累计确认、业务实收和排空超时。延迟直方图统计计划发出至回显到达、入缓冲至收到 ACK、恢复耗时的 p50/p95/p99。JSON 记录 Git 提交、Go 版本、硬件、OS、拓扑、协议、随机种子、压缩参数及实际接入限额。服务端从 `Stats()` 读取活动/挂起会话、收发缓冲字节、重发数、重复接收数和恢复结果，从系统与 Go 运行时采集 CPU、堆和 goroutine 数。

## 12. 测试与验收

| 层级 | 内容 |
| --- | --- |
| wire | 固定向量覆盖第 5.1 节的 `hi` 和 512 个 `a`，以及空载荷、65,501 B 上限、LZ4 块截断与多余字节。用 60 KiB/8 KiB 两个方向验证发送、接收和恢复后的边界。fuzz 覆盖非法标志、长度和解压超限。 |
| secure | 签名、RSA 换钥与 AES-GCM 向量、双端加解密、记录计数器、认证失败、令牌恒时比较。 |
| sendbuf/ack | 假时钟覆盖零值、等值、回退、未来 ACK 和满在途窗口补发。跳号 DATA 的捎带 ACK 也被丢弃。累计 ACK 释放在途额度，已确认的最近 N 条仍占缓存。 |
| recvbuf/流控 | 低水位暂停、跨高水位和全局额度唤醒。验证一条待入队 DATA 的背压、按序放行及解绑丢弃。PONG 推进水位时继续暂停，等值无 Paused 独立 ACK 放行，旧代次 ACK 无效。 |
| 缓冲与批量 API | 首发压缩替换原载荷，重传/换链复用帧体并重新加密。取消和超容时批量提交不留半批或序号空洞。持有并修改已交付的 `OnMessage` 载荷，后续交付、池复用和关闭后互不影响。 |
| resume | 在 DATA/ACK、RESUME_OK、READY、READY_OK、RESUME_DONE 前后断线，验证参数沿用、暂停状态再通告、身份一致、并发接管和旧链路围栏。覆盖宽限期到期、最老挂起会话淘汰与 READY 竞争、服务重启。 |
| API 与生命周期 | 检查 OnBoot、OnOpen、OnMessage、OnDisconnect、OnReconnect、OnResumeComplete、OnClose 和 OnShutdown 的顺序及次数，覆盖补发中发送、满队列和回调关闭。假时钟覆盖 Connect 取消、同一端点退避重试、短时抖动与稳定后退避复位。验证 Shutdown 在会话交付前后的错误通知和业务重新登录。 |
| 接入限制 | 每 IP 连接/握手数与全局握手数分别封顶。检查 5 s 握手截止、认证 ctx 传播、控制帧突发限额、失败路径额度归还及敏感字段脱敏。 |
| 适配器 | TCP 拆包/粘包/短写、WS 分片/文本帧、KCP 底层丢包。三者均按写入顺序读出完整记录。截断后断链，密文记录故障由 secure 测试验证认证失败。 |
| 端到端 | TCP、WS、WSS、KCP 分别通过同一地址恢复的矩阵、`go test -race ./...`、goleak 和吞吐/分配基线。 |

验收门槛：

- 正常排空后，成功 `Send` 的业务流水号与对端实收逐条相等；乱序、重复、丢失均为零。
- 任意断点恢复后，双方按原顺序继续交付；旧链路迟到事件不改变新绑定。
- 畸形帧、认证失败、长度越界、截断的 LZ4 块都不推进水位。
- 关闭后连接、定时器、队列引用和 goroutine 回到基线。

## 13. 实施顺序

| 阶段 | 产物 | 完成条件 |
| --- | --- | --- |
| M1 链路与帧 | 按第 8 节冻结公共 API，实现有序 `Link`、TCP/WS/KCP、帧编解码、AES-GCM 和压缩 | 记录前缀契约、双向 `maxPlain`、两种 DATA 格式、固定向量和非法输入验证通过。 |
| M2 有序会话 | 双向发送环、累计 ACK、收发流控、超时、批量读写和载荷所有权 | 故障注入后按序收齐，覆盖跳号断链、暂停解除和配额唤醒，记录小包和压缩分配基线。 |
| M3 两端与恢复 | 认证与回调、重拨退避、两阶段绑定、挂起预算、关闭和聚合统计 | 原端点恢复、候选断点、容量淘汰、停服及接入限流通过，记录挂起内存峰值。 |
| M4 压测与发布 | `wenetbench`、回显示例、指标、可复现基线 | `go test -race ./...`、fuzz、goleak 通过；固定机器跑 1,000 玩家 × 20 msg/s 与慢消费场景，指标写入发布说明。 |

## 14. 关键取舍

- **协议版本**。每条链路都使用 `we-net/4`，拒绝未知版本，不自动回退。
- **逐消息 LZ4** 允许独立重发。启用 AES-GCM 时，未压缩 DATA 固定开销为 34 B（18 B 公共头和 16 B 标签），压缩 DATA 为 36 B 加 LZ4 块长度，两者均另计适配器封装。
- **网关身份**。TCP、WS、KCP 和 WSS 共用同一个 Ed25519 验签公钥。WSS 可额外用 TLS 保护 HTTP 层。
- **内存恢复** 依赖原进程仍持有队列、身份和水位。宽限期或容量淘汰结束这项保证。
- **单写者与批量 API** 保留每条消息独立的序号、ACK 提交点和压缩决策，`SendBatch` 一次提交多条业务载荷。
