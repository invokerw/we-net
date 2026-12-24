# we-net 游戏网络库实现设计

面向游戏长连接的 Go 网络库。`transport` 在一条物理链路上按写入顺序交付完整记录。会话层负责消息确认、有序交付和有界的跨链路续传。每个客户端固定使用一个端点，断线后重拨原地址。恢复成功后，游戏逻辑仍然通过同一个 `session.Session` 发送消息，通过 `OnMessage` 按序接收完整载荷。

参考实现位于 `~/code/server/test-demo/misc/net`。本文沿用它"适配器 + 事件回调 + `WithXxx` 选项"的组织方式和命名习惯，但把物理连接与逻辑会话拆开：参考实现里的 `transport.Session` 是物理连接，新库把它改名为 `transport.Link`，`Session` 这个名字留给跨链路存活的逻辑会话。

实现使用撰写时可用的最新稳定 Go 工具链，`go.mod` 固定版本，CI 与压测报告记录完整工具链版本。运行时第三方依赖限定为 `kcp-go/v5`、`gorilla/websocket`、`pierrec/lz4/v4`。握手和加密使用标准库，保证 linux/darwin/windows 可构建。

## 1. 目标与边界

### 1.1 目标

- 明确分层：`transport` → `session` 契约 → `internal/protocol` → `server` / `client`。
- TCP、WebSocket、KCP 共用有序可靠的 `Link` 契约。新增驱动应通过第 4.1 节的记录流契约测试。
- 每个方向独立编号，按序交付并去重。短暂断线时从有限历史中补发。缺少历史或接收过载时结束旧会话，由游戏层同步状态。
- 断线后按指数退避策略重拨原端点，用 `SessionID + token` 恢复原会话。
- 服务端默认明文传输未压缩的消息。逐消息 LZ4 压缩和 AES-GCM 加密可独立启用。玩家认证由应用协议完成。
- 提供压测工具 `wenetbench`，覆盖吞吐、延迟、断线恢复、弱网和慢消费场景。
- 各层通过 `Stats` 提供诊断信息，应用可订阅掉线和恢复通知，也可接入 pprof。

### 1.2 非目标

- 不做游戏业务 RPC、协议代码生成、房间/匹配等框架能力；这些可以像参考目录的 `mrpc`、`mnet` 一样建在本库之上。
- 会话支持单进程内恢复，同一进程的多个监听端点共享会话索引。业务负责选择端点，以及切换端点或服务进程重启后的登录和状态同步。
- UDP 承载使用 KCP。原始数据报接入需要额外的可靠、有序交付机制，见第 4.3 节。
- 不内置 NAT 穿透、中继、网关集群。

每个会话的每个方向只有一条有序消息流。大消息或底层丢包重传会阻塞同方向后续消息（队头阻塞，HOL）。对延迟要求不同的聊天和位置同步可使用独立会话与链路。单条消息超过服务端下发的 `maxPlain` 时由业务分片和重组，默认上限为 8 KiB。

首版交付 Go 服务端和 Go 客户端。浏览器通过 WS/WSS 接入，需要实现所选模式的链路握手、帧编解码和恢复状态机。AES-GCM 模式可使用同一组互操作向量验证。

### 1.3 设计原则

1. 适配器识别记录边界。会话引擎解析帧类型、传输序号和 ACK。业务决定 `[]byte` 的编码，自行解析消息号。
2. 序号水位、发送缓冲和接收队列属于逻辑会话，在宽限期和队列容量内跨链路保留。
3. 链路两端各使用一个读者和一个写者。共享状态串行提交，网络 I/O 与业务回调在锁外执行。
4. 网关先下发配置，客户端默认自动适配，也可以预置身份公钥启用严格模式。首次建链选定的加密方式和外层 TLS 在整个会话内固定。
5. **固定容量**　每个会话的收发队列都有独立的槽位上限。应用根据内存和流量决定保留多少会话。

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
| `server` | 监听器、握手、会话索引、宽限期、容量与停服 | `session`、`internal/protocol`、`transport` |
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
│   ├── limits.go           # 会话槽位和历史深度
│   └── reason.go           # 关闭与拒绝原因
├── server/
│   ├── server.go
│   ├── serve.go            # 监听、接入与停服
│   ├── admission.go        # 连接与握手名额管理
│   ├── handshake.go        # 握手与身份校验
│   ├── candidate.go        # OPEN / RESUME 预留、提交和放弃
│   ├── registry.go         # 会话索引、首次启动、冻结与排空
│   ├── offline.go          # 离线状态跟踪与到期回收
│   ├── expiry.go           # 到期时间索引
│   ├── stats.go            # 服务统计
│   └── options.go
├── client/
│   ├── client.go
│   ├── connect.go          # 建连、会话交付、后台恢复和关闭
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
│   ├── timer.go            # 绑定状态机、控制帧调度、心跳与超时
│   ├── inbound.go          # 入站帧校验、接收与 ACK 处理
│   ├── outbound.go         # DATA 排队、帧写出与进度报告
│   ├── lifecycle.go        # 状态变化、快照与停服
│   ├── recovery.go         # 游标、预留与绑定提交
│   ├── sendbuf.go          # DATA 入队与滚动历史
│   ├── recvbuf.go          # 接收队列与处理进度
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
| 1 | `flags u8` | DATA 只允许位 0 `Compressed`。控制帧的所有标志位必须为 0。非法标志按 `ProtocolError` 处理。 |
| 2 | `seq u64` | 本方向 DATA 序号，从 1 开始；控制帧为 0。 |
| 10 | `ack u64` | 本端已连续接收入队的对向 DATA 序号，初始 0。 |

| 类型 | 帧体（按线序） |
| --- | --- |
| `0x01 OPEN` | 空帧体。含公共帧头共 18 B。 |
| `0x02 OPEN_OK` | `epoch:u64, sid:16B, token:32B`。首次 `epoch = 1`，含公共帧头共 74 B。 |
| `0x03 RESUME` | `sid:16B, token:32B, txAck:u64, txTried:u64`。头部 `ack` 为客户端快照的 `rx`。 |
| `0x04 RESUME_OK` | `epoch:u64, txAck:u64, txTried:u64`。头部 `ack` 为服务端快照的 `rx`。 |
| `0x05 READY` / `0x06 READY_OK` | 帧头用 `ack` 通告接收进度，`flags` 固定为 0。首次 OPEN 的确认帧体为 `epoch:u64`（值为 1）。恢复时携带 `epoch:u64, replayEnd:u64`，`epoch > 1`，`replayEnd` 是本端补发截止序号。 |
| `0x07 REJECT` / `0x0F CLOSE` | `reason:u16`。REJECT 只关闭候选链路，CLOSE 结束逻辑会话。 |
| `0x10 DATA` | 业务帧，帧体自偏移 18 开始。无标志时直接携带一次 `Send` 的原始字节串，长度可为 0。置 `Compressed` 时携带 `plainLen:u16` 和一个独立的原始 LZ4 块（LZ4 block，无帧头、无字典）。 |
| `0x12 PING` / `0x13 PONG` | `id:u64`，PONG 原样回显，发送端用本地单调时钟算 RTT。 |
| `0x14 RESUME_DONE` | `epoch:u64`。本端已发完补发区间，且成功处理了对端截至 `replayEnd` 的所有消息。头部 `ack` 必须等于对端的 `replayEnd`。 |
| `0x15 CLOSE_OK` | 空帧体。回复当前链路的 CLOSE，头部 `ack` 为本端已连续接收入队的最后一个序号。 |

OPEN、OPEN_OK 和 RESUME 的帧体分别固定为 0 B、56 B 和 64 B，拒绝尾随字节。控制帧体上限 4 KiB。`recordLen` 是适配器的记录体长度。下文的 AES-GCM 示例包含 16 B 认证标签，未压缩载荷长度为 `recordLen - 18 - 16`。明文模式直接发送同一帧，因此记录短 16 B。两种模式使用相同的 `maxPlain` 上限。

`maxPlain` 限制**一条 DATA 解压后的业务载荷字节数**，合法范围为 1～65,501 B（65,535 − 18 − 16），默认 8 KiB。网关在 SERVER_HELLO 中下发双向上限。发送端在压缩前检查长度，接收端在分配载荷前验证原始长度或压缩帧声明的解压长度。

压缩编号为 `0=none, 1=lz4`。服务端在 SERVER_HELLO 中指定双向算法。客户端在发出恢复令牌前核对压缩算法、`maxPlain`、`graceMS`、身份和保护方式。服务端在预留时复核通信参数。参数不一致返回 `Incompatible`，身份或保护方式改变返回 `EncryptionMismatch`。

`epoch` 是会话内的链路绑定代次，只出现在 OPEN_OK、RESUME_OK、READY、READY_OK、RESUME_DONE 的帧体中。接收端根据帧所属的本地绑定判断代次，旧链路的迟到帧在提交前被丢弃。

OPEN、OPEN_OK、REJECT 的头部 `ack` 为 0。READY 和 READY_OK 分别携带发送方冻结的 `rx`（首次 OPEN 时为 0），接收方核对与候选快照相等。恢复水位仅在第 7.2 节的提交点生效。活动帧（含 CLOSE、CLOSE_OK）报告发送方当前 `rx`。

收到帧后校验类型与标志、绑定状态、字段和长度（含解压结果），再在当前代次提交。活动帧的 `ack` 上限为本绑定已交给写者的序号，初值为握手确认的对端 `rx`。跳号 DATA 整帧丢弃，包括捎带的 ACK。收到合法 CLOSE 时先并入累计确认，再安排 CLOSE_OK。

`seq=42, ack=18` 的未压缩 DATA 携带 `hi` 时，加密前共 20 B，加密后 `recordLen=36`。

```text
10 00 000000000000002a 0000000000000012 6869
```

同方向下一条 DATA 携带 512 个 ASCII `a` 时，以下是一种合法的压缩编码。`0200` 为大端原长，后面 12 B 是 LZ4 块，加密后 `recordLen=48`。

```text
10 01 000000000000002b 0000000000000012 0200 1f610100ffe8506161616161
```

### 5.2 链路握手

#### we-net/9 服务端先发配置

网关在每条新链路上先发 `SERVER_HELLO`，一次说明加密方式、双向压缩方式、单条消息上限和离线宽限期。加密时同一条记录还携带本次选中的 RSA 换钥公钥、Ed25519 身份公钥和签名。TCP、WS、WSS 可直接下发。当前 KCP 驱动需要客户端先写一条 `START` 才能建立对端连接。

| 网关要求 | 客户端收到配置后的动作 | 随后的会话流程 |
| --- | --- | --- |
| 关闭协议层加密 | 自动模式直接发送空帧体的 `OPEN`，重连时发 `RESUME`。严格模式立即拒绝。 | `OPEN_OK` 或 `RESUME_OK` → `READY`（客户端接收进度）→ `READY_OK`（服务端接收进度）。 |
| RSA + AES-GCM | 验证配置和公钥，发送 `KEY_REQ`，验证 `KEY_ACK` 后启用双向加密。 | 从 `OPEN` 或 `RESUME` 起加密整帧，沿用同一套会话流程。 |

[v9 升级指南](handshake-v9.md)列出了握手版本、签名域和关闭时序。记录加密格式沿用 [v8](handshake-v8.md)。队列配置和恢复规则沿用 [v7](handshake-v7.md)。

| 客户端模式 | 首次连接 | 同一会话的重拨和恢复 |
| --- | --- | --- |
| 默认自动模式 `client.New(endpoint, handler)` | 接受明文或加密。加密时用首包携带的 Ed25519 公钥验签，检查 RSA 公钥后记住身份公钥。 | 已选加密时必须保持加密并匹配记住的身份公钥。会话建立后也禁止从明文切换到加密。 |
| 严格模式 `client.WithServerPublicKey(pub)` | 只接受加密，要求下发的 Ed25519 公钥与预置值一致且签名有效。 | 继续使用预置公钥，新会话也执行相同检查。 |

加密服务端在 `server.New` 时生成仅存内存的 RSA-3072 密钥池，默认一对。每次接入随机选一对，用本实例的 Ed25519 身份私钥签署配置、随机数和两把公钥。身份私钥可以由服务端自动生成，也可以由应用传入。客户端在发 `KEY_REQ` 前完成验签，校验 `KEY_ACK` 成功后才发送 `OPEN` 或 `RESUME`。即使 `KEY_ACK` 或 `OPEN_OK` 丢失，后续重试也拒绝降级。自动模式下记住的签名公钥只在本次会话内有效，显式建立新会话时可以接受新身份。

每次加密握手时，服务端生成独立的 16 B 随机 `ServerKey`。两端各用它创建一个 AES-128-GCM 上下文，供本条链路双向收发。上行和下行分别用方向编号 1 和 2 作为 nonce 前缀。每个方向独立计数，控制帧和 DATA 共用该方向的计数器。标签校验失败、写入结果不确定或计数器即将耗尽时关闭该物理链路，保留上一次有效进度。恢复时使用新的 `ServerKey`，重建帧头并重新加密补发。RSA 密钥池可手动轮换，无法提供逐连接前向保密。

**首次连接的信任边界**　自动模式下，首包的公钥和签名来自同一条链路。中间人可能替换整个首包，诱导客户端使用另一把公钥或接受明文。TCP、WS、KCP 的明文模式会暴露登录载荷、恢复令牌和其他业务消息。需要独立验证身份时，使用可信渠道预置的 Ed25519 公钥，或使用已验证证书和主机名且信任终止点的 WSS。每次 RESUME 都校验恢复令牌，服务端仅保存摘要并以恒定时间比较。

### 5.3 压缩

- 服务端在 HELLO 中选择 `lz4` 后，DATA 按载荷大小尝试编码，默认阈值 512 B。仅当 `2 + LZ4 块长度 < 原始长度` 且整条记录可写入时设置 `Compressed`，其余发送原始载荷。空载荷使用未压缩格式。
- 控制帧使用原始编码。服务端默认选择 `none`。开启 `server.WithCompression(true)` 时选择 `lz4`。恢复链路沿用首次握手结果。逐消息重置仍会暴露单条消息的压缩长度，业务应将秘密和不可信输入分开发送，避免进入同一压缩上下文。
- 收到压缩 DATA 时，先检查算法、两个长度字节和 `plainLen ≤ maxPlain`，再将剩余帧体作为一个 LZ4 块解码到 `plainLen` 字节的缓冲区。解码必须成功且输出长度恰为 `plainLen`。未压缩 DATA 直接检查推导出的长度。
- 发送历史和链路写队列共享同一份 DATA 条目，其中只保存序号和入队时复制的原始载荷。首发和补发均从原文编码，按原序号和当前 `ack` 组帧。启用 AES-GCM 时，每次发送都使用当前链路的密钥和新的 nonce 加密。
- LZ4 编码通过 `sync.Pool` 复用编码器和临时块缓冲区。每次压缩独占一个编码器，将结果复制到本次写入的帧体后归还编码器。解码直接写入接收方拥有的载荷缓冲区。编解码并发数和池中编码器数量均无固定上限。

## 6. 消息顺序、累计 ACK 与重传

每个会话的 C→S 和 S→C 各自独立有序。每端维护以下本地水位。

| 状态 | 含义 |
| --- | --- |
| `txLast` | 已成功提交到发送缓冲的最大序号，包含断线期间排队的数据。 |
| `txTried` | 已尝试写出的最大序号。在首次调用链路写入前推进，写入结果不确定时保留。 |
| `txAck` | 已从活动帧或成功握手获知的对端累计接收序号。 |
| `rx` | 本端已连续接收入会话队列的最大对端序号，初值为 0。 |

每个方向满足 `0 ≤ txAck ≤ txTried ≤ txLast`。`Engine` 保存 `tried` 和 `ack`，供握手、排空和统计共用。`sendBuffer` 只管理历史区间 `(floor, last]` 及其原始载荷。会话关闭前，历史深度为 `H` 时，`floor = max(0, txLast − H)`，可以低于 `txAck`，也可以超过 `txTried`。

例如历史深度为 2、已尝试写到 10、对端确认到 8。入队 11、12 会覆盖 9、10，此时 `floor = 10`，`ack = 8`。随后收到 ACK 9，`ack` 前进到 9，历史仍保留 11、12。再追加 13 会覆盖尚未写出的 11，原链路的写队列仍可正常发出 11。

### 6.1 发送

`Send`、`TrySend` 和 `SendBatch` 在会话锁内检查整批容量、复制载荷、连续编号并追加到 `sendBuffer` 的环形历史。`txLast − txTried` 不能超过 `SendMessages`。批量提交失败时，序号、历史和写队列都保持不变。历史满时，新消息覆盖最早的条目。累计 ACK 不改变历史，覆盖历史也不推进 ACK。

握手直接读写候选链路。提交绑定后，活动控制帧和 DATA 通过当前绑定的 `writeCh` 交给同一个写协程，按 FIFO 顺序发出。`Active` 下，入队同时将 DATA 的引用投递到 `writeCh`。离线、恢复握手及补发期间，新消息只追加到历史。旧链路解绑后丢弃它的写队列，换链只依赖历史和游标。

每条绑定的 [`timerLoop`](../internal/protocol/timer.go) 统一推进 `activeBinding.state`，并把活动控制帧投递到 `writeCh`。收到对端 PING、RESUME_DONE 或 CLOSE、补发回调完成、请求排空和写入进度都会立即唤醒循环。只有定期探测、恢复超时和断链期限依赖时钟。`Engine.drainReason` 记录跨链路的排空请求，一旦设置就拒绝新发送。

[写协程](../internal/protocol/outbound.go) 取到控制帧时，先向 `timerLoop` 报告该帧到达队首。`timerLoop` 复核绑定和会话状态，决定是否写出，补入当前 ACK，并在放行写入前更新应答校验所需的状态。RESUME_DONE 写成功后，写协程另行报告完成。若本端 DONE 已写成功，收到对端 DONE 后，读协程等 `timerLoop` 提交恢复再读下一帧，避免紧随其后的 CLOSE 跳过 `OnResumeComplete`。若本端 DONE 仍在写出，对端已发来 DONE 和新 DATA，则等写成功且恢复完成后再接收新 DATA。仅排队的 DONE 不能放行新 DATA，仅排队的 CLOSE 也不能接受 CLOSE_OK。

首次连接直接进入 `bindingActive`。正常恢复和主动关闭各自的路径如下。

```text
bindingReplaying → bindingDoneQueued → bindingWritingDone → bindingWaitingDone → bindingActive
bindingActive → bindingCloseQueued → bindingCloseSent
```

补发回调直接调用 `Close` 时，若没有待首发 DATA，可从 `bindingReplaying` 直接进入 `bindingCloseQueued`，避免回调等待自身返回。若本端 DONE 已排队或正在写出，先完成这次写入。若还有待首发的回复，等双向 DONE 完成后按序排入回复和 CLOSE。

本端已写完 DONE 但仍在等对端 DONE 时，可以先发 CLOSE。此时使用 `bindingCloseQueuedAfterDone` 和 `bindingCloseSentAfterDone`，保留本端已经写完 DONE 的事实。对端可能在看到 CLOSE 之前发来 DONE 和新 DATA。收到合法的 DONE 后，逻辑会话可以完成恢复，绑定仍停在相应的关闭阶段，发送入口保持关闭。

| 事件 | 当前链路的动作 |
| --- | --- |
| 提交绑定 | 接管完成握手的链路。恢复时将握手保留的 `(对端.rx, txTried]` 的引用一次性排入写队列，后续覆盖历史不影响这批写请求。 |
| 本端处理完对端补发区间 | 在本端补发 DATA 后排入一次 RESUME_DONE。区分已排队、正在写出、写出成功三个阶段，对端只有在本端开始写出后才可能收到完成帧。 |
| 本端成功写出且已收到对端 RESUME_DONE | 检查 `(txTried, txLast]` 是否完整。完整时将这批新消息按序投递并进入 `Active`，有缺口时以 `CursorMismatch` 结束会话。 |
| 定时心跳或收到 PING | 最多排队一个本端 PING。对端的每个 PING 分别排入同编号 PONG。探测时间从实际写出开始计算。 |
| 请求排空 | 禁止新发送，最后一条 DATA 排入后再排入 CLOSE。只有开始写 CLOSE 才接受 CLOSE_OK。双方同时排空时，本端 CLOSE_OK 排在本端 CLOSE 后。 |
| 强制关闭 | 释放历史，跳过积压的 DATA 和普通控制帧，在关闭期限内尽力完成关闭交换。 |

写队列为首发 DATA 和 PONG 各留 `SendMessages` 个名额，另容纳本次补发和各一个 RESUME_DONE、PING、CLOSE、CLOSE_OK。PONG 名额耗尽时，`timerLoop` 暂停接收新的 PING 编号，读协程在会话锁外等待。写入进度、排空请求和超时仍可处理。排队的控制帧不会越过前面的 DATA。

首发和补发都在锁外编码。写协程随后在锁内复核绑定、读取当前 `rx` 并更新本链路的 ACK 上限。首发在调用 `WriteData` 之前推进 `txTried`、释放名额并唤醒等待者。网络 I/O 在锁外执行。即使写入报错，对端也可能已经收到这条 DATA，是否补发由下次握手时对端报告的 `rx` 决定。

`SendBufBytes` 统计发送历史和当前链路待写 DATA 的 `len(payload)`，按序号去重。历史中的已确认消息仍计入统计。被历史覆盖、仍在当前链路排队的条目计到实际开始写出或解绑。仅由候选握手或在途写调用持有的载荷、临时帧体和密文不计入。会话关闭时归零。

### 6.2 接收与过载

取得队列所有权及推进 `rx` 是同一个提交点，应用按 FIFO 消费。确认队列入队，不要求游戏已处理该消息。

| 收到 DATA | 动作 |
| --- | --- |
| `seq == rx+1` 且有可用槽位 | 入队并推进 `rx`，下一帧出站时捎带新的接收进度。 |
| `seq == rx+1` 且队列已满 | 拒收该条，不推进 `rx`，记录一次告警，以 `ReceiveQueueFull` 终止会话并尽力发送 CLOSE。 |
| `seq ≤ rx` | 丢弃重复载荷，累计重复计数，保持 `rx` 不变。 |
| `seq > rx+1` | 立即隔离并关闭物理链路，保持双向水位和此前的接收队列，客户端自动重拨。 |

刚好填满队列时继续读取。控制帧和重复 DATA 仍可处理，跳号 DATA 连同捎带的 ACK 一并丢弃并断链。只有下一条按序新 DATA 无法入队才判定过载。在线和补发期间使用相同规则。告警包含会话 ID、代次、状态、占用与容量、已接收和被拒序号，排除密钥、令牌和消息内容。

首次连接和重连时，双方在握手中用 READY 和 READY_OK 交换接收进度，提交绑定时采纳对端的游标。运行中 DATA、PING、PONG、RESUME_DONE、CLOSE 和 CLOSE_OK 都捎带当前 `rx`。收到 PING 时只回复一个同编号的 PONG。确认序号回退时忽略该确认。独立确认帧类型 `0x11` 已移除，收到时按非法帧处理。

### 6.3 补发与探测

会话只在成功的 RESUME 后补发。网络层由 TCP、WS 或 KCP 按各自的机制恢复底层丢失。

双方每 5 s 安排一次 PING，收到后回复同编号的 PONG。双向传输时，反向 DATA 可以更早确认。收发 DATA、ACK 进度和 RTT 都不改变心跳周期。匹配的 PONG 用于统计 RTT。

纯单向传输时，累计确认可能要等接近 5 s，再加上网络和调度耗时。期间 `Acked` 可能暂时不变，`Inflight` 继续增长。发送可正常进行，重放历史仍按容量滚动。重连能否补齐取决于对端实际缺少的消息是否还在历史中。

连续 30 s 没有有效入站帧时解绑。只要仍有有效帧到达，ACK 长时间不前进也不会触发断链或补发。恢复阶段仍有独立的 10 s 完成期限。

监控方可定期读取 `session.Diagnostics` 的 `Stats().Acked` 观察累计确认进度。读取快照不会触发发送。`Close` 与 `Shutdown` 直接使用[关闭握手](handshake-v9.md#关闭握手)，无需等待心跳。

### 6.4 队列容量与恢复配置

| 参数 | 默认值与约束 |
| --- | --- |
| `SendMessages` | 最多 64 条等待首次写出的消息，也限制单批条数 |
| `ReceiveMessages` | 64 个接收槽位，每条消息占一槽，包括空消息 |
| `ReplayMessages` | 保留最近入队的 H 条 DATA。零值沿用本端 `SendMessages`，正值可独立设置 |
| `MaxPlain` | 服务端默认 8 KiB，双向共用 |
| `GracePeriod` | 服务端默认 120 秒，0 关闭恢复，正值向上取整到毫秒 |

用 `client.WithLimits` 和 `server.WithLimits` 设置各自的队列和历史上限。这三项不参与握手。所有字段拒绝负值，收发槽位、连接数、握手数和握手超时要求正值。`Inflight = txTried − txAck` 仅用于观测，可以大于历史容量。`ReplayMessages` 的选择应同时考虑可能需要补发的消息数和离线、握手期间预计追加的消息数。

`ReceiveMessages` 应能容纳业务短暂停顿期间的突发流量，包括补发消息。待发空间不足时，`TrySend` 立即返回 `ErrWouldBlock`，`Send` 和 `SendBatch` 只在 `Active` 状态下等待可用槽位。断线和恢复时的行为见第 8 节。

离线时，每端每个会话的历史和接收队列最多保留 `(H + ReceiveMessages) × MaxPlain` 字节原始载荷，默认 1 MiB。握手保留的补发引用或当前链路的写队列还可能持有被覆盖的消息。算上这部分，收发缓冲合计上限为 `(SendMessages + H + ReceiveMessages) × MaxPlain`，默认 1.5 MiB。槽位、写者尚未释放的载荷、回调中的消息、编解码工作区和传输缓冲另计。服务端不再按字节或离线数量淘汰会话。应用管理玩家数量和离线保留策略。首次握手在服务端提交前中断或超时，服务端立即释放会话和令牌，不计入离线会话。

## 7. 会话生命周期与恢复

### 7.1 状态

服务端用随机 128 位 `SessionID` 索引内存会话。首次 OPEN 时服务端用 `crypto/rand` 生成 256 位恢复令牌，只保存摘要并恒时比较。

| 状态 | 进入条件与对外行为 |
| --- | --- |
| `Opening` | 客户端从 SERVER_HELLO 读取通信参数。OPEN_OK 返回代次、ID 和令牌，客户端保存后发 READY。 |
| `Active` | 首次绑定提交或双向补发处理完成后，按序发送链路写队列中的 DATA。每个 SessionID 只启动一次业务处理函数。 |
| `Detached` | 断链后保留会话水位、滚动历史和接收队列，默认宽限期 120 s。恢复握手期间仍处于此状态，业务可在队列容量内 `Send`，`OnMessage` 继续交付已入队消息。 |
| `Recovering` | 恢复链路已提交。写者只发控制帧和预留区间的 DATA。新的业务消息可在容量内入队，等双方处理完补发消息再发送。 |
| `Closed` | 业务关闭、停服、到期或状态不可恢复。唤醒阻塞调用，撤销令牌并回收缓冲。新会话取得新 SessionID。 |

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
    C->>C: 核对原会话的保护方式和参数
    C->>S: RESUME(sid, token, C.rx, C.txAck, C.txTried)
    S->>S: 校验令牌与双向水位，预留新 epoch，隔离旧链路
    S->>C: RESUME_OK(epoch, S.rx, S.txAck, S.txTried)
    C->>C: 校验双向水位和历史，保留上行补发引用
    C->>S: READY(epoch, C.rx, C.replayEnd)
    S->>S: 校验 READY，复核宽限期和历史，保留下行补发引用
    S->>C: READY_OK(epoch, S.rx, S.replayEnd)
    S->>S: 写成功后提交绑定
    C->>C: 收到并校验通过后提交绑定
    Note over C,S: 各自进入 Recovering，通知 OnReconnect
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

`epoch` 是本次候选绑定的编号：服务端分配并放入 RESUME_OK，客户端在 READY 中原样带回，服务端在 READY_OK 中确认。它同时是本地围栏 token：旧链路的读循环、写完成和定时器都带着旧 epoch，提交后其状态更新自然失效。epoch 只在上述控制帧体中出现。

1. 客户端发送 RESUME，头部 `ack = C.rx` 表示最后连续接收的下行序号。服务端验证令牌、保护方式、固定参数和水位。服务端检查自己的历史覆盖完整下行区间 `(C.rx, S.txLast]`。通过后隔离旧链路、固定补发截止序号，响应 RESUME_OK。响应头部的 `ack = S.rx` 表示最后连续接收的上行序号。两端仍核对 `本地.txAck ≤ 对端.rx ≤ 本地.txTried` 及 `对端.txAck ≤ 本地.rx ≤ 对端.txTried`，防止确认回退或超前。
2. 客户端在发 READY 前、服务端在收到匹配的 READY 后调用 `Prepare`。两端各自检查 `max(txAck, floor) ≤ 对端.rx ≤ txTried`，确保历史完整覆盖 `(对端.rx, txLast]`。游标回退、超前或历史不足时发 `REJECT(CursorMismatch)`。检查通过后，握手保留 `(对端.rx, txTried]` 的只读引用。此后新入队的 DATA 仍可覆盖滚动历史，本轮补发不受影响。
3. READY 和 READY_OK 携带的 `epoch`、`rx` 和 `replayEnd` 须与本轮协商的代次、发送方在 RESUME 或 RESUME_OK 中报告的 `rx` 和 `txTried` 一致。服务端在锁外成功写出 READY_OK 后调用 `Commit`，客户端收到并校验 READY_OK 后调用 `Commit`。各自提交时才按对端的 `rx` 更新 `txAck`，进入 `Recovering`，向已发布的会话报告 `OnReconnect`，开始补发。`Retransmits` 只统计成功补发的 DATA。
4. 业务协程按序记录 `OnMessage` 成功返回的最后序号 `handled`。它跨链路保留，可能落后于已经确认入队的 `rx`。`handled == 对端.replayEnd` 时，`timerLoop` 在本端补发 DATA 之后排入一次 RESUME_DONE。即使双方补发区间均为空，也要等待此前已入队的回调处理完并交换确认。补发期间 PING、PONG 和关闭握手仍可捎带累计确认。
5. 每端等自己的 RESUME_DONE 写成功，并收到对端同一代次的 RESUME_DONE 后，按第 6.1 节检查待首发区间。只有区间完整才进入 `Active`，通知 `OnResumeComplete`，按序发送新消息。确认须覆盖本端截止序号，且对端的补发 DATA 已收齐。错误代次、重复确认、提前确认或提前发送新 DATA 都会导致 `ProtocolError`。校验失败的帧不推进 ACK。
6. 同一时刻只允许一个候选绑定，其他尝试返回 `Busy`。每次预留的 `epoch` 单调递增。旧链路的迟到帧、写完成和定时器事件不能修改新绑定。若补发途中再次断线，本端放弃未完成的确认，保留原补发截止序号。下次按最新 `rx` 和现存缓存重新校验，已入队的消息无需重复投递。上轮等待发送的新消息仍在原截止序号之后。
7. 首次 OPEN 在服务端提交前失败时，服务端撤销临时 SID 和令牌，释放队列，不触发业务回调。客户端未收到 OPEN_OK 时直接重试 OPEN。已尝试写出 READY 后断链，服务端可能已经提交。启用恢复时，客户端优先 RESUME，成功后仍只触发一次 `OnOpen`，同样执行双向确认。若服务端明确拒绝本次恢复并返回 `SessionGone`，尚未交付会话的客户端在原 `Connect` 内重新 OPEN。
8. 服务端在写 READY_OK 前复核候选归属和原离线截止时间。写入期间若宽限期届满，等此次写入返回，最长等到握手超时。写成功仍可提交。写失败则释放候选，原宽限期已过时立即回收会话，否则保留原截止时间供重试。恢复提交后再次断线才开启新宽限期。

**恢复示例**　客户端已尝试写到 45，服务端已尝试写到 105。客户端上报 `C.rx=104`，服务端上报 `S.rx=42`。双方均可覆盖时，客户端补 43、44、45，服务端补 105。若客户端只剩 44、45，即使服务端还保留 105，两端也都发送零条恢复 DATA。[实测序号与验收命令](bidirectional-resume.md)

### 7.3 拒绝、关闭与客户端动作

`REJECT` 作用于候选链路，拒绝后服务端按原宽限期保留挂起会话。若服务端尚未接受候选，原有活动绑定可继续运行。已绑定链路上的 `CLOSE` 终止逻辑会话。客户端按原因决定下一步。

| reason | 使用场景 | 客户端动作 |
| --- | --- | --- |
| `1 AuthDenied` | 恢复令牌与会话不匹配。 | 停止恢复。应用可建立新会话，重新登录并同步状态。 |
| `2 SessionGone` | 原进程找不到可恢复的 ID，包括首次握手未提交、到期、应用主动关闭或进程重启。 | 首次 `Connect` 中的 RESUME 收到该拒绝时自动重新 OPEN。已交付会话结束后，由业务决定何时重新登录并同步状态。 |
| `3 CursorMismatch` | 双向水位或缓冲连续性检查失败。 | 结束旧 Session，新 OPEN 后全量同步。 |
| `4 Incompatible` | 链路握手成功后，端点不能满足合法的压缩或容量参数，例如监听器已禁用原会话选定的 LZ4。 | 保留已有会话，按第 9 节的退避策略在原端点重试 OPEN 或 RESUME。 |
| `5 Busy` | 已有候选链路占用该会话。 | 在 `Connect` 的 ctx 或恢复宽限期内退避重试。临时 I/O 错误同样处理。 |
| `6 Shutdown` | 停服端点可回 `REJECT(Shutdown)`，活动会话收到 `CLOSE(Shutdown)`。所有者撤销旧 ID 的恢复资格。 | 停止重试。尚未交付会话时 `Connect` 返回 `session.Shutdown`，已交付时由 `OnClose` 报告。业务决定何时重新登录并同步状态。 |
| `7 Normal` | 业务正常关闭，发送 `CLOSE(Normal)`。 | 结束当前 Session 和自动重拨，向等待者报告正常关闭。 |
| `8 ProtocolError` | 帧含非法类型、标志、长度、状态或未来 ACK。 | 候选上结束本次握手并报告协议错误。活动绑定检测到违规时尽力发 `CLOSE(ProtocolError)`。发送或收到此 CLOSE 都终止会话并上报。 |
| `9 EncryptionMismatch` | 模式不被允许、网关身份公钥不匹配、签名或换钥确认校验失败，或恢复时加密方式或外层 TLS 发生变化。 | 立即停止重试。首次连接通过 `Connect` 返回错误，已交付的会话通过 `OnClose` 报告原因。 |
| `10 ReceiveQueueFull` | 接收队列已满，下一条按序新消息无法入队。仅用于已绑定链路上的 `CLOSE`。 | 本地过载或收到该关闭原因后停止自动恢复。若关闭帧丢失，服务端拒绝恢复已终止的会话并返回 `SessionGone`。游戏重新登录并同步状态。 |

### 7.4 恢复边界

恢复部署单位是**单个服务进程**。重拨同一地址也可能被路由到不同进程。要恢复原会话，请确保重拨能到达持有该会话的进程及其 `registry`。启用 AES-GCM 时，SessionID 和令牌位于密文中，普通负载均衡器无法据此把重拨分配给原实例。进程退出后，在其他实例上发起新 OPEN 并同步游戏状态。将来的跨节点迁移还需一致地移交双向水位、未确认载荷、已确认未消费的队列、身份和所有者租约。

## 8. 公共 API

### 8.1 session

```go
package session

type ID [16]byte

type EventHandler interface {
    OnOpen(ctx context.Context, s Session)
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
| `Send` / `TrySend` | 成功时本地已复制载荷，调用方可复用切片。`nil` 和零长度切片都发送一条空 DATA。单条载荷超过 `MaxPlain` 返回 `ErrTooLarge`。空间不足时 `TrySend` 立即返回 `session.ErrWouldBlock`。`Send` 和 `SendBatch` 在 `Active` 下等待空间、ctx 结束、断线或会话关闭。等待期间断线，或在 `Detached`、`Recovering` 下空间不足，均返回 `session.ErrWouldBlock`。 |
| `session.BatchSender` | 通过类型断言取得 `SendBatch`，一次按顺序提交整批。空批返回 `nil`，单条超长或整批超过固定容量返回 `ErrTooLarge`。其余失败也不会部分入队。 |
| `session.Diagnostics` | `Stats()` 提供当前状态、累计入队和确认数、收发缓冲占用、重发次数及 RTT。 |
| `Context` / `SetContext` | 读写该逻辑会话在本端关联的业务值。初值为 `nil`，断线恢复时保留。方法可并发调用，业务负责同步对值内容的并发修改。 |
| `OnOpen` | 每个成功建立的逻辑会话调用一次，可在回调中直接发送。回调的 ctx 在逻辑会话终止时取消。 |
| `OnMessage` | 每次交付一条完整的业务载荷。wire 已验证并按需解压，应用可修改或长期持有字节切片。返回错误会结束当前会话，并将这个错误交给本端 `OnClose`。 |
| `OnDisconnect` | 本端检测到已建立的链路中断时调用，`cause` 给出掉线原因。每段离线期只通知一次，整个重试期间保留逻辑会话。 |
| `OnReconnect` | 原会话绑定新链路，开始补发。继续使用原来的 `Session`、业务值和 ctx。 |
| `OnResumeComplete` | 同一轮 `OnReconnect` 后双方都处理完补发消息时调用一次。中断或失败的恢复在本端没有完成通知。首次绑定不触发。 |
| `OnClose` | 逻辑会话结束时调用一次。正常关闭的 cause 为 `nil`，协议终止时为对应的 `session.Reason`。应用错误保留在产生错误的一端，对端收到 `CLOSE(Normal)` 时按正常关闭处理。 |
| `Close` | 停止接受新发送，写完排队的 DATA 后发 `CLOSE(Normal)`，等待 `CLOSE_OK` 确认对端已入队。断线期间允许恢复并继续排空。同步等待期间 ctx 取消或到期会结束本地会话并返回 `ctx.Err()`，恢复失败则返回会话原因。补发时可能依赖回调返回的关闭按下文异步处理。 |

从预留到双向确认完成，若仍有尚未尝试写出的消息，且对端的补发截止序号尚未确定或本端尚未处理到该序号，`Close` 需要防止等待回调自身返回。使用回调 ctx、其子上下文或任何无截止时间的上下文关闭时，`Close` 会返回 `session.ErrWouldBlock`。此时已经停止接收新发送，后台继续使用原 ctx 排空并完成关闭握手。回调应处理这个错误并返回 `nil`，让补发继续。ctx 取消或到期会中止排空。`Client.Close` 同样立即返回该错误，避免等待自身参与的恢复流程。

两端都在每个逻辑会话独立的 goroutine 中依次调用 `OnOpen`、各次 `OnMessage`、`OnClose`。`OnOpen` 返回后，`OnDisconnect`、`OnReconnect`、`OnResumeComplete` 在独立的 goroutine 中按序交付，可以与 `OnMessage` 并发执行。写者无需等待完成通知回调返回。`OnMessage` 内可以为补发消息生成回复，但不能同步等待这些回复的确认或 `OnResumeComplete`。需要排空回复时请在 `OnResumeComplete` 或独立协程中用有期限的 ctx 调用 `Close`。网络库以 `OnMessage` 成功返回为处理完成，业务自行启动的异步工作需要自行同步。

`OnClose` 在这些通知结束后调用。不同会话可以并发调用同一个 handler。过载关闭时停止交付剩余积压，取消回调 ctx。收到 `CLOSE(Normal)` 时，会话取消业务 ctx。接收端仍按序将已入队的载荷交给 `OnMessage`，直到队列耗尽或方法返回错误，然后调用 `OnClose`。因此最后几次 `OnMessage` 可能收到已取消的 ctx。

#### 线协议版本

当前只支持 `we-net/9`。客户端和服务端须配套升级，旧令牌不能跨版本恢复。自研客户端可使用[握手与记录测试向量](../internal/protocol/secure/testdata/handshake-v9.json)和第 5.1 节的 [DATA 样例](#51-帧格式)核对实现。

### 8.2 server

```go
package server

type EventHandler interface {
    session.EventHandler
    OnBoot(s *Server)
    OnShutdown(s *Server)
}

type BuiltinHandler struct{ session.BuiltinHandler }
type Option func(*Server) error

type Stats struct {
    ActiveSessions     uint64 `json:"active_sessions"`
    DetachedSessions   uint64 `json:"detached_sessions"`
    HandshakesInFlight uint64 `json:"handshakes_in_flight"`
    SendBufBytes       uint64 `json:"send_buf_bytes"`
    RecvBufBytes       uint64 `json:"recv_buf_bytes"`
    ResumeAttempts     uint64 `json:"resume_attempts"`
    ResumeSuccesses    uint64 `json:"resume_successes"`
    ResumeFailures     uint64 `json:"resume_failures"`
    Retransmits        uint64 `json:"retransmits"`
    Duplicates         uint64 `json:"duplicates"`
}

func New(listen []string, handler EventHandler, opts ...Option) (*Server, error)
func WithEncryption(enabled bool) Option
func WithServerKey(key ed25519.PrivateKey) Option
func WithRSAKeyPoolSize(n int) Option
func (s *Server) RotateRSAKeys() error
func WithCompression(enabled bool) Option
func (s *Server) Serve(ctx context.Context) error
func (s *Server) Shutdown(ctx context.Context) error
func (s *Server) Stats() Stats
```

`New` 要求至少一个监听端点和一个 `EventHandler`。使用 `BuiltinHandler{}` 可接受默认的空实现。压缩和协议加密默认关闭。`WithCompression(true)` 指定双向使用 LZ4。

| 服务端加密选项 | `New` 的行为 |
| --- | --- |
| 省略加密选项或仅传 `WithEncryption(false)` | 关闭协议加密，跳过密钥生成。 |
| `WithEncryption(true)` | 开启 RSA 换钥和 AES-GCM，为本实例生成一对仅存于内存的 Ed25519 身份密钥。 |
| `WithServerKey(key)`，可同时传 `WithEncryption(true)` | 开启加密，使用传入的 Ed25519 身份私钥，选项顺序不限。 |
| `WithEncryption(false)` 与 `WithServerKey(key)` | 两项冲突，返回错误，选项顺序不限。 |

同一实例的所有监听地址、首次连接和重连共用一个身份。自动生成的身份随实例重建而改变。需要固定身份时，由应用保存私钥并在重启时再次传入。会话仍保存在进程内，重启后玩家需要重新登录。

`WithRSAKeyPoolSize(n)` 只在加密模式下有效，要求正整数。`RotateRSAKeys()` 生成新的完整密钥池后一次切换，进行中的握手保留原先选中的密钥，Ed25519 身份保持不变。其他配置包括 `WithDriver(...)`、`WithLimits(limits)`、`WithLogger(l)`。`WithLimits` 配置收发槽位、历史深度、单条消息上限、恢复宽限期、每 IP 连接数、并发握手数和握手超时。

`Serve` 打开所有监听器后调用一次 `OnBoot`，随后开始接入。部分监听失败则回收已打开的监听器并返回错误。服务端首次写出 READY_OK 并提交绑定后，调用 `OnOpen(ctx, s)`。业务在这里用 `s.SetContext` 初始化登录状态并设置登录期限。首条 DATA 可以提前在队列容量内入队。在 `OnMessage` 校验登录请求后再允许业务收发，用 `s.Context()` 读取玩家数据。恢复绑定提交后，服务端调用 `OnReconnect(s)`，完成双向补发处理后调用 `OnResumeComplete(s)`，沿用原会话和应用上下文。

`Shutdown(ctx)` 停止监听、候选绑定和新的发送入队，撤销恢复资格并回收挂起会话。活动绑定写完已入队消息后发送 `CLOSE(Shutdown)`，等待 `CLOSE_OK`。链路中断时直接结束会话。ctx 到期时，未发送 CLOSE 的绑定仍尽力发一次停服通知。停服完成仅表示本端已清理，不能据此推断所有消息都已获确认。完成回收并等待业务回调结束后，同一次成功启动的服务调用一次 `OnShutdown`，并发停服共用此次关闭。客户端动作见第 7.3 节。

`Stats()` 在查询时汇总注册表内各引擎的快照。活动数包含 `Active` 和 `Recovering`，挂起数包含尚未提交的恢复候选。收发缓冲字节包含离线会话，已移出注册表的会话即使仍有写者也不计入。活动数、挂起数、在握手数和收发缓冲字节为当前值，其余字段为累计值。接到 RESUME 计尝试，写出 READY_OK 并提交恢复绑定计成功，失败或超时计失败。

### 8.3 server 内部流程

- 每个监听端点一个 accept 循环。按远端 IP 限制同时打开的连接（默认 128）和未完成的握手（默认 8），每个 Server 默认最多 256 个并发握手。开始高成本操作前取得额度，超限立即关闭。失败、超时和正常退出均归还对应额度。
- 自接入起，链路握手、OPEN/RESUME 到写完 READY_OK 的候选握手共享 5 s 截止时间。OPEN 注册新会话，RESUME 校验原会话的令牌、保护方式与进度。应用登录发生在释放握手名额之后，期限与并发限制由应用管理。
- 握手和活动会话直接通过 `protocol.Binding` 读取并校验帧。提交后每条链路通过独立的 `writeCh` 串行写出控制帧和 DATA，出站帧捎带累计 ACK。日志、错误和跟踪不得记录恢复令牌、原始握手帧或应用登录载荷。
- `registry` 以 `SessionID` 分片索引 `*entry`（所有者、状态、最后活跃、宽限定时器、协议引擎）。路由到同一进程的多个监听器共享该索引。
- 协议引擎负责水位、缓冲和链路代次。每个会话的业务回调在独立 goroutine 中消费接收队列，通过 `Session` 发送。
- 宽限期由共享时间轮管理；过期条目在注册表锁内摘除，再由引擎执行最终关闭和令牌撤销。

### 8.4 client

```go
package client

type EventHandler = session.EventHandler
type BuiltinHandler = session.BuiltinHandler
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
func (c *Client) Connect(ctx context.Context) (session.Session, error)
func (c *Client) Close(ctx context.Context) error
func (c *Client) Stats() Stats
```

`New` 要求一个 `scheme://host:port[/path]` 地址和一个 `EventHandler`。默认使用[自动模式](#52-链路握手)，按服务端配置使用加密、压缩和消息上限。使用 `WithServerPublicKey(key)` 启用严格模式。可选的 `WithTrustedWSS()` 仅约束传输层，要求内置 WSS 驱动启用证书验证，不影响严格模式。其他配置包括 `WithDriver(...)`、`WithReconnect(policy)`、`WithLimits(limits)`、`WithTLSConfig(cfg)`、`WithLogger(l)`。

`Connect(ctx)` 等待首次握手完成。应用登录结果通过 DATA 交付。并发调用共享一次建连，发起者的 ctx 限制整个建连过程，其他调用方可独立取消等待。从 HELLO 读取宽限期，收到 OPEN_OK 后保存会话 ID、令牌和代次。首次恢复收到 `REJECT(SessionGone)` 后重新 OPEN 时，清除旧会话的 ID、令牌、代次和宽限期，沿用原 ctx、网关公钥和退避进度。首次建连超时或取消时返回 `ctx.Err()`，释放未交付的会话，不调用业务回调。

首次交付会话时调用一次 `OnOpen`。客户端可在其中发送登录请求，随后返回并由 `OnMessage` 处理结果。会话存续期间，`Connect` 返回同一对象。断线后由后台恢复。重新绑定时调用 `OnReconnect`，双向补发处理完成时调用 `OnResumeComplete`，最终失败时由 `OnClose` 报告原因。会话结束后可再次 `Connect` 发起新的 OPEN。切换地址或协议时，业务用新地址创建另一个 `Client`，重新登录并同步游戏状态。

`Client.Close(ctx)` 永久关闭客户端。若仍在首次建连，取消建连并等待清理。若已交付会话，先用 `Session.Close(ctx)` 排空，再等待恢复循环退出。客户端 `Stats` 中的缓冲字节数和 RTT 为瞬时值，其余为 Client 生命周期累计值。发起 RESUME 计尝试，收到有效 READY_OK 并激活绑定后计成功。

## 9. 重连与退避

`Client` 保存固定的地址、驱动和配置，以及当前 `logicalSession` 和累计统计。每个 `logicalSession` 持有会话引擎、网关身份公钥、恢复令牌和退避进度。`ready` 通知等待者首次建连的结果，`done` 表示该次建连和后续恢复已结束。一次只有一个拨号循环。

1. 首次 `Connect` 立即拨号。临时 I/O 错误、`Busy` 和 `Incompatible` 在原地址退避重试。收到 `Shutdown`、`EncryptionMismatch` 等终止原因时按第 7.3 节处理。
2. 默认初始 `n=0`，令 `base = min(5 s, 100 ms × 2ⁿ)`。每次可重试的失败后在 `[base/2, base]` 中均匀取等待时长，再递增 `n`（达到上限后保持）。正常初始等待为 50～100 ms。每次断线后首次恢复如需等待，先将本次 `base` 限制在剩余时间的一半以内。后续尝试仍使用原退避序列。连续 Active 不足 30 s 又断线时先退避再重拨。连续 Active 满 30 s 后断线则将 `n` 清零，并立即尝试恢复。
3. 每次拨号和候选握手分别最多 5 s。交付会话前受 `Connect(ctx)` 约束，交付后由会话生命周期控制。已有会话 ID 时，同一次掉线期间的所有退避、重拨和恢复握手共用首次离线时间加宽限期这一截止时间。到期后以 `SessionGone` 结束会话。
4. 活动链路每 5 s 安排一次 PING，连续 30 s 无有效入站帧则解绑。两端使用各自的单调时钟，服务端独立执行到期回收。

协议引擎跟踪 `Opening → Active → Detached → Recovering → Active` 及最终的 `Closed` 状态。恢复握手期间引擎保持 `Detached`。应用可从 `session.Diagnostics` 读取当前状态。事件方法在协议锁外执行，宽限期由服务端共享定时器管理。

## 10. 并发模型与关闭

- 每条活动链路各有一个读循环、写循环和定时循环。`timerLoop` 负责绑定状态迁移和控制帧调度，`writeLoop` 独占链路写入。会话水位、缓冲和绑定由 `Engine.mu` 保护。
- 网络 I/O、压缩、解密和业务代码都在锁外运行。
- 读协程解压后、写协程编码后，都在提交进度前核对链路归属。旧链路迟到的写入结果不会更新当前会话的统计。
- 载荷入队后只读。旧链路和新链路的写协程可以同时读取同一份原文。新消息覆盖历史条目时，正在进行的写入仍持有原文。
- 解绑时隔离旧代次、记录离线起点，随后取消 I/O 并回收旧循环。宽限期结束时关闭会话并撤销令牌。
- 应用调用 `Close(ctx)` 后，写者按序发送剩余 DATA 和 `CLOSE(Normal)`，由 `CLOSE_OK` 确认最终接收进度。`Shutdown` 按第 8.2 节保留活动写者直到排空或到期。会话终止会取消业务 ctx、唤醒等待者并释放发送历史。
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
| `-compression` / `-max-plain` | 在 `serve` 设置双向压缩算法（`none` 或 `lz4`）及单条消息上限。`run` 跟随服务端，报告的 `config.compression` 来自服务端快照。 |
| `-endpoint` | `run` 使用的单个地址。`serve` 可多次指定 `-listen`。 |
| `-rate` | 每个活跃玩家每秒计划发送的消息数。 |
| `-duration` | 爬坡后的稳态时长。 |
| `-scenario` | `echo`、`push`、`resume`、`slow`、`compress`、`mixed`。 |
| `-disconnect-every` | 周期性主动断链，验证恢复。 |
| `-seed` | 固定负载与故障注入序列，保证可复现。 |

`wenetbench` v4 的首条 DATA 标明应用版本、运行编号与玩家编号，编号 0 用于监控。服务端检查工作负载与首条消息的编号是否一致。压测在受信任的网络运行。

`resume` 场景每次断线后重拨原地址，校验 SessionID 保持不变。不同传输协议可分别运行一次，报告中的 `config.endpoint` 记录本次选定的地址。虚拟玩家在载荷内放独立业务流水号；接收端按 `(runID, playerID, direction)` 计数，记录缺口、重复、乱序和内容校验失败。结束时停止生成新消息，限时等待双方排空，再核对所有成功 `Send` 的流水号；任一缺失、重复、乱序、内容不符或排空超时都返回非零退出码，并在 JSON 中保留首个出错方向和序号。

| 场景 | 回答的问题 |
| --- | --- |
| 空载长连、匀速小包、固定速率突发 | 每连接内存、心跳开销、排队延迟、每秒消息数与有效载荷字节数。 |
| 双向推送、慢消费者 | 正常积压能否按序排空，接收过载能否明确关闭并停止自动恢复。 |
| 断线风暴、原端点恢复 | 首次失联→READY_OK、→积压排空的耗时；宽限期内恢复成功率；旧连接迟到是否影响新会话。 |
| 压缩对照、不同消息大小 | `none`/`lz4` 对可压缩与随机数据的链路字节、CPU、分配量、p99 延迟。 |
| 弱网与丢 ACK | `tc netem` 作用于真实传输。会话层故障注入在认证解密后、状态机提交前修改 DATA 序号或捎带的确认，在指定序号上截断、跳号或阻塞。 |
| 小包与挂起容量 | 比较单条与批量 16 条的分配数、系统调用/消息、p99 延迟。记录断线风暴下的离线数量、收发缓冲占用与堆峰值。 |

报告输出计划发送、成功入缓冲、累计确认、业务实收和排空超时。延迟直方图统计计划发出至回显到达、入缓冲至压测工具观察到确认、恢复耗时的 p50/p95/p99。JSON 记录 Git 提交、Go 版本、硬件、OS、拓扑、协议、随机种子、压缩参数及实际接入限额。服务端从 `Stats()` 读取活动/挂起会话、收发缓冲字节、重发数、重复接收数和恢复结果，从系统与 Go 运行时采集 CPU、堆和 goroutine 数。

## 12. 测试与验收

| 层级 | 内容 |
| --- | --- |
| wire | 固定向量覆盖第 5.1 节的 `hi` 和 512 个 `a`，以及空载荷、65,501 B 上限、LZ4 块截断与多余字节。用服务端指定的双向上限验证发送、接收和恢复后的边界。fuzz 覆盖非法标志、长度和解压超限。 |
| secure | 签名、RSA 换钥与 AES-GCM 向量、双端加解密、记录计数器、认证失败、令牌恒时比较。 |
| sendbuf/ack | 验证无 ACK 连续写出、滚动淘汰、双向 DATA 捎带确认、定时心跳和未来 ACK。区分 ACK 停滞和链路失联。跳号 DATA 的捎带 ACK 也被丢弃。写入阻塞时收到 ACK，历史和原始载荷字节数保持不变，会话关闭后字节数归零。 |
| recvbuf/过载 | 验证满队列时控制帧、重复 DATA 和跳号处理。按序新 DATA 无法入队时只告警并关闭一次。覆盖补发期间过载和 CLOSE 丢失。 |
| 缓冲与批量 API | 首发和换链补发均保留原文，按当次 ACK 重新组帧，启用加密时重新加密。取消和超容时批量提交不留半批或序号空洞。持有并修改已交付的 `OnMessage` 载荷，后续交付、池复用和关闭后互不影响。 |
| resume | 在 DATA 交付和确认、RESUME_OK、READY、READY_OK、RESUME_DONE 前后断线，验证参数沿用、补发截止序号、身份一致、并发接管和旧链路围栏。覆盖宽限期到期与 READY 竞争、服务重启。 |
| API 与生命周期 | 检查 OnBoot、OnOpen、OnMessage、OnDisconnect、OnReconnect、OnResumeComplete、OnClose 和 OnShutdown 的顺序及次数，覆盖补发中发送、满队列和回调关闭。假时钟覆盖 Connect 取消、同一端点退避重试、短时抖动与稳定后退避复位。验证 Shutdown 在会话交付前后的错误通知和业务重新登录。 |
| 接入限制 | 每 IP 连接/握手数与全局握手数分别封顶。检查 5 s 握手截止、应用登录超时、失败路径额度归还及敏感字段脱敏。连续收到大量 PONG 时仍可正常发送 DATA。 |
| 适配器 | TCP 拆包/粘包/短写、WS 分片/文本帧、KCP 底层丢包。三者均按写入顺序读出完整记录。截断后断链，密文记录故障由 secure 测试验证认证失败。 |
| 端到端 | TCP、WS、WSS、KCP 分别通过同一地址恢复的矩阵、`go test -race ./...`、goleak 和吞吐/分配基线。 |

验收门槛：

- 正常排空后，成功 `Send` 的业务流水号与对端实收逐条相等；乱序、重复、丢失均为零。
- 能补齐缺口时，双方按原顺序继续交付，旧链路迟到事件不改变新绑定。缺口超出任一方向的历史时，双方均不补发。
- 畸形帧、认证失败、长度越界、截断的 LZ4 块都不推进水位。
- 关闭后连接、定时器、队列引用和 goroutine 回到基线。

## 13. 实施顺序

| 阶段 | 产物 | 完成条件 |
| --- | --- | --- |
| M1 链路与帧 | 按第 8 节冻结公共 API，实现有序 `Link`、TCP/WS/KCP、帧编解码、AES-GCM 和压缩 | 记录前缀契约、双向 `maxPlain`、两种 DATA 格式、固定向量和非法输入验证通过。 |
| M2 有序会话 | 有界队列、累计 ACK、接收过载、超时、批量读写和载荷所有权 | 故障注入后按序收齐，覆盖跳号断链、过载关闭和槽位唤醒，记录小包和压缩分配基线。 |
| M3 两端与恢复 | 令牌校验与回调、重拨退避、两阶段绑定、到期回收、关闭和聚合统计 | 原端点恢复、候选断点、过期回收、停服及接入限流通过，记录挂起内存峰值。 |
| M4 压测与发布 | `wenetbench`、回显示例、指标、可复现基线 | `go test -race ./...`、fuzz、goleak 通过；固定机器跑 1,000 玩家 × 20 msg/s 与慢消费场景，指标写入发布说明。 |

## 14. 关键取舍

- **协议版本**。每条链路都使用 `we-net/9`，拒绝未知版本，不自动回退。
- **逐消息 LZ4** 允许独立重发。启用 AES-GCM 时，未压缩 DATA 固定开销为 34 B（18 B 公共头和 16 B 标签），压缩 DATA 为 36 B 加 LZ4 块长度，两者均另计适配器封装。
- **网关身份**。TCP、WS、KCP 和 WSS 共用同一个 Ed25519 验签公钥。WSS 可额外用 TLS 保护 HTTP 层。
- **内存恢复** 依赖原进程仍持有队列、身份和水位。宽限期到期或应用关闭结束这项保证。
- **单写者与批量 API** 保留每条消息独立的序号、ACK 提交点和压缩决策，`SendBatch` 一次提交多条业务载荷。
