# we-net 游戏网络库实现设计

面向游戏长连接的 Go 网络库。`transport` 在一条物理链路上按写入顺序交付完整记录。会话层负责消息确认、背压和跨链路续传。一个玩家会话可以先跑在 TCP 上，断线后用 WebSocket 或 KCP 恢复，游戏逻辑仍然拿着同一个 `session.Session` 顺序读消息。

参考实现位于 `~/code/server/test-demo/misc/net`。本文沿用它"适配器 + 事件回调 + `WithXxx` 选项"的组织方式和命名习惯，但把物理连接与逻辑会话拆开：参考实现里的 `transport.Session` 是物理连接，新库把它改名为 `transport.Link`，`Session` 这个名字留给跨链路存活的逻辑会话。

实现使用撰写时可用的最新稳定 Go 工具链，`go.mod` 固定版本，CI 与压测报告记录完整工具链版本。运行时第三方依赖限定为 `kcp-go/v5`、`gorilla/websocket`、`flynn/noise`，其余用标准库；不使用实验性特性，保证 linux/darwin/windows 可构建。

## 1. 目标与边界

### 1.1 目标

- 明确分层：`transport` → `session` 契约 → `internal/protocol` → `server` / `client`。
- TCP、WebSocket、KCP 共用有序可靠的 `Link` 契约。新增驱动应通过第 4.1 节的记录流契约测试。
- 每个方向独立序号，累计 ACK + 发送缓冲区，保证有序、去重、重传、背压。
- 断线自动重拨、指数退避、端点轮换，并用 `SessionID + token` 恢复原会话。
- 链路级加密（Noise）+ 可选逐消息压缩（DEFLATE），且与传输协议无关。
- 提供压测工具 `wenetbench`，覆盖吞吐、延迟、断线恢复、弱网和慢消费场景。
- 可观测：各层 `Stats`、会话状态回调、可接 pprof。

### 1.2 非目标

- 不做游戏业务 RPC、协议代码生成、房间/匹配等框架能力；这些可以像参考目录的 `mrpc`、`mnet` 一样建在本库之上。
- v1 支持单进程内恢复，同一进程的多个监听端点共享会话。进程重启后的登录和状态同步由业务负责。
- UDP 承载使用 KCP。原始数据报接入需要额外的可靠、有序交付机制，见第 4.3 节。
- 不内置 NAT 穿透、中继、网关集群。

每个会话的每个方向只有一条有序消息流。大消息或底层丢包重传会阻塞同方向后续消息（队头阻塞，HOL）。对延迟要求不同的聊天和位置同步可使用独立会话与链路。单条消息超过对端 `maxPlain` 时由业务分片和重组，默认上限为 60 KiB。

首版交付 Go 服务端和 Go 客户端。浏览器通过 WS/WSS 接入，需要单独实现 JS/WASM 端的 Noise NK、帧编解码和恢复状态机，并通过同一组互操作向量。

### 1.3 设计原则

1. 适配器识别记录边界。业务消息号、序号和 ACK 由会话引擎解析。
2. 序号水位、发送缓冲和接收队列属于逻辑会话，在宽限期和容量预算内跨链路保留。
3. 链路两端各使用一个读者和一个写者。共享状态串行提交，网络 I/O 与业务回调在锁外执行。
4. 生产链路在 transport 之上使用 Noise。WSS 可额外使用 TLS，协议状态机测试可在解密后注入帧。
5. **预算优先**：所有队列有上限，满了就背压，不允许无界增长。

## 2. 分层与目录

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
| `session` | 逻辑会话公共契约：`Session`、`ID`、`Message`、`Received`、`State`、错误 | 无 |
| `internal/protocol` | 两端共享的会话引擎：握手、帧、序号、ACK、缓冲、恢复 | `transport`、`session` |
| `internal/protocol/wire` | 帧编解码、压缩、长度校验 | `session` |
| `internal/protocol/secure` | Noise 握手、记录加解密、令牌校验 | `session` |
| `server` | 监听器、认证、会话索引、宽限期、容量与停服 | `session`、`internal/protocol`、`transport` |
| `client` | 拨号、重拨、端点选择、恢复驱动 | 同上 |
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
│   ├── session.go          # Session 接口
│   ├── message.go          # Message / Received / Codec
│   ├── state.go            # State / Reason
│   └── errors.go
├── server/
│   ├── server.go
│   ├── registry.go         # SessionID 索引
│   ├── auth.go
│   └── options.go
├── client/
│   ├── client.go
│   ├── dial.go
│   └── options.go
├── internal/
│   ├── protocol/
│   │   ├── engine.go       # 会话状态机与读写循环
│   │   ├── sendbuf.go
│   │   ├── recvbuf.go
│   │   ├── ack.go
│   │   ├── resume.go
│   │   ├── wire/
│   │   └── secure/
│   └── testutil/           # 内存链路、假时钟、故障注入
├── cmd/wenetbench/
└── docs/
```

依赖方向由 CI 检查：`transport` 不得 import `session`/`server`/`client`；`session` 不得 import 其他内部包；`internal/protocol` 不得 import 具体适配器。

## 3. 命名约定（对齐参考 net）

| 参考实现 | we-net 对应 | 说明 |
| --- | --- | --- |
| `transport.Session` / `netSession` | `transport.Link` | 一次物理连接。上层已有逻辑 `Session`，避免同名。 |
| `transport.EndPoint` | `transport.Driver` + `server.Server` / `client.Client` | 参考里 EndPoint 同时抽象服务端与客户端；新库按职责拆开。 |
| `EventHandler.OnBoot/OnShutdown` | `server.Handler.OnBoot/OnShutdown`（可选 `BuiltinHandler`） | 保留回调风格，空实现可匿名嵌入。 |
| `OnOpen/OnConnect/OnClose/OnError/OnMessage` | `OnSession` + `OnStateChange` + `Recv` | 消息不再从读循环回调业务，改为每会话一个业务循环阻塞 `Recv`，避免业务阻塞协议 I/O。 |
| `Packet` | `session.Message`（发）/ `session.Received`（收） | 线路层已有 `Frame`，业务层用 Message。 |
| `Codec` / `SimpleCodec` | `session.Codec`（可选适配器） | 协议不感知业务编码；需要时按 `msg.ID` 解 protobuf/JSON。 |
| `Action(ActNone/ActClose/ActShutdown)` | `error` + `context.Context` | Go 惯例：返回错误或取消 ctx，不复制三态枚举。 |
| `SessionStats` / `Server` 计数 | `transport.Stats`、`server.Stats`、`client.Stats` | 统一叫 `Stats()`，字段带 JSON tag。 |
| `WithLocalAddress` / `WithServerAddress` | `WithListen` / `WithEndpoints` | 保留 `WithXxx` 函数式选项。 |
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

`transport.Registry` 按 scheme 选择 `Driver`，默认注册上述四种。`server` 可同时监听多个端点。用于恢复同一会话的端点组须使用同一服务身份并指向同一个进程的会话索引（第 7.4 节）。

### 4.3 适配器

| 协议 | 一条记录如何映射 | 关键实现点 |
| --- | --- | --- |
| TCP | `uint16` 大端长度 + 记录体 | 先校验长度再 `io.ReadFull`，正确处理拆包、粘包、短写；`TCP_NODELAY`、keepalive 可配。 |
| WS | 一条二进制 WebSocket message | 接收端重组分片、拒绝文本帧；关闭 permessage-deflate（压缩由会话层统一做）；`SetReadLimit(65535)`。 |
| WSS | 同 WS，外层 TLS | TLS 可由 Go HTTP server 终止，也可由网关终止；客户端注入 `*tls.Config`/`*http.Client` 校验证书。 |
| KCP | 有序字节流 + 同样的 `uint16` 长度前缀 | 基于 `kcp-go/v5` 流模式；FEC、窗口、MTU 可配；KCP 的分片和丢包重传属于其原生行为，不与会话序号混淆。 |

WS 的 `Origin` 校验、路径和读超时由 `transport/ws` 配置。服务端关闭 `EnableCompression`，避免与业务压缩重复。v1 的 Noise `CipherState` 按记录使用隐式计数器。跳过一条密文会使下一条的计数器错位，重复和失序也会导致认证失败。未来在 UDP 上复用此模式，必须先实现丢失恢复、去重、重排和记录边界，或使用 QUIC 的可靠有序流。直接使用数据报需要另行设计安全与交付协议，例如 DTLS 配合可靠交付层。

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

安全握手完成后，每条记录解密为一帧。整数均为无符号大端，固定头 22 字节。协议版本不在每帧携带，而由 Noise prologue `we-net/1` 在握手阶段绑定；版本不匹配时握手直接失败，不会进入 OPEN。

| 偏移 | 字段 | 含义 |
| --- | --- | --- |
| 0 | `kind u8` | 帧类型。 |
| 1 | `flags u8` | 位 0 `Compressed` 仅用于 DATA。位 1 `Gap`、位 2 `Paused` 仅用于独立 ACK，两者互斥。其余位写 0，非法组合按 `ProtocolError` 处理。 |
| 2 | `seq u64` | 本方向 DATA 序号，从 1 开始；控制帧为 0。 |
| 10 | `ack u64` | 本端已连续接收入队的对向 DATA 序号，初始 0。 |
| 18 | `msgID u32` | 业务消息号，1～2³²−1；控制帧为 0。 |

| 类型 | 帧体（按线序） |
| --- | --- |
| `0x01 OPEN` | `compressionMask:u8, maxPlain:u32, credential:bytes16`。`maxPlain` 为客户端接收上限（S→C）。 |
| `0x02 OPEN_OK` | `epoch:u64, sid:16B, token:32B, compression:u8, maxPlain:u32, graceMs:u32`。`maxPlain` 为服务端接收上限（C→S）。 |
| `0x03 RESUME` | `sid:16B, token:32B, txAck:u64, txTried:u64, credential:bytes16`。头部 `ack` 为客户端快照的 `rx`。 |
| `0x04 RESUME_OK` | `epoch:u64, txAck:u64, txTried:u64`。头部 `ack` 为服务端快照的 `rx`。 |
| `0x05 READY` / `0x06 READY_OK` | `epoch:u64`，指向待激活的绑定。 |
| `0x07 REJECT` / `0x0F CLOSE` | `reason:u16`。REJECT 只关闭候选链路，CLOSE 结束逻辑会话。 |
| `0x10 DATA` | 无标志时直接携带一条原始载荷，长度可为 0。置 `Compressed` 时携带 `plainLen:u16` 和一个完整的原始 DEFLATE 流。 |
| `0x11 ACK` | 空帧体。`Gap` 请求从 `ack+1` 补发。`Paused` 要求对端暂停该方向的所有 DATA。 |
| `0x12 PING` / `0x13 PONG` | `id:u64`，PONG 原样回显，发送端用本地单调时钟算 RTT。 |

`bytes16` 是 `u16` 长度前缀加字节串，凭据上限 2 KiB，控制帧体上限 4 KiB。下文的 `recordLen` 包含 16 B 的 Noise 认证标签，不含适配器的长度前缀或 WebSocket 封装。未压缩载荷长度为 `recordLen - 22 - 16`。压缩时，流本身最多占 `65,535 - 22 - 2 - 16 = 65,495` B。

`maxPlain` 限制**一条 DATA 解压后的业务载荷字节数**，合法范围为 1～65,497 B（65,535 − 22 − 16），默认 60 KiB。两端各保存自己的接收上限和对端的接收上限。`Send` 按对端上限校验，读者按本端上限校验。例如 OPEN 报 60 KiB、OPEN_OK 报 8 KiB，服务端可下发 60 KiB 快照，客户端每条上行最多 8 KiB。

压缩编号为 `0=none, 1=deflate`，mask 第 n 位表示支持编号 n，双方必须支持 `none`。服务端从交集中选一个编号用于双向 DATA，客户端校验 OPEN_OK 的选择。该编号和两个方向的 `maxPlain` 仅在 OPEN/OPEN_OK 确定，双方按 SessionID 保存至关闭。RESUME 和 RESUME_OK 都沿用这三个值。候选端点无法履行原参数时返回 `REJECT(Incompatible)`。

`epoch` 是会话内的链路绑定代次，只出现在 OPEN_OK、RESUME_OK、READY、READY_OK 的帧体；DATA、ACK、PING、PONG 不携带。接收端按"帧来自哪条链路"的本地绑定判断代次，旧链路的迟到帧在提交前被丢弃。这样公共帧头不必为每次重连付 8 字节。

OPEN、OPEN_OK、REJECT 的头部 `ack` 为 0。READY 和 READY_OK 分别携带发送方冻结的 `rx`（首次 OPEN 时为 0），接收方核对与候选快照相等。恢复水位仅在第 7.2 节的提交点生效。活动帧（含 CLOSE）报告发送方当前 `rx`。

解密后校验类型与标志、绑定状态、字段和长度（含解压结果），再在当前代次提交。只有整帧合法且 `ack ≤ txTried` 才能提交活动 DATA 或处理捎带的确认。处理合法 CLOSE 时先并入累计确认，再终止等待者。

`seq=42, ack=18, msgID=7` 的未压缩 DATA 携带 `hi` 时，加密前共 24 B，加密后 `recordLen=40`。

```text
10 00 000000000000002a 0000000000000012 00000007 6869
```

同方向下一条 DATA 携带 512 个 ASCII `a` 时，以下是一种合法的压缩编码。`0200` 为大端原长，后面 8 B 是 DEFLATE 流，加密后 `recordLen=48`。

```text
10 01 000000000000002b 0000000000000012 00000007 0200 4b4c1c0523190000
```

### 5.2 安全握手

`internal/protocol/secure` 使用 `Noise_NK_25519_ChaChaPoly_SHA256`：

- 客户端通过发布配置内置服务端静态公钥（可轮换，端点组共用同一服务身份），先发握手记录。
- 双方每次链路使用新临时密钥，握手载荷为空，prologue 固定为 `we-net/1` 的 UTF-8 字节；协议版本由 prologue 绑定，帧头不再携带 version。
- 握手完成后才允许发送 OPEN/RESUME、凭据和业务帧。
- 每个方向独立使用 Noise `CipherState` 与记录计数器，AAD 为空。一旦加密消耗计数器，写者必须在该绑定完整写出这条密文。取消、写错或写入结果不明时关闭该链路。重发同一业务 `seq` 也产生新的密文记录。
- 重连重新握手并得到两把新方向密钥；业务序号与 ACK 全在密文内。
- 记录计数器接近库上限时主动换链重握手。认证失败丢弃整条记录并关闭该链路，水位停在上一次有效提交处。

Go 端使用 `github.com/flynn/noise`，并提供与 Web/非 Go 客户端共享的握手测试向量。WSS 的 HTTPS 只保护到网关；网关终止 TLS 后，游戏帧仍由端到端 Noise 保护。

威胁模型：服务端由静态公钥认证；客户端身份由加密通道内的业务凭据 + 恢复令牌确定；每链路前向保密；Noise nonce 防重放；令牌只存摘要、恒时比较。

### 5.3 压缩

- 只有协商 `deflate` 且允许压缩的 DATA 才尝试编码，默认阈值 512 B。仅当 `2 + 压缩流长度 < 原始长度` 且整条记录可写入时设置 `Compressed`，其余发送原始载荷。空载荷使用未压缩格式。
- 控制帧禁止压缩。含密钥、令牌或其他秘密的业务消息必须设 `NoCompress`。逐消息重置仍会暴露单条消息的压缩长度，业务应将秘密和不可信输入分开发送，避免进入同一压缩上下文。
- 收到压缩 DATA 时，先检查算法、两个长度字节和 `plainLen ≤ 本端 maxPlain`，再以 `plainLen + 1` 限制解压输出。要求流正常结束、输出恰为 `plainLen` 并耗尽该帧体。未压缩 DATA 直接检查推导出的长度。
- 发送缓冲入队时拥有原始载荷。首次发送完成编码时，用最终选定的帧体替换原条目，记录原长、`msgID` 与标志，并归还旧存储。未压缩时沿用原切片。每个序号长期只保留一份载荷。补发和恢复复用此帧体，写者重建带当前 `ack` 的帧头并重新加密。
- 使用 `sync.Pool` 复用 `flate.Writer` 和实现 `flate.Resetter` 的 reader。每条消息独占实例并 `Reset` 到新的输入或输出。写者 `Close` 完成该流，使用结束清除对载荷缓冲的引用。编解码工作区另计有界配额（第 6.4 节）。

## 6. 消息顺序、累计 ACK 与重传

每个会话有两条独立有序流：C→S 和 S→C。每端只维护本地水位：

| 状态 | 含义 |
| --- | --- |
| `txLast` | 已成功提交到发送缓冲的最大序号，包含断线期间排队的数据。 |
| `txTried` | 已交给当前或历史链路写者尝试发送的最大序号；首次交给写者前推进，部分写入后也保留。 |
| `txAck` | 对端已累计确认、本端已释放的最大序号。 |
| `rx` | 本端已连续接收入会话队列的最大序号。 |
| `rxHigh` | 当前绑定上见过的最大合法 DATA 序号，含因缺口或暂停而丢弃的帧。绑定提交时初始化为 `rx`，只保存序号。 |

不变式：`0 ≤ txAck ≤ txTried ≤ txLast`。发送缓冲完整持有 `(txAck, txLast]`。并发 `Send` 以成功提交到缓冲的顺序编号。

### 6.1 发送

1. 按对端 `maxPlain` 校验载荷，原子取得条数和字节额度、分配序号并提交会话拥有的不可变载荷。成功后调用方可改写原切片。
2. 一个写者按控制帧、补发、新数据的优先级取数。首次尝试前推进 `txTried`。一条 DATA 在在途窗口占一个槽，按原始载荷长度占字节额度，直至累计确认。
3. 当前绑定上通过校验的活动帧（含 DATA、ACK、PING、PONG）若 `txAck < ack ≤ txTried`，释放已确认前缀并唤醒等待者。等值水位仍可携带流控变化。小于 `txAck` 的水位及其流控位过期。`ack > txTried` 属于协议错误。
4. 写入 socket 成功只更新统计。部分写入终止链路，保留 `txTried` 供恢复时对账。

### 6.2 接收

业务通过 FIFO `Recv` 取消息。**接收队列取得所有权与推进 `rx` 是同一个 ACK 提交点。** 队列和消费者都跨链路存活。每条通过第 5.1 节校验的活动 DATA 先更新 `rxHigh = max(rxHigh, seq)`，再执行下表。

| 收到 DATA | 动作 |
| --- | --- |
| 本端接收已暂停 | 丢弃载荷，保持 `rx`，重报 `ACK(Paused, rx)`。 |
| `seq ≤ rx` | 丢弃重复载荷，重报当前水位和接收状态。 |
| `seq > rx+1` | 丢弃超前载荷，发 `ACK(Gap, rx)`。 |
| `seq == rx+1`，无法取得入队额度 | 丢弃该条，保持 `rx`，进入暂停并发 `ACK(Paused, rx)`。 |
| `seq == rx+1`，成功入队 | 推进 `rx`。触及暂停阈值立即报 `Paused`，否则只要 `rx < rxHigh` 就立即报 `Gap`。追平后恢复普通累计 ACK，可用反向流量捎带，最迟 20 ms 或累计 16 条确认。 |

例如 `rx=40` 时先见到 42、43，接收端只记 `rxHigh=43`。补入 41 后立即报 `ACK(Gap, 41)`，补入 42 后仍报 `ACK(Gap, 42)`，43 入队后报普通累计确认。待发 ACK 可以合并，写出时取最新 `rx` 和当前状态。

接收端按第 6.4 节的高低水位切换暂停状态。恢复接收时立即发独立 ACK，若 `rxHigh > rx` 则置 `Gap`，其余情况 flags 为 0。独立 ACK 无需应答。收到 PING 时回显 PONG，并单独发送当前接收状态的 ACK（优先 `Paused`，其次 `Gap`，其余为 0）。

每个方向的写者有三个流控状态。新绑定激活后双方主动发送自己的首个流控 ACK，服务端在 READY_OK 之后发送。三个状态均可发送控制帧。表中水位与处理本帧前的 `txAck` 比较。

| 事件 | 下一发送状态 | 写者的动作 |
| --- | --- | --- |
| 新绑定提交 | 等待通告 | 暂缓 DATA，等待对端独立 ACK。 |
| 当前绑定的独立 `ACK(Paused)`，`ack ≥ txAck` | 已暂停 | 停止新发及补发 DATA，保留在途条目。已交给链路的记录可能继续抵达。 |
| 当前绑定的独立 ACK 未置 `Paused`，`ack ≥ txAck`（含等值） | 可发送 | 置 `Gap` 时安排有序补发，flags 为 0 时继续已排定的工作。 |
| 合法 DATA、PING 或 PONG 携带 `ack` | 原状态 | 只处理累计水位。等待通告和已暂停时定期用 PING 探测。 |
| 旧绑定事件或回退的 `ack` | 原状态 | 忽略其水位和流控位。 |

### 6.3 重传

所有适配器共用一个会话计时器，只跟踪**最老的已尝试且未确认消息**：

- 初始 RTO 500 ms；采到心跳 RTT 后取 `clamp(2×SRTT + AckDelay, 200ms, 3s)`。
- 正常累计 ACK 推进窗口。收到 `ACK(Gap)` 时，写者将 `(ack, 当时的 txTried]` 加入补发范围，按序且优先于新 DATA 发送。重叠请求合并，同一轮内跳过已确认条目，等值 Gap 不重置进行中的补发游标。补发使用原条目的在途额度，窗口已满也可重发。
- 首次超时发 PING 请求水位和流控状态。再次超时且允许发送时补发最老一条。接收端通过 `rxHigh` 持续报告剩余缺口。每次补发重新加密。
- `txAck` 前进时重置超时计数。离线、无在途或发送暂停时停 DATA 重传表。暂停和等待首次流控通告期间，即使没有在途消息也继续心跳探测。
- 允许发送时，连续 3 次超时且无确认进展则解绑恢复。暂停期间对端仍回复心跳属于正常背压。链路失活按第 9 节判断。

### 6.4 流控与预算

| 预算 | 默认值 |
| --- | --- |
| 发送缓冲 | 512 条 / 1 MiB |
| 在途窗口 | 64 条 / 256 KiB |
| 接收队列 | 256 条 / 512 KiB |
| 服务端全局收发 | 各 256 MiB（可配） |
| 服务端 Detached 会话合计 | 64 MiB / 4,096 个，均可配 |
| 并发握手与编解码工作区 | 握手上限见第 8.3 节。工作区按进程限制并发数和保留字节。 |

接收队列配置为 `B` 字节、`N` 个槽，本端通告的接收上限为 `M`。要求 `B ≥ M`、`N ≥ 1`。正常接收时，剩余字节 `< M`、槽位耗尽或无法取得本次入队的全局额度，任一条件满足即发 `Paused`。暂停后须同时满足剩余字节 `≥ max(M, ceil(B/2))`、空槽 `≥ ceil(N/2)` 及全局接收额度可容纳 `M`，才恢复。消费出队和全局额度归还都会唤醒等待者复查。默认 60 KiB 上限、512 KiB 队列对应的字节阈值分别为 60 KiB 和 256 KiB。被拒收的 DATA 释放工作区、等待重传，无额外暂存槽。

发送缓冲、在途窗口及适用的全局发送限额须容纳对端 `maxPlain` 的单条载荷，接收队列及适用的全局接收限额须容纳本端 `maxPlain`。固定配置在 `New` 时校验，对端参数在 OPEN/OPEN_OK 时校验。`TrySend` 暂无额度时返回 `ErrWouldBlock`，`Send` 等待额度归还、会话终止或 ctx 取消。收发缓冲按实际持有的存储容量记账，编码替换的临时副本、解密/解压及池内闲置工作区另受有界预算约束。控制帧预留独立写额度。

Detached 会话的收发缓冲同时占用原有全局配额。另按会话合计收发存储、队列槽和会话条目开销，计入 `DetachedBytes`。首次解绑或挂起期间追加数据时，若字节或数量将超限，按首次 `detachedAt` 从旧到新淘汰，时间相同按 SessionID 排序。未提交的恢复候选继续计费并保留原排位。淘汰与 READY 提交串行裁决，淘汰执行最终关闭、撤销令牌并唤醒等待者，之后 RESUME 返回 `SessionGone`。成功提交只解除 Detached 计费，实际缓冲继续占用全局额度。

例如 10,000 个会话各积压 1 MiB 发送和 512 KiB 接收载荷，需要约 14.65 GiB。默认 64 MiB 的 Detached 配额仅按载荷最多容纳 42 个这样满载的会话。实际容量还要计入槽位和会话开销，进程容量还需单列链路与编解码工作区。

## 7. 会话生命周期与恢复

### 7.1 状态

服务端用随机 128 位 `SessionID` 索引内存会话。首次 OPEN 时业务 `Authenticator` 返回玩家/租户身份，服务端用 `crypto/rand` 生成 256 位恢复令牌，只保存摘要并恒时比较。

| 状态 | 进入条件与对外行为 |
| --- | --- |
| `Opening` | 新建候选绑定；OPEN_OK 返回 ID、令牌、协商参数和离线宽限期；客户端先保存，再发 READY。 |
| `Active` | 服务端收到匹配的 READY 时提交绑定，首个出站帧为 READY_OK。客户端收到 READY_OK 时提交。双方随即通告接收状态，写者按第 6.2 节开放 DATA。每个 SessionID 只启动一次业务处理函数。 |
| `Detached` | 链路 EOF、写失败、心跳超时或失去确认进展。按第 6.4 节预算保留会话水位和队列，默认宽限期 120 s。 |
| `Resuming` | 替代链路完成 Noise 握手，双方核对水位并等待 READY 提交；业务仍可在预算内 `Send` 和读取已入队消息。 |
| `Closed` | 业务关闭、停服、到期、容量淘汰或状态不可恢复。唤醒阻塞调用，撤销令牌并回收缓冲。新登录取得新 SessionID。 |

### 7.2 双向续传握手

```mermaid
sequenceDiagram
    participant C as client / 客户端会话
    participant S as server / 服务端会话
    C->>S: 新链路完成 Noise 握手
    C->>S: RESUME(sid, token, C.rx, C.txAck, C.txTried, 凭据)
    S->>S: 校验身份与双向水位，预留新 epoch，隔离旧链路
    S->>C: RESUME_OK(epoch, S.rx, S.txAck, S.txTried)
    C->>C: 校验双向水位与本地缓冲连续性
    C->>S: READY(epoch)
    S->>C: READY_OK(epoch)
    S->>C: ACK(S.rx, 当前接收状态)
    C->>S: ACK(C.rx, 当前接收状态)
    C->>S: 从 S.rx+1 开始按序发送
    S->>C: 从 C.rx+1 开始按序发送
```

`epoch` 是本次候选绑定的编号：服务端分配并放入 RESUME_OK，客户端在 READY 中原样带回，服务端在 READY_OK 中确认。它同时是本地围栏 token：旧链路的读循环、写完成和定时器都带着旧 epoch，提交后其状态更新自然失效。epoch 只在上述控制帧体中出现，DATA/ACK 不带。

1. 客户端停用旧绑定并取得一致的水位快照。服务端校验令牌、重新认证凭据并将身份与 OPEN 时保存的 `Principal` 比对，同时核对原会话的压缩编号和双向接收上限在该端点可用。双方各自验证 `本地.txAck ≤ 对端.rx ≤ 本地.txTried`、`对端.txAck ≤ 本地.rx ≤ 对端.txTried`，且本地缓冲连续覆盖 `(对端.rx, 本地.txLast]`。回退到已释放前缀或跳过从未发送的消息均为 `CursorMismatch`。
2. 服务端在同一串行状态更新中取得本地快照、复核候选槽及上述水位和缓冲条件，通过后隔离旧链路并预留新 `epoch`。握手期间 `Send` 可向缓冲尾追加，写者等绑定完成才推进 `txTried`。两端 `rx` 冻结，`Recv` 可继续消费已入队消息。
3. 服务端在匹配候选链路收到 READY 后提交，客户端收到 READY_OK 后提交。此时才把对端快照的 `rx` 并入 `txAck`、释放前缀。新绑定重置写游标、重传计时器和 `rxHigh`，按当前队列余量通告接收状态。收到对端放行的独立 ACK 后，先重发 `(对端.rx, 旧txTried]`，再首发 `(旧txTried, txLast]`。两段服从同一窗口。候选上的业务帧不得提交。
4. 同一时刻只允许一个候选绑定；有效候选占位时其他尝试返回 `Busy`。每次预留 `epoch` 单调递增，取消也消耗代次；提交、更换、过期由同一会话锁/事件循环串行裁决。迟到旧链路的 DATA、ACK、EOF、写完成和定时器事件都不能修改新绑定。
5. 候选中断或握手超时，释放候选槽；客户端自 OPEN_OK 起就持有恢复资料，READY_OK 丢失也可重新协商。OPEN_OK 丢失的未公布会话按期限回收，客户端可重新 OPEN。失败尝试沿用原离线截止时间，已提交会话再次断线才开启新宽限期。

**恢复示例。** 客户端 `txAck=40, txTried=43, txLast=44`（44 是断线后入缓冲的）；服务端实际已收到 41，只是 ACK 没送达；反方向服务端 `txAck=17, txTried=20, txLast=20`，客户端已收到 18。恢复时双方报告 `S.rx=41`、`C.rx=18`。客户端释放到 41，重发 42、43，再首发 44；服务端释放到 18，依次发 19、20。即使游戏线程还没取走 41，原队列也只交付一次。

### 7.3 拒绝、关闭与客户端动作

`REJECT` 作用于候选链路，服务端拒绝候选时保留已有会话状态。已绑定链路上的 `CLOSE` 终止逻辑会话。客户端按原因决定下一步。

| reason | 使用场景 | 客户端动作 |
| --- | --- | --- |
| `1 AuthDenied` | 凭据无效，或恢复令牌、租户、玩家身份不匹配。 | 停止本次登录或恢复，向业务返回认证错误。更新凭据后可重新登录。 |
| `2 SessionGone` | 原进程找不到可恢复的 ID，包括到期、被淘汰或进程重启。 | 结束旧 Session。新 OPEN 登录，由业务同步状态。 |
| `3 CursorMismatch` | 双向水位或缓冲连续性检查失败。 | 结束旧 Session，新 OPEN 后全量同步。 |
| `4 Incompatible` | Noise 成功后，端点不能满足合法的压缩或容量参数，例如监听器已禁用原会话选定的 deflate。 | 保留会话与凭据，换同组可用端点继续当前 OPEN 或 RESUME，适用第 9 节退避。prologue 不匹配在 Noise 阶段失败。 |
| `5 Busy` | 候选槽已被占用，或端点暂时无认证资源。 | 在 Connect 的 ctx 或恢复宽限期内轮换重试。临时 I/O 错误同样处理。 |
| `6 Shutdown` | 停服端点可回 `REJECT(Shutdown)`，活动会话收到 `CLOSE(Shutdown)`。所有者撤销旧 ID 的恢复资格。 | 尚未返回 Session 的 `Connect` 在剩余 ctx 内换端点、新 OPEN。已返回的 Session 进入 Closed，业务可对可用端点重新 `Connect`，以新 ID 登录并同步。 |
| `7 Normal` | 业务正常关闭，发送 `CLOSE(Normal)`。 | 结束当前 Session 和自动重拨，向等待者报告正常关闭。 |
| `8 ProtocolError` | 已认证的帧含非法类型、标志、长度、状态或未来 ACK。 | 候选上结束本次握手并报告协议错误。活动绑定检测到违规时尽力发 `CLOSE(ProtocolError)`。发送或收到此 CLOSE 都终止会话并上报。 |

### 7.4 恢复边界

v1 的恢复部署单位是**单个服务进程**。客户端配置的 TCP、WS、KCP 恢复端点应直达同一进程及其 `registry`。SessionID 和令牌位于 Noise 密文中，普通负载均衡器无法据此把重拨分配给原实例。v1 没有明文路由提示或跨实例恢复协议。进程退出后，在其他实例上发起新 OPEN 并同步游戏状态。将来的跨节点迁移还需一致地移交双向水位、未确认载荷、已确认未消费的队列、身份和所有者租约。

## 8. 公共 API

### 8.1 session

```go
package session

type ID [16]byte

type Message struct {
    ID         uint32
    Payload    []byte
    NoCompress bool
}

type Received struct {
    Seq     uint64
    ID      uint32
    Payload []byte
}

type State uint8

const (
    StateOpening State = iota + 1
    StateActive
    StateDetached
    StateResuming
    StateClosed
)

type Stats struct {
    Sent         uint64        `json:"sent"`
    Acked        uint64        `json:"acked"`
    Retransmits  uint64        `json:"retransmits"`
    Received     uint64        `json:"received"`
    Duplicates   uint64        `json:"duplicates"`
    Inflight     uint64        `json:"inflight"`
    SendBufBytes uint64        `json:"send_buf_bytes"`
    RecvBufBytes uint64        `json:"recv_buf_bytes"`
    RTT          time.Duration `json:"rtt"`
}

type Session interface {
    ID() ID
    State() State
    Send(ctx context.Context, msg Message) (uint64, error)
    SendBatch(ctx context.Context, msgs []Message) (firstSeq uint64, err error)
    TrySend(msg Message) (uint64, error)
    WaitAck(ctx context.Context, seq uint64) error
    Recv(ctx context.Context) (Received, error)
    RecvBatch(ctx context.Context, dst []Received) (n int, err error)
    Close(ctx context.Context) error
    Stats() Stats
}
```

| 入口 | 可依赖的行为 |
| --- | --- |
| `Send` / `TrySend` | 入缓冲成功返回正序号，失败返回 0 且不消耗序号。入队与取消并发时以提交点裁决。载荷超过对端 `maxPlain` 同步返回 `ErrTooLarge`。 |
| `SendBatch` | 按输入顺序一次提交整批，返回首个序号，第 i 项序号为 `firstSeq + uint64(i)`（i 从 0 起）。空批返回 `(0, nil)`。单项非法直接报错，单条超长或整批超过固定发送容量返回 `(0, ErrTooLarge)`。临时余量不足等待额度、关闭或 ctx 取消。失败整批未入队且不占号。每条消息仍独占一条 DATA 和一个在途槽。 |
| `WaitAck` | `1 ≤ seq ≤ txAck` 立即成功，确认点是对端入队。0 或大于 `txLast` 返回 `ErrInvalidSeq`。取消等待后已提交消息仍可重发。 |
| `Recv` | 每会话一个消费者。成功时把载荷复制到调用方独占的切片，再归还队列缓冲。调用方可修改并跨下一次读取、恢复或关闭持有。库不会回收或复用返回的字节。挂起时可读取已入队消息或继续等待，会话最终失效时返回带原因的终止错误。 |
| `RecvBatch` | 与 `Recv` 共用一个 FIFO 消费者。`len(dst)==0` 返回 `(0, nil)`。否则等到至少一条可读，再取当前已有的最多 `len(dst)` 条写入 `dst[:n]`，每条载荷所有权同 `Recv`。取到消息返回 `(n, nil)`，出队前取消返回 `(0, ctx.Err())`。 |
| `Close` | 尽力发 CLOSE 并终止本地等待；需要可靠送达时先 `WaitAck` 最后一个序号。 |

可选业务编解码：

```go
type Codec interface {
    Marshal(msg Message) ([]byte, error)
    Unmarshal(id uint32, payload []byte) (any, error)
}
```

协议层只搬运 `(msgID, payload)`，Codec 由业务在 `Recv` 之后调用，或由上层 RPC 框架封装。

### 8.2 server

```go
package server

type Principal struct {
    TenantID string
    PlayerID string
}

type Authenticator func(ctx context.Context, credential []byte) (Principal, error)

type Handler interface {
    OnBoot(s *Server)
    OnShutdown(s *Server)
    // 每个 SessionID 调用一次，ctx 在逻辑会话终止时取消。
    OnSession(ctx context.Context, principal Principal, s session.Session)
    // 同一会话串行通知，回调应及时返回。
    OnStateChange(s session.Session, from, to session.State, cause error)
}

type BuiltinHandler struct{} // 实现 Handler 的四个空方法，可匿名嵌入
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

func New(opts ...Option) (*Server, error)
func (s *Server) Serve(ctx context.Context) error
func (s *Server) Shutdown(ctx context.Context) error
func (s *Server) Stats() Stats
```

`New` 接受 `WithListen(...)`、`WithDriver(...)`、`WithHandler(h)`、`WithAuthenticator(fn)`、`WithServerKey(key)`、`WithGracePeriod(d)`、`WithLimits(limits)`、`WithLogger(l)`。`WithLimits` 包含本端接收上限、各项预算及握手和控制帧限制。

`Serve` 打开所有监听器后调用一次 `OnBoot`，随后开始接入。部分监听失败则回收已打开的监听器并返回错误。首次 READY 提交的业务可见顺序为 `OnStateChange(..., Active)` 返回 → 在独立 goroutine 调用 `OnSession(ctx, principal, s)` → 该消费者通过 `Recv`/`RecvBatch` 取得第一条消息。协议可先在预算内入队。状态回调只观察状态，业务消费从 `OnSession` 启动。恢复成功只再次通知 `OnStateChange(..., Active)`，沿用原处理函数、ctx 和身份。

`Shutdown(ctx)` 停止监听、候选绑定和新的发送入队，撤销恢复资格并回收挂起会话。活动绑定继续发送已入队消息、接收确认，直到 `txAck == txLast` 或 ctx 到期。对仍可写的绑定尽力发 `CLOSE(Shutdown)` 后关闭，终止会话等待和业务 ctx。完成回收后，同一次成功启动的服务调用一次 `OnShutdown`，并发停服共用此次关闭。客户端动作见第 7.3 节。

`Stats()` 返回进程内该 Server 的快照。活动数、挂起数、挂起字节、在握手数和收发缓冲字节为当前值。挂起数含尚未提交的恢复候选。其余字段是 Server 生命周期累计值，接到 RESUME 计尝试，READY 提交计成功，失败或超时计失败。

### 8.3 server 内部流程

- 每个监听端点一个 accept 循环。按远端 IP 限制同时打开的连接（默认 128）和未完成的握手（默认 8），每进程最多 256 个并发握手。开始高成本操作前取得额度，超限立即关闭。失败、超时和正常退出均归还对应额度。
- 自接入起，Noise、OPEN/RESUME、认证到 READY 的候选握手共享 5 s 截止时间。`Authenticator` 接受派生 ctx，默认最多 2 s 且受握手剩余时间限制，数据库等后端调用须遵守取消。OPEN 保存返回的租户/玩家，RESUME 校验令牌并要求重新认证返回相同身份。
- 每条链路对认证后的入站控制帧使用令牌桶，默认 256 帧/s、突发 512 帧，超限终止该链路。出站合并相同状态的 ACK，心跳与必需的流控通告使用控制额度。日志、错误和跟踪对 `token`、`credential` 脱敏，不记录原值、原始认证帧或带凭据的错误正文。
- `registry` 以 `SessionID` 分片索引 `*entry`（所有者、状态、最后活跃、宽限定时器、协议引擎）。路由到同一进程的多个监听器共享该索引。
- 协议引擎负责水位、缓冲和链路代次；业务 `OnSession` 在独立 goroutine 中运行，只通过 `Session` 接口交互，不直接触碰链路。
- 宽限期由共享时间轮管理；过期条目在注册表锁内摘除，再由引擎执行最终关闭和令牌撤销。

### 8.4 client

```go
package client

type Option func(*Client) error

type Stats struct {
    DialAttempts     uint64        `json:"dial_attempts"`
    EndpointSwitches uint64        `json:"endpoint_switches"`
    ResumeAttempts   uint64        `json:"resume_attempts"`
    ResumeSuccesses  uint64        `json:"resume_successes"`
    ResumeFailures   uint64        `json:"resume_failures"`
    Retransmits      uint64        `json:"retransmits"`
    Duplicates       uint64        `json:"duplicates"`
    SendBufBytes     uint64        `json:"send_buf_bytes"`
    RecvBufBytes     uint64        `json:"recv_buf_bytes"`
    RTT              time.Duration `json:"rtt"`
}

func New(opts ...Option) (*Client, error)
func (c *Client) Connect(ctx context.Context) (session.Session, error)
func (c *Client) Close(ctx context.Context) error
func (c *Client) Stats() Stats
```

`New` 接受 `WithEndpoints(...)`、`WithServerPublicKey(key)`、`WithCredentials(fn)`、`WithReconnect(policy)`、`WithLimits(limits)`、`WithTLSConfig(cfg)`、`WithStateHandler(fn)`、`WithLogger(l)`。

`Connect(ctx)` 包含首次拨号、轮换、退避以及直至 READY_OK 的握手，按第 7.3、9 节处理可重试错误。已经取得 OPEN_OK 而 READY_OK 丢失时，后续尝试使用已保存的 ID 和令牌走 RESUME。ctx 先到期则返回 `ctx.Err()` 并释放本次候选和未返回的本地会话。成功则在首次 Active 通知后返回 Session，此后的重拨由 Client 生命周期接管。断线期间业务继续持有同一对象。

`WithStateHandler` 接收每会话串行的状态事件。收到 `CLOSE(Shutdown)` 后，下一次 `Connect` 优先在其余可用端点发起新 OPEN。若原进程的整个端点组均已停服，业务可用 `WithEndpoints` 指定其他进程，创建新 Client 登录并同步旧会话的未确认消息。`Client.Close` 终止拨号、退避及当前会话。

客户端 `Stats` 的缓冲字节数和当前绑定 RTT 为瞬时值，其余为 Client 生命周期累计值。发起 RESUME 计尝试，收到有效 READY_OK 才计成功。

## 9. 重连与端点选择

`client` 在首次 Connect 和后台恢复中共用端点选择规则，同时只运行一个拨号循环。

1. 首次 Connect 立即按配置顺序尝试。恢复优先上次成功端点，再轮换同组备用端点。收到 `Incompatible` 跳至本轮下一端点，全部失败后才等待下一轮。
2. 初始 `n=0`，令 `base = min(5 s, 100 ms × 2ⁿ)`。一轮失败后在 `[base/2, base]` 中均匀取等待时长，再递增 `n`（达到上限后保持）。首次等待为 50～100 ms。READY_OK 后若连续 Active 不足 30 s 又断线，按同样规则退避后才开始下一轮。连续 Active 满 30 s 才将 `n` 清零。
3. 每次拨号和整个候选握手分别最多 5 s。首次拨号、轮换和退避均受 `Connect(ctx)` 取消约束。有待恢复的 ID 时还受原宽限截止时间约束。返回 Session 后改由 Client 关闭信号和剩余宽限期约束。等待可立即被取消。
4. 活动链路空闲 10 s 发 PING，等待流控放行时也至少每 10 s 探测一次。30 s 内无有效入站帧则解绑。两端使用各自的单调时钟，服务端独立执行到期回收。

会话状态事件 `Opening → Active → Detached → Resuming → Active`（或 `→ Closed`）按会话串行投递，回调在协议锁外执行。宽限期由服务端共享定时器管理。

## 10. 并发模型与关闭

- 每条活动链路一个读循环、一个写循环；会话状态（水位、缓冲、绑定）只有一个串行修改入口。
- 网络 I/O、压缩、解密和业务代码都在锁外运行。
- 读取者完成解压后，在提交消息与水位的临界区再次核对链路代次。写者在锁外编码，提交载荷替换时复核条目是否仍有效。
- 写者持有缓冲条目的独立引用。ACK 可释放环槽，服务端实际占用的字节额度在最后一个引用归还时释放。
- 解绑时隔离旧代次、记录离线起点，随后取消 I/O 并回收旧循环。过期与容量淘汰共用同一最终关闭路径。
- `Close` 取消拨号并尽力发送 `CLOSE(Normal)`。`Shutdown` 按第 8.2 节保留活动写者直到排空或到期。终止时唤醒 `Send`、`Recv`、`WaitAck` 及批量调用，释放缓冲与令牌。
- 所有 goroutine 都有 ctx 或 done 通道出口；测试用 `goleak` 检查。

## 11. 压测工具 wenetbench

```sh
wenetbench serve -listen tcp://127.0.0.1:7000 -listen ws://127.0.0.1:7001/game \
  -listen kcp://127.0.0.1:7002 -public-key-out ./bench.pub \
  -max-conns-per-ip 2048 -max-handshakes-per-ip 64

wenetbench run -endpoints tcp://127.0.0.1:7000,ws://127.0.0.1:7001/game \
  -server-key ./bench.pub -scenario resume -clients 1000 -ramp 30s -duration 2m \
  -rate 20 -payload 256 -disconnect-every 15s -seed 42 -json run.json
```

| 参数 | 含义 |
| --- | --- |
| `-max-conns-per-ip` / `-max-handshakes-per-ip` | `serve` 的单 IP 连接和并发握手上限。示例为同一回环 IP 的 1,000 个客户端设定压测额度。 |
| `-rate` | 每个活跃玩家每秒计划发送的消息数。 |
| `-duration` | 爬坡后的稳态时长。 |
| `-scenario` | `echo`、`push`、`resume`、`slow`、`compress`、`mixed`。 |
| `-disconnect-every` | 周期性主动断链，验证恢复。 |
| `-seed` | 固定负载与故障注入序列，保证可复现。 |

`resume` 场景每次断线后轮换首选端点，用同一 SessionID 继续。虚拟玩家在载荷内放独立业务流水号；接收端按 `(runID, playerID, direction)` 计数，记录缺口、重复、乱序和内容校验失败。结束时停止生成新消息，限时等待双方排空，再核对所有成功 `Send` 的流水号；任一缺失、重复、乱序、内容不符或排空超时都返回非零退出码，并在 JSON 中保留首个出错方向和序号。

| 场景 | 回答的问题 |
| --- | --- |
| 空载长连、匀速小包、固定速率突发 | 每连接内存、心跳开销、排队延迟、每秒消息数与有效载荷字节数。 |
| 双向推送、慢消费者 | 双方队列满时 ACK、探测与流控是否继续；消费恢复后能否按序排空。 |
| 断线风暴、跨协议恢复 | 首次失联→READY_OK、→积压排空的耗时；宽限期内恢复成功率；旧连接迟到是否影响新会话。 |
| 压缩对照、不同消息大小 | `none`/`deflate` 对可压缩与随机数据的链路字节、CPU、分配量、p99 延迟。 |
| 弱网与丢 ACK | `tc netem` 作用于真实传输。会话层故障注入在认证解密后、状态机提交前操作 DATA/ACK，用固定种子产生丢失、重复、乱序和延迟。 |
| 小包与挂起容量 | 比较单条与批量 16 条的分配数、系统调用/消息、p99 延迟。记录断线风暴下的 `DetachedBytes`、淘汰数与堆峰值。 |

报告输出计划发送、成功入缓冲、累计确认、业务实收和排空超时。延迟直方图统计计划发出至回显到达、入缓冲至收到 ACK、恢复耗时的 p50/p95/p99。JSON 记录 Git 提交、Go 版本、硬件、OS、拓扑、协议、随机种子、压缩参数及实际接入限额。服务端从 `Stats()` 读取活动/挂起会话、收发缓冲字节、重发数、重复接收数和恢复结果，从系统与 Go 运行时采集 CPU、堆和 goroutine 数。

## 12. 测试与验收

| 层级 | 内容 |
| --- | --- |
| wire | 固定向量覆盖第 5.1 节的 `hi` 和 512 个 `a`，以及空载荷、65,497 B 上限、压缩流截断与多余字节。用 60 KiB/8 KiB 两个方向验证发送、接收和恢复后的边界。fuzz 覆盖非法标志、长度和解压超限。 |
| secure | Noise 握手向量、双端加解密、记录计数器、认证失败、令牌恒时比较。 |
| sendbuf/ack | 假时钟覆盖零值、等值、回退、未来 ACK 和满在途窗口补发。故意让 42、43 先到，补入 41 后仍收到 Gap(41) 并补齐后缀。健康流水线的普通 ACK 只释放前缀。 |
| recvbuf/流控 | 低水位暂停、跨高水位和全局额度唤醒。确认拒收帧无暂存、无水位推进。PONG 推进水位时继续暂停，等值无 Paused 独立 ACK 放行，旧代次 ACK 无效。 |
| 缓冲与批量 API | 首发压缩替换原载荷，重传/换链复用帧体并重新加密。取消和超容时批量提交不留半批或序号空洞。持有并修改 `Recv`/`RecvBatch` 返回值，后续读取、池复用和关闭后互不影响。 |
| resume | 在 DATA/ACK、RESUME_OK、READY、READY_OK 前后断线，验证参数沿用、暂停状态再通告、身份一致、并发接管和旧链路围栏。覆盖宽限期到期、最老挂起会话淘汰与 READY 竞争、服务重启。 |
| API 与生命周期 | 记录 OnBoot、首次 Active、OnSession、首次业务交付、再次 Active 和 OnShutdown 的顺序及次数。假时钟覆盖 Connect 取消、端点不兼容切换、短时抖动与稳定后退避复位。区分 Shutdown 后新 OPEN 和 Normal 后停止。 |
| 接入限制 | 每 IP 连接/握手数与全局握手数分别封顶。检查 5 s 握手截止、认证 ctx 传播、控制帧突发限额、失败路径额度归还及敏感字段脱敏。 |
| 适配器 | TCP 拆包/粘包/短写、WS 分片/文本帧、KCP 底层丢包。三者均按写入顺序读出完整记录。截断后断链，密文记录故障由 secure 测试验证认证失败。 |
| 端到端 | 三种协议在同一进程各监听器间恢复的矩阵、`go test -race ./...`、goleak 和吞吐/分配基线。 |

验收门槛：

- 正常排空后，成功 `Send` 的业务流水号与对端实收逐条相等；乱序、重复、丢失均为零。
- 任意断点恢复后，双方按原顺序继续交付；旧链路迟到事件不改变新绑定。
- 畸形帧、认证失败、长度越界、截断压缩流都不推进水位。
- 关闭后连接、定时器、队列引用和 goroutine 回到基线。

## 13. 实施顺序

| 阶段 | 产物 | 完成条件 |
| --- | --- | --- |
| M1 链路与帧 | 按第 8 节冻结公共 API，实现有序 `Link`、TCP/WS/KCP、帧编解码、Noise 和压缩 | 记录前缀契约、双向 `maxPlain`、两种 DATA 格式、固定向量和非法输入验证通过。 |
| M2 有序会话 | 双向发送环、累计 ACK、收发流控、超时、批量读写和载荷所有权 | 故障注入后按序收齐，覆盖持续 Gap、暂停解除和配额唤醒，记录小包和压缩分配基线。 |
| M3 两端与恢复 | 认证与回调、重拨退避、两阶段绑定、挂起预算、关闭和聚合统计 | 三协议双向切换、候选断点、容量淘汰、停服及接入限流通过，记录挂起内存峰值。 |
| M4 压测与发布 | `wenetbench`、回显示例、指标、可复现基线 | `go test -race ./...`、fuzz、goleak 通过；固定机器跑 1,000 玩家 × 20 msg/s 与慢消费场景，指标写入发布说明。 |

## 14. 关键取舍

- **Go-Back-N** 用 `rxHigh` 记录缺口上界，按窗口补发有序后缀。后续选择性 ACK 可沿用 22 B 公共帧头，通过协商扩展 ACK 帧体携带接收位图。v1 的 ACK 帧体为空。
- **重传层次**。TCP、WS、KCP 均提供可靠有序记录流。链路内的网络丢包由底层恢复。会话重传主要处理 ACK 随断链丢失和断线续传。`Gap` 常见于恢复或暂停后队列曾丢弃 DATA 的边界、会话层故障注入，将来的数据报方案也需要处理缺口。
- **逐消息 DEFLATE** 允许独立重发。常见的未压缩 DATA 固定开销为 38 B（22 B 公共头和 16 B 标签），压缩 DATA 为 40 B 加压缩流，两者均另计适配器封装。
- **Noise** 在 TCP/WS/KCP 上使用同一服务身份。WSS 可额外用 TLS 保护 HTTP 层。
- **内存恢复** 依赖原进程仍持有队列、身份和水位。宽限期或容量淘汰结束这项保证。
- **单写者与批量 API** 保留每条消息独立的序号、ACK 提交点和压缩决策，批量入队和出队减少协议锁获取次数。
