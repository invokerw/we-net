# we-net/6 · 会话配置与握手迁移

> 2026-12-17 · 本版从 [we-net/5](handshake-v5.md) 升级，旧会话不能跨版本恢复。第 7 节汇总 v6 的默认值和取值范围。当前队列与恢复规则见 [we-net/7](handshake-v7.md)。

**服务端决定双向通信参数，两端各自决定本地队列容量和重放历史上限，应用决定保留哪些玩家会话。** 这次调整同时影响 Go 接口和报文格式，客户端与服务端需要配套升级。

| 由谁决定 | 负责的内容 | 生效范围 |
| --- | --- | --- |
| 服务端 | `MaxPlain`、`GracePeriod`、压缩方式 | 每条链路通过 `SERVER_HELLO` 下发，同一逻辑会话恢复时保持一致 |
| 客户端和服务端各自配置 | `SendMessages`、`ReceiveMessages`、`ReplayMessages` | 本端每个会话的收发槽位和发送历史，不参与握手 |
| 服务端网络层 | 每 IP 连接数、每 IP 和全局并发握手数、握手超时 | 新建连接与重连共用 |
| 应用层 | 登录期限、在线人数、离线人数、提前淘汰策略 | 应用通过会话事件维护玩家状态，按需关闭会话 |

## 1. 配置接口

客户端继续使用 `client.WithLimits`，其中 `client.Limits` 仍是 `session.Limits` 的别名。每个槽位容纳一条消息，重放历史复用发送槽位。

```go
// session/limits.go
type Limits struct {
	SendMessages    int // 本端发送队列槽位数
	ReceiveMessages int // 本端接收队列槽位数
	ReplayMessages  int // 本端为断线恢复最多保留的发送历史条数，0 表示跟随 SendMessages
}
```

服务端通过 `server.WithLimits` 配置本地队列、通信参数和连接准入。压缩开关继续使用 `server.WithCompression(bool)`。

```go
// server/options.go
type Limits struct {
	session.Limits

	MaxPlain    int           // 双向单条消息的原始载荷上限，单位为字节
	GracePeriod time.Duration // 断线后允许恢复的时长，0 表示关闭恢复

	ConnectionsPerIP int           // 单 IP 并发连接上限，含握手中的连接
	HandshakesPerIP  int           // 单 IP 并发握手上限
	Handshakes       int           // 当前 Server 所有监听地址共享的并发握手上限
	HandshakeTimeout time.Duration // 单次连接从接入到完成握手的超时时间
}
```

### 配置迁移

| 现有配置 | 目标行为 |
| --- | --- |
| `session.Limits.MaxPlain` | 移至 `server.Limits.MaxPlain`。双向默认上限从 60 KiB 降为 8 KiB。需要更大消息的应用应在服务端显式调高 |
| `server.WithGracePeriod(d)` | v6 直接删除。通过 `server.WithLimits` 设置 `server.Limits.GracePeriod`，默认值由 `server.DefaultLimits()` 提供 |
| `client.WithCompression` | 移除。服务端默认关闭压缩，开启后两端使用同一算法 |
| `SendBytes`、`ReceiveBytes` | 移除。队列按槽位限制积压，按 `MaxPlain` 校验每条消息 |
| `ReplayMessages` | 保留。零值改为跟随本端发送槽位数，取消原先最多 16 条的自动取值规则。显式值超过 `SendMessages` 时配置校验失败。已确认的消息不再保留 |
| `InflightMessages`、`InflightBytes` | 删除。协议内部将每个方向的在途窗口设为 `min(32, SendMessages)` 条 |
| `GlobalSendBytes`、`GlobalReceiveBytes` | 移除跨会话的收发字节配额和相关等待逻辑 |
| `DetachedBytes`、`DetachedSessions` | 移除离线容量限制和超限淘汰。保留宽限期回收，不新增 `MaxSessions` |

所有限制均不支持 `-1`，包括每 IP 的连接数和握手数。`GracePeriod` 的正值向上取整到毫秒。服务端只做一次取整，HELLO 的 `GraceMS` 和本地过期时间使用同一个值。

### 使用示例

示例中服务端使用默认的 64 个发送槽位，最多保留 32 条下行历史。客户端将发送队列改为 32 槽，最多保留 16 条上行历史。两端都从默认配置开始修改，避免遗漏准入配置，或因 `GracePeriod` 的零值意外关闭恢复。

```go
// 服务端
sl := server.DefaultLimits()
sl.ReplayMessages = 32
sl.MaxPlain = 4 << 10
sl.GracePeriod = 30 * time.Second
srv, err := server.New(listen, serverHandler,
	server.WithLimits(sl), server.WithCompression(true))
```

```go
// 客户端
cl := session.DefaultLimits()
cl.SendMessages = 32
cl.ReplayMessages = 16
c, err := client.New(endpoint, clientHandler, client.WithLimits(cl))
```

## 2. 每条链路只下发一次通信参数

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    opt KCP
        C->>S: START
    end
    S->>C: SERVER_HELLO (Compression, MaxPlain, GraceMS, …)
    opt 启用协议加密
        C->>S: KEY_REQ
        S->>C: KEY_ACK
    end
    alt 首次创建
        C->>S: OPEN
        S->>C: OPEN_OK (Epoch, SID, Token)
    else 恢复已有会话
        Note over C: 核对原会话参数和服务端身份
        C->>S: RESUME
        S->>C: RESUME_OK
    end
    C->>S: READY
    S->>C: READY_OK
```

### 报文变化

沿用[公共帧头](../internal/protocol/wire/control.go)的 18 字节布局。下表的会话帧长度包含公共帧头，未计传输层长度前缀和加密标签。HELLO 使用独立的握手头。

| 报文 | v5 | v6 | 长度变化 |
| --- | --- | --- | --- |
| `SERVER_HELLO` | `CompressionMask` 表示候选算法集合 | 原位置改为 `Compression`，占 1 字节。保留 `MaxPlain` 和 `GraceMS`，各占 4 字节 | 明文 50 B、加密 568 B，长度不变 |
| `OPEN` | 帧体为 `Mask` 和 `MaxPlain` | 帧体为空，保留帧头以区分 `OPEN` 和 `RESUME` | 23 B → 18 B |
| `OPEN_OK` | 依次携带 `Epoch`、`SID`、`Token`、`Compression`、`MaxPlain`、`GraceMS` | 仅保留 `Epoch` 8 B、`SID` 16 B、`Token` 32 B，首次 `Epoch = 1` | 83 B → 74 B |

一次新建会话减少 **14 字节**，握手往返次数不变。`OPEN`、`OPEN_OK` 的 `Flags`、`Seq` 和 `Ack` 均为 0，整数沿用大端序。严格校验帧长，拒绝多余字段和截断帧。`RESUME`、`RESUME_OK`、`READY`、`READY_OK`、`RESUME_DONE`、DATA 和 ACK 保留现有布局与顺序。

- **消息大小**　两端从 HELLO 创建使用单个 `MaxPlain` 的 `DataCodec`。本地发送超限返回 `session.ErrTooLarge`，收到超限的原始或压缩消息按协议错误处理。
- **压缩**　`0` 表示 `None`，`1` 表示 `LZ4`。启用 LZ4 后保留逐条 DATA 的压缩标记，小消息或压缩无收益时发送原始载荷。客户端无法使用服务端指定的合法算法时，以 `session.Incompatible` 拒绝本次握手，不自动改用其他算法。
- **恢复**　客户端在发出恢复令牌前检查服务端身份、链路保护方式和三个固定参数。服务端也在预留候选连接时复核。`MaxPlain`、`GraceMS` 或 `Compression` 变化时返回 `session.Incompatible`，身份或加密保护不匹配沿用 `session.EncryptionMismatch`。失败的尝试不得重置原离线截止时间。
- **版本切换**　HELLO、KEY_REQ、KEY_ACK 和 KCP START 的握手头改为 `57 4e 06 kind`，同步签名域 `we-net/6 hello` 和密钥派生标签 `we-net/6 traffic`。保留签名校验、公钥固定、换钥和降级防护。v5 与 v6 互相拒绝，旧令牌不能跨版本恢复。分批上线时可用独立端点，排空旧会话后重新连接并登录。

### 换钥与互操作

HELLO 在 4 B 握手头后依次放置加密开关 u8、算法编号 u8、`MaxPlain` u32、`GraceMS` u32 和 32 B 随机数。明文模式在这 46 B 后附两个零值 u16。加密模式依次追加 DER 长度 u16、422 B RSA 公钥、32 B Ed25519 公钥、签名长度 u16 和 64 B 签名。KCP START 在 4 B 握手头后补零至 576 B。

HELLO、KEY_REQ、KEY_ACK、START 的 kind 分别为 `01`、`02`、`03`、`04`。传输层长度前缀和 KCP 的 START 不参与哈希。下文 `||` 表示字节拼接。`H`、`Q`、`A` 分别为包含四字节握手头的完整 HELLO、KEY_REQ 和 KEY_ACK。

1. 加密时客户端验证 Ed25519 对 `"we-net/6 hello" || H[0:502]` 的签名，再校验 RSA-3072 公钥。签名覆盖两把公钥，排除签名长度与签名。自动模式在发 KEY_REQ 前记住网关公钥，严格模式要求预置公钥匹配并拒绝明文。自动模式无法独立验证首次连接的网关身份。
2. 客户端生成随机 16 B `ClientKey`，用 RSA-OAEP 加密，哈希与 MGF1 使用 SHA-256，标签为 `SHA256(H)`。KEY_REQ 包含头和 384 B 密文，共 388 B。
3. 服务端生成随机 16 B `ServerKey`，用 `ClientKey` 做 AES-128-GCM 加密，附加数据为 `SHA256(H || Q) || A[0:4]`。KEY_ACK 包含头、12 B 随机 nonce、16 B 密文和 16 B 标签，共 48 B。
4. 从 OPEN 或 RESUME 起，两个方向分别从计数器 `i = 0` 开始加密含 18 B 帧头的完整会话帧。控制帧和 DATA 共用方向计数器。上行为 `dir = 1`，下行为 `dir = 2`。每 2²⁰ 条记录更换派生密钥，计数器持续递增。每次重连重新换钥。明文模式跳过换钥并直接传送会话帧。

```text
T     = SHA256(H || Q || A)
info  = "we-net/6 traffic" || BE32(dir) || BE64(floor(i / 2^20))
key   = HKDF-SHA256(ikm=ServerKey, salt=T, info=info, L=16)
nonce = BE32(dir) || BE64(i)
body  = AES-128-GCM.Seal(key, nonce, frame, AAD=T || nonce)
```

[独立向量](../internal/protocol/secure/testdata/handshake-v6.json)由当时的 Node.js 脚本生成。`up`、`down` 分别覆盖计数器 0、1、2²⁰−1 和 2²⁰。私钥仅用于测试。保留的 v4、v5 向量只用于验证旧版拒绝。

## 3. 固定槽位、流控与恢复

创建会话时分配固定长度的收发环形队列，载荷随消息分配和释放。队列不扩缩容。两端可以使用不同的队列长度和重放历史上限。

在线时，待发消息和已发送但未确认的消息合计最多占用 `SendMessages` 个槽位。其中在途消息最多 `min(32, SendMessages)` 条。收到累计 ACK 后立即释放已确认的槽位。旧链路写协程仍持有的载荷等它归还引用后再释放。

| 场景 | 行为 |
| --- | --- |
| 单条消息超过 `MaxPlain`，或整批条数超过 `SendMessages` | 返回 `session.ErrTooLarge`，整批不入队，不消耗序号 |
| 在线时发送队列暂时没有足够槽位 | `TrySend` 立即返回 `session.ErrWouldBlock`。`Send` 和 `SendBatch` 等待可用槽位、上下文取消或会话关闭 |
| 正在补发，或再次断线后队列仍受保护 | 空间不足时发送操作立即返回 `session.ErrWouldBlock`，避免业务回调等待依赖它完成的补发 |
| 接收队列已满 | 通告 `Paused`。至少一半槽位空闲后恢复接收，单槽队列在出队后恢复。控制帧仍可发送 |
| 普通离线期间发送 | 新消息继续按序编号。历史达到上限后，逐条覆盖最早的消息 |

### 重放历史与恢复边界

`ReplayMessages` 决定本端为对端保留多少条发送历史。设实际条数上限为 `N`。配置为 `0` 时，`N = SendMessages`，默认是 64 条。显式配置为正数时，`N = ReplayMessages`，且不得超过 `SendMessages`。历史和在线队列共用同一个发送环。

1. **普通断线**　按序号保留最近 `N` 条未确认消息，包含已入队但尚未发出的消息。未确认消息不足 `N` 条时全部保留。调小 `N` 不影响在线时可用的发送槽位。
2. **恢复校验**　两端分别根据对端的累计 ACK 检查所需区间，在线接管旧链路时也使用相同的历史上限。任一方向缺少一条消息就拒绝整次恢复，返回 `session.CursorMismatch`，由应用重新登录并同步状态。对端的 ACK 不能低于本端已记录的确认序号，也不能超过本端已尝试发送的最大序号。
3. **补发与重试**　预留成功后固定本次补发的截止序号。随后入队的新消息使用剩余发送槽位，不计入本次历史，等双方完成 `RESUME_DONE` 交换后再发送。补发期间再次断线，重试沿用原截止序号。已预留的补发消息和补发期间排队的新消息在确认前禁止滚动覆盖，合计仍受 `SendMessages` 限制。

例如，`SendMessages = 64`、`ReplayMessages = 16`，本端已尝试发到第 64 条，最后收到的 ACK 为 32。普通断线后只保留第 49～64 条。若重连时对端报告已收到第 48 条，恰好可以补齐 16 条。若只收到第 47 条，第 48 条已丢失，恢复失败。若使用默认的 `ReplayMessages = 0`，即使对端只收到第 32 条，也能补齐第 33～64 条。

### 移除字节配额后的容量变化

单端每个会话的**环内原始载荷上限**为 `(SendMessages + ReceiveMessages) × MaxPlain`。消息历史复用发送槽位，计算时只计一次。

| 配置 | 发送槽位 | 接收槽位 | `MaxPlain` | 环内原始载荷上限 |
| --- | ---: | ---: | ---: | ---: |
| v6 默认配置 | 64 | 64 | 8 KiB | 1 MiB |
| 第 1 节示例的服务端 | 64 | 64 | 4 KiB | 512 KiB |
| 第 1 节示例的客户端 | 32 | 64 | 4 KiB | 384 KiB |
| 沿用 v5 的槽位数和消息大小默认值 | 512 | 256 | 60 KiB | 45 MiB |

v5 的发送和接收缓冲另有 1 MiB 和 512 KiB 的存储配额。删除它们后，沿用原槽位数会显著提高满队列时的内存需求。上表没有计入槽位、消息结构、正在处理或写出的载荷、编解码工作区和传输层缓冲。固定槽位能约束单会话的积压量，整个进程的内存用量和每秒处理的消息数仍取决于连接规模和实际流量。

## 4. 会话保留与应用职责

服务端仅按 `GracePeriod` 控制断线保留时长。保留 [expiryWheel](../server/expiry.go) 和 [reap](../server/offline.go)，继续在候选连接预留和提交前检查过期。等待 `READY` 期间若已过期，撤销候选和令牌，拒绝恢复。`GracePeriod = 0` 时断线即结束，客户端不再尝试恢复该会话。此时服务端也拒绝对在线会话的 `RESUME`，原连接保持可用。

应用在 `OnOpen` 初始化状态和登录期限，通过 `OnDisconnect`、`OnReconnect`、`OnClose` 维护人数，按业务规则提前结束会话。`OnResumeComplete` 仍表示双方都已完成补发处理。重连复用原有会话对象，`OnOpen` 对每个逻辑会话只调用一次。

**应用还看不到首次握手未完成的会话。** 服务端在[处理 OPEN](../server/candidate.go) 时就会注册会话。若首次握手在 `OPEN_OK` 后中断，注册表可能将它保留到宽限期结束，以便首次通过 `RESUME` 提交。这期间应用尚未收到 `OnOpen`。每 IP 限制和并发握手限制也无法约束整个宽限期内累计保留的数量。上线前应测量连续中断握手时的峰值占用，结合新连接到达速率和宽限期规划容量。

### 统计口径

- 保留 `Stats.ActiveSessions` 和 `Stats.DetachedSessions`，以及握手、重连、重传和重复消息计数。应用仍可查询离线会话数。
- 删除依赖离线计费和容量淘汰的 `Stats.DetachedBytes`、`Stats.DetachedEvictions`。
- `Server.Stats()` 查询时遍历注册表，汇总各引擎快照中的 `SendBufBytes` 和 `RecvBufBytes`，包含离线会话。会话移出注册表后，即使旧写协程尚未退出，其缓冲占用也不再计入。收发路径无需维护全局字节计数。

## 5. 实施清单

- [x] **配置接口**　调整 [session/limits.go](../session/limits.go)、[server/options.go](../server/options.go) 和 [client/options.go](../client/options.go)。按第 7 节设置默认值和校验规则。将宽限期校验和毫秒取整放入服务端配置流程，移除 `server.WithGracePeriod`、`serverConfig.grace`、`sessionRegistry.grace` 和 `init` 的单独 `grace` 参数。
- [x] **版本与报文**　修改 [secure](../internal/protocol/secure/hello.go)、[控制帧编解码](../internal/protocol/wire/control.go) 和 [DATA 编解码](../internal/protocol/wire/data.go)。移除 `CompressionMask`、`OfferedCompression`、`SelectCompression` 和依赖 OPEN 参数的 `NegotiatedData`。更新[独立向量生成脚本](../internal/protocol/secure/testdata/generate.mjs)，保留 v5 向量用于拒绝旧版本测试。
- [x] **两端握手**　同步 [服务端握手](../server/handshake.go)、[候选连接](../server/candidate.go)、[客户端握手](../client/handshake.go) 和 [恢复校验](../internal/protocol/binding.go)。客户端从 HELLO 取宽限期，移除两端重复保存的压缩选择。保留 SID、令牌、代次和双向游标校验。
- [x] **队列与背压**　精简 [Engine](../internal/protocol/engine.go)、[发送环](../internal/protocol/sendbuf.go)、[接收环](../internal/protocol/recvbuf.go) 和[定时器](../internal/protocol/timer.go)。按发送槽位数计算在途窗口，ACK 后释放已确认槽位。移除 `Budget` 的申请、归还和等待，保留队列通知、ACK 唤醒、写者引用计数和缓冲占用统计。
- [x] **重放历史**　调整[恢复逻辑](../internal/protocol/recovery.go)和发送环。普通断线、离线入队和在线接管使用相同的历史上限，补发重试保留原截止序号和受保护的队列。
- [x] **注册表与统计**　移除 [registry](../server/registry.go) 的全局预算、离线字节计费和超限淘汰。移除 `serverSession` 包装，直接使用[引擎会话句柄](../internal/protocol/session.go)，取消离线发送后的同步检查和存储变化通知，保留状态变化、过期回收与停服排空。按第 4 节更新 [Stats](../server/stats.go)，从引擎快照汇总缓冲占用。
- [x] **调用方**　更新 [echo](../cmd/example/echo/main.go)、[wenetbench](../cmd/wenetbench/main.go)、压测脚本和报告字段。将压测的压缩配置移到服务端，确保报告记录实际压缩方式。同步 [README](../README.md)、[协议设计](design.md) 和[恢复说明](bidirectional-resume.md)。

## 6. 验收清单

- [x] **接口边界**　核对第 7 节的默认值。所有字段拒绝 `-1`，收发槽位和准入字段拒绝 0。验证 `MaxPlain` 的 1 和 65,501 字节边界及越界值，宽限期 0、亚毫秒取整和最大值。
- [x] **握手互通**　覆盖 TCP、WS、WSS、KCP，分别验证明文、加密、关闭压缩和 LZ4。核对 OPEN 与 OPEN_OK 的长度、字段顺序和尾随字节拒绝。双向验证 v5/v6 混用失败。
- [x] **流控**　覆盖单槽队列、奇数槽位、零长度消息、压缩前超限、整批入队失败、ACK 释放槽位和接收暂停恢复。发送槽位取 1、32、64 时，在途上限分别为 1、32、32 条。一个会话队列已满时，其他会话能独立收发。
- [x] **历史上限**　验证 `ReplayMessages` 为 0 时跟随发送槽位数，显式设置 1、等于槽位数以及超过槽位数的行为。两端使用不同槽位数和历史上限，分别验证恰缺 `N` 条能补齐、缺 `N+1` 条返回 `session.CursorMismatch`。覆盖未发消息、离线批量写入和在线接管。
- [x] **断线与重连**　覆盖首次 READY 丢失、候选提交与过期竞争、重试不延长宽限期、参数变化、旧写者退出、重放历史不足和补发期间再次断线。核对 `OnOpen` 次数、回调顺序及停服排空。
- [x] **资源与统计**　把[离线注册表测试](../server/registry_test.go)和[断线风暴测试](../server/memory_test.go)改为检查到期释放、会话计数、缓冲占用和内存峰值。验证离线会话的缓冲仍计入汇总，移出注册表后立即停止计入。用默认配置记录正常运行和队列满载时的吞吐量与内存峰值，另测首次握手连续中断时的占用。

在仓库根目录执行以下检查。

```sh
go vet ./...
go test -race -count=1 ./...
python3 scripts/check_layers.py
gofmt -l .
git diff --check
```

### 本机验证记录

2026-12-17，macOS arm64、Go 1.27.4。`wenetbench` 的应用协议和报告版本改为 4。用 `serve -compression none` 或 `serve -compression lz4` 指定算法，`run` 从服务端快照记录 `config.compression`。需要超过 8 KiB 的载荷时，用 `serve -max-plain` 调整。

用基线提交 `6460588` 编译 v5 工具，与 v6 工具交叉连接。v5 客户端连接 v6 服务端、v6 客户端连接 v5 服务端均在握手时返回 `protocol error`，成功连接数均为 0。

以下三组为本机 TCP 回环短测，每组新启动服务端，使用默认队列和消息大小上限。16 个客户端启用公钥固定，每组持续发流 2 秒。吞吐量按报告的 `delivered_messages_per_s` 取整，包括上行与回显。堆峰值仅为服务端进程采样值。

| 场景 | 每玩家每秒条数 | 单条载荷 | 压缩 | 收齐回显 | 吞吐量（条/秒） | 服务端堆采样峰值（B） |
| --- | ---: | ---: | --- | ---: | ---: | ---: |
| `echo` | 20 | 256 B | 关闭 | 640 / 640 | 624 | 2,836,576 |
| `slow`，64 个接收槽，暂停 1 秒 | 128 | 8 KiB | 关闭 | 4,096 / 4,096 | 4,080 | 9,471,352 |
| `resume`，重复载荷，每 500 ms 断链 | 40 | 2 KiB | LZ4 | 1,280 / 1,280 | 923 | 2,764,712 |

慢消费组 16 个玩家恢复消费时都有积压。重连组主动断链 64 次，服务端成功恢复 64 次。短测用于检查交付和统计，生产容量需按实际流量与会话规模评估。

[内存测试](../server/memory_test.go)在同一测试进程中运行两端，未启用竞态检测。单会话两队列满载时，各持有 524,288 B 载荷。96 个会话同时断线后全部保留，发送缓冲共 12,582,912 B，接收缓冲共 786,432 B。另连续中断 32 次首次握手，32 个会话均未触发 `OnOpen`，堆采样峰值为 3,341,120 B。将回收检查时间推进至截止时间后，离线计数归零，旧令牌失效。

## 7. 默认值与取值范围

`session.DefaultLimits()` 提供前三项。`server.DefaultLimits()` 嵌入这三项并补充其余六项。所有字段均拒绝负值。

| 字段 | 默认值 | 取值范围与含义 |
| --- | ---: | --- |
| `SendMessages` | 64 | 正整数，发送槽位数 |
| `ReceiveMessages` | 64 | 正整数，接收槽位数 |
| `ReplayMessages` | 0 | `0` 跟随 `SendMessages`，默认最多 64 条。正值不得超过 `SendMessages` |
| `MaxPlain` | 8 KiB | 1～65,501 字节，按压缩前、解压后的单条载荷计算 |
| `GracePeriod` | 120 秒 | 0～`math.MaxUint32` 毫秒，`0` 关闭断线恢复 |
| `ConnectionsPerIP` | 128 | 正整数，含握手中的连接 |
| `HandshakesPerIP` | 8 | 正整数，单 IP 并发握手上限 |
| `Handshakes` | 256 | 正整数，所有监听地址共享的并发握手上限 |
| `HandshakeTimeout` | 5 秒 | 正时长，适用于首次连接和重连 |

压缩默认关闭，由 `server.WithCompression` 控制。在途窗口由协议内部计算，默认 32 条。
