# we-net/4 链路握手与恢复

[Go 客户端和服务端](design.md#52-链路握手)只使用 `we-net/4`。下文的网关指接收 `transport.Link` 并持有会话的 `server.Server`。一个网关可监听多个地址，每个客户端仍只重拨自己的原地址。

网关先用一条 `SERVER_HELLO` 下发配置。客户端默认自动适配。配置 `WithServerPublicKey` 后启用严格模式，强制加密并校验网关身份。两条路径随后都用 `OPEN` 报告本地能力，或用 `RESUME` 报告已有会话的收发进度。这样明文路径省去了单独的客户端 Hello，公钥通知也合并到了网关的首条消息里。

## 1. 从连接到第一条业务消息

```mermaid
sequenceDiagram
    participant C as 客户端
    participant S as 网关
    opt 仅 KCP 需要首次写入
        C->>S: START（无凭据、无会话信息）
    end
    S->>C: SERVER_HELLO（版本、加密、压缩、认证、上限、宽限期、可选公钥和签名）
    C->>C: 校验版本和模式，严格模式拒绝明文
    alt 要求 RSA + AES-GCM
        C->>C: 核对已知身份，验签并记住身份公钥，生成 ClientKey
        C->>S: KEY_REQ（RSA-OAEP 加密的 ClientKey）
        S->>S: 解出 ClientKey，生成 ServerKey
        S->>C: KEY_ACK（用 ClientKey 保护的 ServerKey）
        C->>C: 验证 KEY_ACK 并解出 ServerKey
        Note over C,S: 双方派生上下行密钥，从下一条记录起加密
    else 自动模式接受明文
        Note over C,S: 跳过换钥，直接进入会话请求
    end
    opt 网关请求凭据且客户端配置了提供函数
        C->>C: 取本次登录或恢复使用的凭据
    end
    alt 首次登录
        C->>S: OPEN（本端压缩能力、接收上限、凭据）
        S->>C: OPEN_OK（SID、令牌、epoch、选定压缩、接收上限、宽限期）
    else 恢复原会话
        C->>S: RESUME（SID、令牌、收发进度、凭据）
        S->>C: RESUME_OK（新 epoch、收发进度）
        C->>C: 检查本端能否补齐缺失消息
    end
    C->>S: READY（epoch、客户端接收进度与状态、恢复时的上行补发截止序号）
    S->>C: READY_OK（epoch、网关接收进度与状态、恢复时的下行补发截止序号）
    opt 握手期间某端接收状态变化
        Note over C,S: 状态发生变化的一端补发独立 ACK
    end
    opt 恢复已有会话
        Note over C,S: OnReconnect，按各自的截止序号补发 DATA
        par 客户端已发完上行并处理完下行
            C->>S: RESUME_DONE（epoch、下行截止序号）
        and 网关已发完下行并处理完上行
            S->>C: RESUME_DONE（epoch、上行截止序号）
        end
        Note over C,S: 各自收发完 RESUME_DONE 时通知 OnResumeComplete
    end
    Note over C,S: 按流控发送新 DATA
```

TCP 在 `Accept` 后、WS/WSS 在升级完成后即可下发配置。当前 [KCP 驱动](../transport/kcp/kcp.go) 在客户端首次写入后才创建远端连接。v4 的 KCP 客户端在 `Dial` 返回后立即写 `START`，网关在 `Accept` 和接入限额检查后读掉它，再发送 `SERVER_HELLO`。其余传输跳过 `START`。握手记录由协议绑定层处理，`transport.Link` 仅提供有序记录读写。

从网关可以发送配置到客户端收到 `READY_OK`，明文需要一次下行和两次往返，加密多一次换钥往返。KCP 从客户端发 `START` 算起还要加一次上行。按上下行延迟对称估算，握手的网络耗时如下，未计底层建连、认证、计算、排队和重试。首次登录时，如果双方均允许接收，网关写完 `READY_OK`、客户端收到 `READY_OK` 后就能各自发送 DATA。

| 传输 | 明文 | RSA + AES-GCM |
| --- | ---: | ---: |
| TCP、WS、WSS | 2.5 RTT | 3.5 RTT |
| KCP | 3 RTT | 4 RTT |

## 2. 网关下发什么，客户端如何选择

每个握手消息独占一条有序记录。首部为 `0x57 0x4e | version u8 | kind u8`，版本为 4。整数用大端，`bytes16` 由两字节长度和等长字节串组成。以下四种记录仅用于链路建立，均不压缩、不占用 DATA 序号。客户端和网关按当前阶段严格检查类型、长度和取值，拒绝尾随字节。

| 类型 | 发送方 | 含首部长度 | 首部后的字段，按传输顺序 |
| --- | --- | --- | --- |
| `0x01 SERVER_HELLO` | 网关 | 明文 51 B，加密 569 B | `cipher u8, compressionMask u8, requestCredentials u8, maxPlain u32, graceMS u32, serverRandom [32]byte, rsaPublicKey bytes16, [signingPublicKey [32]byte 仅加密], signature bytes16` |
| `0x02 KEY_REQ` | 客户端 | 388 B | `wrappedClientKey [384]byte` |
| `0x03 KEY_ACK` | 网关 | 48 B | `nonce [12]byte, wrappedServerKey [16]byte, tag [16]byte` |
| `0x04 START` | 仅 KCP 客户端 | 576 B | 572 个零字节，使首条请求大于最大配置响应。 |

`START` 的填充只限制首轮协议记录的大小。公网 KCP 仍需在 UDP 层限制未验证来源的回包流量，包括 FEC 和重传。服务端先检查接入额度，在读完整条合法 `START` 后才签名并下发配置。

| 网关字段 | 客户端处理 |
| --- | --- |
| `cipher` | `0` 表示关闭 we-net 层加密，`rsaPublicKey` 和 `signature` 两个长度均为零，省略 `signingPublicKey`。`1` 表示要求 RSA-OAEP + AES-128-GCM，两把公钥和签名均必填。未知或不允许的模式立即失败。 |
| `compressionMask` | 沿用 `none=0x01`、`lz4=0x02` 能力位，必须包含 `none`。网关允许 LZ4 时发 `0x03`。客户端用 `OPEN` 上报自己的 mask，只有双方都允许才选 LZ4。 |
| `requestCredentials` | 仅允许 `0` 和 `1`。`0` 跳过凭据回调。`1` 在链路检查完成后调用已配置的 `WithCredentials`，缺省时交空凭据，由网关的 `Authenticator` 决定是否接受。 |
| `maxPlain`、`graceMS` | 网关接收单条解压后消息的上限及会话离线宽限期，默认 60 KiB、120 s。`OPEN` 另报客户端接收上限。`OPEN_OK` 中网关上限和宽限期必须与通知一致。 |
| `serverRandom`、`rsaPublicKey`、`signingPublicKey`、`signature` | 每条链路独立生成 32 字节随机数。加密模式下用签名把本次配置、随机数和所选 RSA 公钥绑定到网关身份。 |

例如，网关允许 LZ4、最大接收 60 KiB，客户端关闭压缩、最大接收 8 KiB。最终双向均不压缩，上行最多 60 KiB，下行最多 8 KiB。加密开关与压缩和接收上限相互独立。

### 自动模式与严格模式

| 创建客户端 | 明文通知 | 加密通知 |
| --- | --- | --- |
| `client.New(endpoint, handler)` | 默认接受，直接进入会话流程。 | 用通知中的 Ed25519 公钥验签，校验 RSA 公钥。首次成功后将身份公钥保存在当前 `login` 的内存中。 |
| `client.New(endpoint, handler, client.WithServerPublicKey(pub))` | 拒绝，返回 `session.EncryptionMismatch`。 | 必须匹配预置的 Ed25519 身份公钥并通过验签。每次新登录和重连都执行检查。 |

自动模式在发送 `KEY_REQ` 前记住身份公钥。即使 `KEY_ACK` 或 `OPEN_OK` 丢失，同一次登录重拨也拒绝明文和其他身份。网关可以更换用原身份签署的 RSA 公钥。自动模式在逻辑会话终止后释放记住的公钥，业务显式发起下一次登录时再接受新配置。不会将公钥写入磁盘或共享给其他客户端。

**首次连接风险**　自动模式可以检查配置与签名是否一致，无法仅凭首包判断网关是否可信。中间人可以将整个首包替换为自己的签名、公钥和配置，或发送明文通知。明文会暴露玩家凭据、恢复令牌和业务数据。需要验证首次连接时，通过可信渠道分发公钥并启用严格模式，或使用经过验证的 WSS 并信任 TLS 终止点。可选的 `client.WithTrustedWSS()` 要求内置 WSS 驱动和证书验证，严格模式在 WSS 上仍要求协议加密。

## 3. RSA 换钥与 AES-GCM 记录保护

服务端默认关闭协议加密。传入 `server.WithEncryption(true)` 后，`server.New` 为本实例生成一对 Ed25519 身份密钥，只保存在内存中。同一实例的各监听地址和恢复链路共用该身份，轮换 RSA 密钥池不改变身份。新实例会生成新身份。

需要固定身份时，单独传入 `server.WithServerKey(privateKey)` 即可开启加密。与 `WithEncryption(true)` 同时使用时始终采用传入的私钥，与 `WithEncryption(false)` 同时使用时 `server.New` 返回错误。严格模式客户端通过可信渠道预置对应的 Ed25519 公钥。即使复用同一把身份私钥，服务端重启后仍需重新登录。

### 从公钥通知到双向密钥

1. **启动。** 启用加密后，`server.New` 按 `server.WithRSAKeyPoolSize(n)` 生成 n 对 RSA-3072 密钥（默认 1 对），公钥指数 65537，私钥仅存于进程内存。池大小须为正。每次接入用安全随机源选一对，当前握手持有该私钥直到换钥结束。调用 `srv.RotateRSAKeys()` 轮换密钥池，旧密钥仅供已经选中它的握手使用。
2. **公钥通知。** `SERVER_HELLO` 兼作 `KeyExchangePubNtf`。RSA 公钥编码为 422 B 的 PKIX `SubjectPublicKeyInfo` DER。紧随其后是 32 B 原始 Ed25519 身份公钥。网关用对应私钥签署 `"we-net/4 hello" || H[0:503]`，包括首部和两把公钥，不含签名长度和签名。客户端按当前模式核对身份公钥后检查 64 B 签名，随后检查 DER 类型、模长和指数。签名密钥独立于启动时生成的 RSA 密钥池。
3. **KEY_REQ。** 客户端生成 16 字节随机 `ClientKey`。用选定公钥执行 RSAES-OAEP，哈希和 MGF1 均用 SHA-256，标签为 `SHA256(H)`。`H` 是完整的 `SERVER_HELLO` 记录，包含签名。请求只携带密文。网关用本连接选定的私钥和同一标签解密，仅接受一次、恰好 16 字节的结果。
4. **KEY_ACK。** 网关生成 16 字节随机 `ServerKey` 和 12 字节随机 nonce，用 `ClientKey` 对 `ServerKey` 做一次 AES-128-GCM 加密，附加认证数据为 `SHA256(H || Q) || KEY_ACK 首部`。`Q` 是完整 `KEY_REQ`。外层首部和 nonce 可见，`ServerKey` 始终以密文和 16 字节标签传输。客户端验证标签成功后才使用 `ServerKey`。`ClientKey` 随即退出使用。
5. **切换。** 网关写完 `KEY_ACK` 后只接收加密记录。客户端验证它后发送首条加密的 `OPEN` 或 `RESUME`。网关验证并解密这条记录后才认证玩家、创建会话或尝试接管旧会话。换钥期间不发送凭据、SID、恢复令牌或业务消息。

所有随机值均来自加密安全随机源。`||` 表示按顺序拼接原始字节，字符串是无终止符的 ASCII。参与哈希的记录均包含四字节握手首部，排除 TCP/KCP 长度前缀、WebSocket 封装和 `START`。算法定义见 RFC 8017 §7.1、RFC 8032 §5.1、RFC 5869 和 RFC 5116 §5.1。

### 每条记录如何加密

`ServerKey` 是本条物理链路的主密钥。双方从它派生不同的上行、下行 AES 密钥。每个方向维护独立的 64 位记录计数器 `i`，从 0 开始，首条 `OPEN` 或 `RESUME` 及其响应分别使用各自方向的 0。控制帧和 DATA 共用该方向的计数器。

```text
T       = SHA256(H || Q || 完整 KEY_ACK)
dir     = 1（客户端到网关）或 2（网关到客户端）
epochK  = floor(i / 2^20)
key     = HKDF-SHA256(ikm=ServerKey, salt=T,
                      info="we-net/4 traffic" || BE32(dir) || BE64(epochK), L=16)
nonce   = BE32(dir) || BE64(i)
record  = AES-128-GCM.Seal(key, nonce, 完整会话帧, AAD=T || nonce)
```

`BE32`、`BE64` 为固定宽度大端编码。每个方向每 2²⁰ 条记录更换一次派生密钥，双方按计数器本地计算并缓存当前密钥。这个分段与会话的 `epoch` 无关。计数器在换派生密钥时继续递增，禁止回绕。重新建链后换一套随机数和密钥，计数器才从 0 开始。

加密前仅对协商过 LZ4 的 DATA 按[现有压缩规则](design.md#53-压缩)处理，再加上 18 B 帧头。整帧加密后只增加 16 B 标签，nonce 由两端计算，单条 `maxPlain` 上限仍为 65,501 B。接收端先验标签，再解码、解压、更新 ACK 或交付载荷。不能用 DATA 的 `seq` 作 nonce，控制帧的 `seq` 均为 0，补发也会重复原序号。

**安全边界。** 共享池内的 RSA 私钥一旦泄露，持有对应握手和后续流量记录的人可以恢复这些连接的密钥。仅在内存保存并轮换密钥可缩短暴露窗口，无法提供逐连接的前向保密。生产部署前建议独立审查该组合及其密钥使用限额。

## 4. 会话建立、恢复和异常

链路准备好后复用[现有会话帧](design.md#51-帧格式)。明文路径的第一条客户端会话帧直接是 `OPEN` 或 `RESUME`。加密路径使用完全相同的帧内容和顺序，从该帧开始保护两个方向的所有记录，包括 `REJECT`、`ACK`、`PING`、`PONG` 和 `CLOSE`。

- **首次登录。** 网关认证并协商压缩，`OPEN_OK` 下发 SID、恢复令牌和初始 `epoch=1`。客户端核对参数并保存会话，再发 `READY`。网关校验后提交绑定，首个出站帧为 `READY_OK`。客户端收到匹配的确认后激活。每个逻辑会话只调用一次 `OnOpen`。
- **初始流控。** 首次登录和恢复时，`READY`、`READY_OK` 的公共帧头用 `ack` 报告连续接收入队的序号，用 `flags` 报告接收状态。`0` 允许对端发送 DATA，`Paused`（`0x04`）要求对端暂停 DATA，其他标志非法。握手帧长度仍为首次 26 B、恢复 34 B（加密前）。流控状态未变时，每条链路省去两帧独立 ACK。如果发出 `READY(Paused)` 后、收到 `READY_OK` 前队列已恢复可用，客户端提交后立即用独立 ACK 放行。网关同样核对生成 `READY_OK` 时的状态，必要时在写完 `READY_OK` 后通知变更。
- **重新连接。** 重新接收 `SERVER_HELLO`，加密链路先核对同一个 Ed25519 身份，随后重新换钥。两端按 SID 保存协议版本、加密模式、是否依赖外层 TLS 及认证要求。客户端在取凭据或提交令牌前检查它们，网关查到 SID 后也要复核。任一项变化都不得沿用旧令牌。压缩算法、双向上限和原宽限期固定，网关必须仍能满足它们。新增 LZ4 支持不会使已选 `none` 的会话切换编码。
- **双向续传。** 按[双向续传握手](design.md#72-双向续传握手)验证身份、令牌、`rx`、`txAck`、`txTried` 和两端历史。恢复时 `epoch > 1`，`READY`、`READY_OK` 均在 `epoch` 后追加一个大端 `u64 replayEnd`，声明本方向预留的最后一个序号。首次登录的 `epoch=1` 仍只带 `epoch`。恢复原会话时通知 `OnReconnect`，保留业务上下文。各方向按对端握手通告的流控状态，从对端 `rx+1` 补发到自己的 `replayEnd`。暂停的方向等独立 ACK 放行。补发复用原帧体和序号，按当前 ACK 重建帧头，用新链路密钥重新加密。
- **双向处理完成。** 各自发完补发区间，且对端截止序号以内的 `OnMessage` 全部成功返回后，发送一次 `0x14 RESUME_DONE`，帧体为 `epoch:u64`，头部 `ack` 等于对端的 `replayEnd`。只有本端写成功且收到匹配的对端确认，才通知 `OnResumeComplete` 并允许新 DATA 上链。两端均无缺包也要确认。补发期间可以入队新的消息，控制帧照常收发。普通 ACK 只报告入队进度。
- **中途断线。** 尚未取得 `OPEN_OK` 时重试 `OPEN`。取得后即使丢失 `READY_OK` 也走 `RESUME`。换钥失败不得推进水位或关闭已有活动连接。从 `START` 或 `SERVER_HELLO` 到 `READY_OK` 共用现有握手超时，默认 5 s，认证仍受其中的 2 s 上限约束。重试沿用原离线截止时间。

| 失败位置 | 处理 |
| --- | --- |
| 版本、握手记录类型或长度非法 | 关闭候选链路。本地报 `ProtocolError`，不猜测其他协议。 |
| 模式不允许、身份公钥不匹配、签名或 `KEY_ACK` 校验失败 | 客户端报 `EncryptionMismatch`，停止本轮登录或恢复，跳过凭据回调。 |
| RSA 解密失败、标签或密钥长度错误 | 网关统一关闭候选链路，不返回分项解密错误。对端只看到 EOF 时沿用网络错误退避，不切换模式。 |
| 玩家身份或令牌不符、会话消失、历史缺失 | 通过已选通道报告 `AuthDenied`、`SessionGone` 或 `CursorMismatch`。任一端历史不足时双方均不补发。 |
| 活动记录的 GCM 标签校验失败、写入结果不确定或计数器将耗尽 | 关闭物理链路，保留上一次有效提交的进度，重新建链换钥。绝不在旧密钥下重用计数器。 |

其余 `Busy`、`Incompatible`、`Shutdown` 按[原有重试规则](design.md#73-拒绝关闭与客户端动作)处理。日志和诊断不得包含私钥、会话密钥、凭据、令牌或原始认证帧。

## 5. 接入与验收

两端需要配套发布，升级后新建会话。`we-net/3` 会等待初始独立 ACK，并拒绝携带 `Paused` 的 READY 和 READY_OK。`we-net/4` 在链路握手阶段检查版本，不自动回退。可运行 `go test -count=1 ./...` 和 `go test -race -count=1 ./...` 验证。

[跨语言向量](../internal/protocol/secure/testdata/handshake-v4.json)由 [Node.js 脚本](../internal/protocol/secure/testdata/generate.mjs)生成。二进制字段为十六进制，`up` 和 `down` 依次给出计数器 0、1、2²⁰−1、2²⁰ 的密文。`testPrivateKey` 是公开的测试专用 PKCS#8 私钥，禁止用于部署。

| 改动位置 | 验收要点 |
| --- | --- |
| `internal/protocol/secure` 与 `binding.go` | 固定向量验证签名、OAEP 标签、GCM、两个方向的密钥和第 2²⁰ 条记录前后。验证签名篡改、重连更换身份、重放旧请求和修改标签时的拒绝行为。 |
| `client/handshake.go`、`server/handshake.go` | 明文只下发一次配置，首个会话请求直接携带本地信息。加密时只有 `KEY_REQ`、`KEY_ACK` 增加一次往返。匿名跳过凭据回调，要求加密时在验签和换钥完成前不取凭据、不发令牌。 |
| `server/candidate.go`、`client/handshake.go`、`internal/protocol/recovery.go` | 首次登录及恢复均检查保护模式。验证换钥途中断开、`READY_OK` 丢失、挂起时追加消息、历史不足、恢复后续发和旧链路迟到事件。 |
| TCP、WS、WSS、KCP | 每种传输覆盖明文与加密、启用与关闭认证、LZ4 交集与拒绝压缩。验证 KCP 无首包互等，首轮下发受限，重拨仍使用原端点。 |
