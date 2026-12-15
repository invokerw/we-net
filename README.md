# we-net

we-net 是面向多人游戏的 Go 长连接网络库，提供客户端和服务端，支持 TCP、WebSocket（WS/WSS）和 KCP。每个玩家通过自己的 `session.Session` 收发操作指令、战斗事件和状态更新。游戏自行定义消息 ID 和载荷格式。

每个 `Client` 只连接一个端点。玩家掉线后，客户端自动重拨原地址。重拨回到同一个服务进程、服务端仍保留会话且两端缓存都能补齐时，游戏逻辑沿用原来的会话对象。双方从对端最后连续接收的下一包开始补发。**等两端都处理完补发消息，再发送新消息。** 会话过期、缓存不足或进程重启后，由游戏重新登录并同步状态。

**当前协议为 `we-net/5`**。客户端与服务端需要配套升级并建立新会话。玩家认证由游戏协议处理，旧版 Go 接口与报文的变化见[迁移指南](docs/handshake-v5.md)。

## 快速体验

使用 Go 1.27.4 或更高版本，在仓库根目录运行回显示例。它在同一进程中启动服务端和客户端，默认通过 `tcp://127.0.0.1:7111` 连接。客户端发送一条消息，逐字节校验回包，打印回显后退出。[示例源码](cmd/example/echo/main.go)

```sh
go run ./cmd/example/echo
```

默认跳过应用登录，明文传输，关闭压缩，输出 `hello, we-net`。`-auth` 让客户端先用 DATA 发送示例登录消息，收到成功应答后再发送待回显的内容。固定口令只用于本地演示。`-encrypt` 只配置服务端，示例客户端自动跟随。`-auth`、`-compress`、`-encrypt` 可以单独使用，也可以组合，例如 `go run ./cmd/example/echo -auth -compress -encrypt`。可用 `-message` 指定消息内容，用 `-endpoint` 指定两端使用的地址。

## 接入游戏

Go 模块路径为 `github.com/invokerw/we-net`。`server.New` 接受一个或多个监听地址，`client.New` 接受一个地址字符串。两端都需要事件处理器。业务类型可以嵌入对应的 `BuiltinHandler`，只实现关心的方法。下面的服务端回显收到的消息，客户端使用默认处理器。

```go
type echoHandler struct{ server.BuiltinHandler }

func (echoHandler) OnMessage(ctx context.Context, s session.Session, payload []byte) error {
    return s.Send(ctx, payload)
}
```

```go
listen := []string{"tcp://127.0.0.1:7111", "ws://127.0.0.1:7112/game"}
srv, err := server.New(listen, echoHandler{})
if err != nil {
    return err
}
c, err := client.New("tcp://127.0.0.1:7111", client.BuiltinHandler{})
```

调用 `srv.Serve(ctx)` 接受连接，调用 `c.Connect(ctx)` 取得会话。并发调用 `Connect` 共享一次会话建立过程。上例中的客户端始终重拨 TCP 地址。要切换到 WebSocket，由业务用新地址创建 `Client`，重新登录并同步状态。

### 应用登录

`Connect` 成功表示逻辑会话已建立。两端统一实现 `OnOpen(ctx context.Context, s session.Session)`，每个逻辑会话只调用一次。

1. 服务端在 `OnOpen` 中用 `s.SetContext` 初始化未登录状态并启动登录计时。所有玩家共享一个 handler，状态按会话隔离。
2. 客户端在 `OnOpen` 发送登录消息后立即返回。请在 `OnMessage` 处理登录结果，等待结果时暂停普通请求。
3. 服务端在 `OnMessage` 中校验登录信息。通过后保存玩家对象并开放业务收发，失败或超时则关闭会话。`OnClose` 释放相关资源。

恢复保留 `s.Context()` 和待处理的消息。会话层检查恢复令牌，应用仍需管理账号授权期限。撤销权限时及时结束关联会话，`OnReconnect` 无法阻止已排队消息的重放。

### 压缩和加密

两项服务端选项可以独立启用。[服务端选项](server/options.go) · [客户端选项](client/options.go)

| 功能 | 服务端启用方式 | 客户端行为 |
| --- | --- | --- |
| DATA 压缩 | `server.WithCompression(true)` | 自动协商 LZ4。`client.WithCompression(false)` 可要求双向都使用未压缩 DATA。 |
| RSA 换钥与 AES-GCM | `server.WithEncryption(true)` | 默认根据 `SERVER_HELLO` 自动换钥。传入 `client.WithServerPublicKey(publicKey)` 可启用严格模式，强制加密并校验网关身份。 |

**服务端开启加密**只需 `server.New(listen, handler, server.WithEncryption(true))`。每个实例自动生成一对仅存于内存的 Ed25519 身份密钥，所有监听地址和重连共用这对密钥。重启后身份会改变。

**固定服务端身份**时，单独传入 `server.WithServerKey(privateKey)` 即可开启加密。每次启动时传入同一把 Ed25519 私钥即可保持身份，进程重启后玩家仍需重新登录。

**自动模式**直接调用 `client.New(endpoint, handler)`。服务端未启用加密时，客户端直接发送会话请求。服务端启用加密时，客户端检查首包签名并记住本次会话的 Ed25519 公钥。断线后使用新的链路密钥，沿用原会话和消息序号。网关轮换 RSA 密钥不影响恢复。如果网关身份公钥或加密模式改变，客户端在提交恢复令牌前以 `session.EncryptionMismatch` 结束旧会话。应用重新调用 `Connect` 建立新会话时，客户端会重新读取服务端配置。

**严格模式**使用 `client.New(endpoint, handler, client.WithServerPublicKey(publicKey))`。`publicKey` 是通过可信渠道取得的网关 Ed25519 身份公钥。每次建链和重连都要求加密、身份匹配且签名有效，包括 WSS 连接。

**首次连接的安全边界**　自动模式直接信任首次收到的配置。在 TCP、WS 或 KCP 上，中间人可能替换整个首包，诱导客户端接受伪造的公钥或明文模式。明文会暴露登录载荷、恢复令牌和其他业务消息。公网可使用严格模式，或使用验证证书和主机名且信任 TLS 终止点的 WSS。`WithTrustedWSS()` 可额外要求内置 WSS 驱动开启证书验证。

服务端在开启加密时默认生成一对仅存于内存的 RSA-3072 密钥，可用 `server.WithRSAKeyPoolSize(n)` 调整数量，用 `srv.RotateRSAKeys()` 轮换。RSA 换钥不提供逐连接前向保密。[握手与恢复时序](docs/handshake-v5.md)

### 会话事件与收发

- 玩家输入或技能释放可以在生成后立即调用 `Send`。同一逻辑帧内，发给同一玩家的多条更新都已就绪时，可通过可选接口 `session.BatchSender` 调用 `SendBatch` 整批入队。
- `OnOpen` 在每个逻辑会话开始时调用一次。`OnMessage` 按发送顺序收到完整、已解压的 `[]byte`，业务可以保留或修改它。
- 断线时两端各自调用 `OnDisconnect(s, cause)`，同一段离线期只通知一次。新链路建立后调用 `OnReconnect(s)`，双方处理完补发消息后调用 `OnResumeComplete(s)`。正常关闭或最终恢复失败时调用 `OnClose(s, cause)`。
- 临时网络故障、`Busy` 和 `Incompatible` 会触发退避重试。收到明确的 `Shutdown` 时停止重试。首次建连通过 `Connect` 返回原因，已交付的会话通过 `OnClose` 通知业务。会话结束后可在原客户端上再次 `Connect`，调用过 `Client.Close` 的客户端则已永久关闭。
- `Send(ctx, payload)` 成功表示本地已入队。发送最后一条消息后可以直接调用 `Close(ctx)`，它等待对端确认已入队。若等待超时，返回 `ctx.Err()` 并结束会话。技能是否命中等业务结果由游戏另发消息返回。
- 客户端和服务端的 `WithLimits` 均可设置 `ReplayMessages`。默认配置每方向保留最近 16 个已编号的发送包，含已确认的包。编号超过容量会淘汰最老的包。收到跳号 DATA 时立即关闭物理链路，保留会话进度。恢复检查发现历史不足时，双方都不补发，客户端以 `CursorMismatch` 结束旧会话。
- 收发队列都有容量上限。发送缓冲已满时，`Send` 通常等待空间或上下文取消，`TrySend` 立即返回 `session.ErrWouldBlock`。补发期间的例外见下文。`session.Diagnostics` 提供单个会话的只读统计。[会话接口](session/session.go) · [诊断字段](session/stats.go)

### 断线后何时恢复玩家操作

客户端和服务端使用同一套回调。建议在 `OnDisconnect` 时暂停玩家操作，在 `OnReconnect` 时继续显示同步进度，在 `OnResumeComplete` 时恢复操作。首次建立会话只调用 `OnOpen`。补发期间再次掉线，本端未完成的那一轮不会收到完成通知。

| 时机 | 收发行为 |
| --- | --- |
| `OnReconnect`，进入 `session.StateRecovering` | 两端已经固定补发的截止序号。`Send`、`TrySend`、`SendBatch` 可追加消息，写协程只发送截止序号以内的 DATA 和控制帧。 |
| `OnMessage` 处理补发消息 | 允许将回复入队。两端都要等截止序号以内的 `OnMessage` 成功返回，包括掉线前已经入队的消息。若回调另起异步任务，网络库只能观察到回调返回。 |
| `OnResumeComplete`，回到 `session.StateActive` | 两端已交换 `RESUME_DONE`，写协程可按序发送积压的新消息。即使双方都没有缺包，也会完成这次确认。 |

补发截止序号固定后，若握手或补发中途再次断线，发送队列保留尚未确认的消息。即使排队的新消息多于 `ReplayMessages`，也不会挤掉正在补发的消息。队列仍受发送条数、字节配额和服务端离线会话限制。`Recovering` 时或再次断线且队列仍受保护时，空间不足会让 `Send` 和 `SendBatch` 立即返回 `session.ErrWouldBlock`，整批都没有入队。需要稍后重试的消息请由业务暂存。

掉线和恢复通知按顺序交付，可以与 `OnMessage` 并发。写协程无需等待 `OnResumeComplete` 回调返回。**请勿在补发的 `OnMessage` 中等待新回复的 ACK、对端业务响应或完成通知**，这些都依赖回调先返回。

要排空回复再关闭，建议在 `OnResumeComplete` 中用带超时的上下文调用 `Close`。补发回调内用回调上下文关闭时，若还有待确认消息，`Session.Close` 和 `Client.Close` 会停止接受新消息，返回 `session.ErrWouldBlock`，并在原上下文有效期间继续在后台排空。还有补发消息待处理时，使用 `context.Background()` 等无截止时间的上下文关闭也采用这一规则。请在回调内处理这个错误并返回 `nil`。直接从 `OnMessage` 返回错误会终止会话，取消关闭用的上下文也会中断排空。

首次连接和断线恢复都通过 `READY` 和 `READY_OK` 交换接收进度和流控状态。双方允许接收时，可以直接发送 DATA，每条链路省去两帧初始 ACK。恢复时仍需先完成双向补发并交换 `RESUME_DONE`，才能发送新消息。

## 文档与实测

协议设计文档包含握手流程、帧格式、断线续传时序和部署边界。[协议设计](docs/design.md) · [双向恢复验收命令与实测数据](docs/bidirectional-resume.md)

仓库自带 `wenetbench`，可模拟玩家回显、服务端推送、断线恢复和慢消费。在旧版协议的 1,000 名玩家 TCP 回环实验中，常规回显和慢消费两组各自按序收齐了 120 万条上行消息及同量回显。[千人压测与复现命令](docs/m4-release.md) · [Linux 弱网恢复](docs/linux-netem.md)

小包发送的系统调用数和回显 p99、不同载荷的分配开销，以及断线后保留会话的内存占用，分别有独立的测量记录。[单条与批量发送](docs/linux-send-batch.md) · [消息分配开销](docs/m2-baseline.md) · [挂起会话内存](docs/m3-detached-memory.md)
