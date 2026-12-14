# we-net

we-net 是面向多人游戏的 Go 长连接网络库，提供客户端和服务端，支持 TCP、WebSocket（WS/WSS）和 KCP。每个玩家通过自己的 `session.Session` 收发操作指令、战斗事件和状态更新。游戏自行定义消息 ID 和载荷格式。

每个 `Client` 只连接一个端点。玩家掉线后，客户端自动重拨原地址。重拨回到同一个服务进程、服务端仍保留会话且两端缓存都能补齐时，游戏逻辑沿用原来的会话对象。客户端报告最后连续接收的下行序号，服务端报告最后连续接收的上行序号。双方分别从对端报告的下一包开始补发，然后发送新消息。会话过期、缓存不足或进程重启后，由游戏重新登录并同步状态。

## 快速体验

使用 Go 1.27.4 或更高版本，在仓库根目录运行回显示例。它在同一进程中启动服务端和客户端，默认通过 `tcp://127.0.0.1:7111` 连接。客户端发送一条消息，逐字节校验回包，打印回显后退出。[示例源码](cmd/example/echo/main.go)

```sh
go run ./cmd/example/echo
```

默认匿名连接，明文传输，关闭压缩，输出 `hello, we-net`。`-encrypt` 只配置服务端，示例客户端自动跟随。`-auth`、`-compress`、`-encrypt` 可以单独使用，也可以组合，例如 `go run ./cmd/example/echo -auth -compress -encrypt`。可用 `-message` 指定消息内容，用 `-endpoint` 指定两端使用的地址。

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

调用 `srv.Serve(ctx)` 接受连接，调用 `c.Connect(ctx)` 取得会话。并发调用 `Connect` 共享一次登录。上例中的客户端始终重拨 TCP 地址。要切换到 WebSocket，由业务用新地址创建 `Client`，重新登录并同步状态。

三项服务端选项可以独立启用。[服务端选项](server/options.go) · [客户端选项](client/options.go)

| 功能 | 服务端启用方式 | 客户端行为 |
| --- | --- | --- |
| 玩家认证 | `server.WithAuthenticator(authenticate)` | 配置 `client.WithCredentials(fn)` 后，首次连接和恢复时按服务端请求取凭据。省略时由校验函数决定是否接受空凭据。拒绝时返回 `session.AuthDenied`。匿名连接跳过客户端凭据回调，服务端 `OnOpen` 收到 `server.Principal{}`。 |
| DATA 压缩 | `server.WithCompression(true)` | 自动协商 LZ4。`client.WithCompression(false)` 可要求双向都使用未压缩 DATA。 |
| RSA 换钥与 AES-GCM | `server.WithEncryption(true)` | 默认根据 `SERVER_HELLO` 自动换钥。传入 `client.WithServerPublicKey(publicKey)` 可启用严格模式，强制加密并校验网关身份。 |

**服务端开启加密**只需 `server.New(listen, handler, server.WithEncryption(true))`。每个实例自动生成一对仅存于内存的 Ed25519 身份密钥，所有监听地址和重连共用这对密钥。重启后身份会改变。

**固定服务端身份**时，单独传入 `server.WithServerKey(privateKey)` 即可开启加密。每次启动时传入同一把 Ed25519 私钥即可保持身份，进程重启后玩家仍需重新登录。

**自动模式**直接调用 `client.New(endpoint, handler)`。服务端未启用加密时，客户端直接登录。服务端启用加密时，客户端检查首包签名并记住本次登录的 Ed25519 公钥。断线后使用新的链路密钥，沿用原会话和消息序号。网关轮换 RSA 密钥不影响恢复。如果网关身份公钥或加密模式改变，客户端在提交恢复令牌前以 `session.EncryptionMismatch` 结束旧会话。应用重新调用 `Connect` 发起新登录时，客户端会重新读取服务端配置。

**严格模式**使用 `client.New(endpoint, handler, client.WithServerPublicKey(publicKey))`。`publicKey` 是通过可信渠道取得的网关 Ed25519 身份公钥。每次登录和重连都要求加密、身份匹配且签名有效，包括 WSS 连接。

**首次连接的安全边界**　自动模式直接信任首次收到的配置。在 TCP、WS 或 KCP 上，中间人可能替换整个首包，诱导客户端接受伪造的公钥或明文模式。明文会暴露凭据、恢复令牌和业务消息。公网可使用严格模式，或使用验证证书和主机名且信任 TLS 终止点的 WSS。`WithTrustedWSS()` 可额外要求内置 WSS 驱动开启证书验证。

服务端在开启加密时默认生成一对仅存于内存的 RSA-3072 密钥，可用 `server.WithRSAKeyPoolSize(n)` 调整数量，用 `srv.RotateRSAKeys()` 轮换。RSA 换钥不提供逐连接前向保密。[握手与恢复时序](docs/handshake-v3.md)

服务端所有玩家共享一个 handler。可以在 `OnOpen(ctx, s, principal)` 中调用 `s.SetContext(player)` 保存玩家对象，在 `OnMessage` 或 `OnClose` 中用 `s.Context()` 取回。这个值随逻辑会话跨链路恢复。客户端的 `OnOpen(ctx, s)` 同样可以设置本端的会话数据。

- 玩家输入或技能释放可以在生成后立即调用 `Send`。同一逻辑帧内，发给同一玩家的多条更新都已就绪时，可通过可选接口 `session.BatchSender` 调用 `SendBatch` 整批入队。
- `OnOpen` 在每个逻辑会话开始时调用一次。`OnMessage` 按发送顺序收到完整、已解压的 `[]byte`，业务可以保留或修改它。
- 已建立的链路掉线时，两端各自在检测到中断后调用 `OnDisconnect(s, cause)`。同一次掉线期间，无论重试多少次，都只通知一次。原会话成功恢复时调用 `OnReconnect(s)`，正常关闭或最终恢复失败时调用 `OnClose(s, cause)`。掉线和恢复通知按序交付，可以与 `OnMessage` 并发执行。
- 临时网络故障、`Busy` 和 `Incompatible` 会触发退避重试。收到明确的 `Shutdown` 时停止重试。首次登录通过 `Connect` 返回原因，已交付的会话通过 `OnClose` 通知业务。会话结束后可在原客户端上再次 `Connect`，调用过 `Client.Close` 的客户端则已永久关闭。
- `Send(ctx, payload)` 成功表示本地已入队。发送最后一条消息后可以直接调用 `Close(ctx)`，它等待对端确认已入队。若等待超时，返回 `ctx.Err()` 并结束会话。技能是否命中等业务结果由游戏另发消息返回。
- 客户端和服务端的 `WithLimits` 均可设置 `ReplayMessages`。默认配置每方向保留最近 16 个已编号的发送包，含已确认的包。编号超过容量会淘汰最老的包。收到跳号 DATA 时立即关闭物理链路，保留会话进度。恢复检查发现历史不足时，双方都不补发，客户端以 `CursorMismatch` 结束旧会话。
- 收发队列都有容量上限。发送缓冲已满时，`Send` 等待空间或上下文取消，`TrySend` 可立即返回 `ErrWouldBlock`。`session.Diagnostics` 提供单个会话的只读统计。[会话接口](session/session.go) · [诊断字段](session/stats.go)

当前只支持 `we-net/3`。客户端和服务端需要配套发布，升级后重新建立会话。

## 文档与实测

协议设计文档包含握手流程、帧格式、断线续传时序和部署边界。[协议设计](docs/design.md) · [双向恢复验收命令与实测数据](docs/bidirectional-resume.md)

仓库自带 `wenetbench`，可模拟玩家回显、服务端推送、断线恢复和慢消费。在旧版协议的 1,000 名玩家 TCP 回环实验中，常规回显和慢消费两组各自按序收齐了 120 万条上行消息及同量回显。[千人压测与复现命令](docs/m4-release.md) · [Linux 弱网恢复](docs/linux-netem.md)

小包发送的系统调用数和回显 p99、不同载荷的分配开销，以及断线后保留会话的内存占用，分别有独立的测量记录。[单条与批量发送](docs/linux-send-batch.md) · [消息分配开销](docs/m2-baseline.md) · [挂起会话内存](docs/m3-detached-memory.md)
