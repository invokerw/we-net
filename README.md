# we-net

面向游戏的 Go 长连接库。一个逻辑会话可以跨多次 TCP、WebSocket 或 KCP 连接保留身份、业务上下文和双向收发进度。客户端自动重拨原端点，服务端在原进程中恢复该会话。

实现采用 [设计文档](docs/design.md) 第 4 节的帧格式和第 7 节的会话契约。第 1 至 6 节描述的 csNet 代码和业务服务是设计参考。当前会话协议与旧版 `we-net/11` 不兼容，升级时两端需要一起更新并重新认证。

## 运行回显

使用 Go 1.27.4 或更高版本，在项目根目录运行 [示例](cmd/example/echo/main.go)。示例在同一进程中启动两端，使用本机随机端口，校验并打印回包后退出。

```sh
go run ./cmd/example/echo
go run ./cmd/example/echo -auth -compress -encrypt -message 'hello, we-net'
go run ./cmd/example/echo -endpoint ws://127.0.0.1:0/game
go run ./cmd/example/echo -endpoint kcp://127.0.0.1:0
```

## 建立会话

`server.New` 和 `client.New` 在构造时接收事件处理器。嵌入 `BuiltinHandler` 即可只实现需要的方法。服务端可以监听多个端点，客户端连接一个端点。

```go
type echo struct{ server.BuiltinHandler }

func (echo) OnMessage(ctx context.Context, s session.Session, payload []byte) error {
    return s.Send(ctx, payload)
}
```

```go
srv, err := server.New([]string{"tcp://127.0.0.1:0"}, echo{})
if err != nil { return err }
if err := srv.Start(); err != nil { return err }
defer srv.Shutdown(ctx)

c, err := client.New("tcp://"+srv.ListenAddrs()[0], client.BuiltinHandler{})
if err != nil { return err }
defer c.Close(ctx)
s, err := c.Connect(ctx)
if err != nil { return err }
```

`Start` 等全部端点就绪后返回，任一监听失败会关闭之前的监听器。也可用 `Serve(ctx)` 阻塞运行到取消或停机。并发 `Connect` 共享同一次认证。

### 认证和顶号

默认仅允许空方法的匿名连接，适合本地示例。注册 `server.WithAuthenticator(method, fn)` 后，仅已注册的方法可以登录。客户端用 `client.WithAuth(&pb.SessionAuth{Method: method, Payload: ticket})` 传入凭据。`pb` 是 `github.com/invokerw/we-net/proto` 的导入别名。

认证器接收带有截止时间的 `context.Context` 和完整的 `SessionAuth`。它应校验凭据并返回 `*server.AuthResult`。`UserID` 是可信的非空账号标识，`UserData` 初始化服务端 `s.Context()`，`Response` 初始化客户端 `s.Context()`。业务可以通过 `s.SetContext` 保存自己的绑定。认证器应响应取消，避免拖延停机。

成功应答写出后，服务端才按 `ID()` 和 `UserID()` 登记会话。同账号新登录会踢出旧会话，按顺序执行旧会话的 `OnClose` 和新会话的 `OnOpen`。如果等待期间新登录又被替换或终止，服务端跳过这次登录的整组回调。可用 `srv.GetSession(id)` 和 `srv.GetSessionByUserID(userID)` 查找当前会话。

### 收发与关闭

- `s.Send(ctx, payload)` 发送 `data_type=0` 的 `GameData`。需要区分业务类型时，使用 `s.SendGameData(ctx, msg)` 并实现 `OnGameData(context.Context, session.Session, *pb.GameData) error`。实现该接口后，APP 只交给 `OnGameData`，否则 `OnMessage` 接收内层字节。
- **发送成功表示已进入本地历史。** 每端按序接收，解析和入队成功后才累计确认。写协程优先在 APP 或心跳中捎带 ACK，没有可捎带的包时直接发纯 ACK。业务结果由应用单独确认，跨会话重试需使用业务请求号保证幂等。
- 同一会话的回调串行执行。每次 `OnOpen` 对应一次 `OnClose`。消息回调返回错误会终止会话。`OnClose` 可通过 `errors.As` 读取 `*session.KickoutError`。
- 回调中用 `s.RequestClose()` 请求结束。在回调外使用 `s.WaitClosed(ctx)` 或 `s.Close(ctx)` 等待退出。关闭会取消 I/O，不等待未确认 APP 排空。客户端主动关闭后，服务端仍按临时掉线处理，明确退出游戏需要业务协议。
- `c.Close(ctx)` 永久关闭客户端并取消重连。`srv.Shutdown(ctx)` 停止接入，取消候选握手，结束会话并等待回调退出。应从回调外调用这两个方法。

## 断线恢复

客户端检测到断线后触发 `OnDisconnect` 并退避重拨。离线时两端仍可发送，已接受的消息会追加到历史末尾。`RESUME.last_ack` 报告客户端已接收的下行位置，`RESUME_ACK.server_ack` 报告服务端已接收的上行位置。两端只补各自缺少的完整后缀。新连接独立读写，补发期间也能接收对方的数据。

`OnReconnect` 表示新连接已提交，后续仍可能收到补发消息。原会话保留上下文，不再调用 `OnOpen`。对端仍在线、已有恢复候选或回调队列暂时无法接收 `OnReconnect` 时，客户端在恢复期内重试。令牌失效、会话过期或历史缺失时结束原会话。业务可在 `OnClose` 返回后再次调用 `Connect` 并同步状态。

恢复令牌由本地会话 ID 和随机凭据组成，仅在原实例的当前会话存活时有效。服务端进程重启会丢失历史。多实例部署需要将恢复请求路由回原实例。

## 容量与传输

用 `server.DefaultLimits()` 和 `session.DefaultLimits()` 取得默认值，再分别通过 `server.WithLimits` 和 `client.WithLimits` 传入。两端独立配置队列，服务端在认证响应中下发单包上限、心跳和恢复时间。

| 参数 | 默认值 | 含义 |
| --- | ---: | --- |
| `MaxPlain` | 8 KiB | 序列化后、压缩前的整条 `GameData` 大小 |
| `SendMessages` | 64 条 | 每端每会话最多保留的未确认消息条数，含离线期间入队的消息 |
| `ReceiveMessages` | 64 | 有序回调队列容量，含断线与恢复事件 |
| `HeartbeatInterval` / `HeartbeatTimeout` | 1 秒 / 5 秒 | 客户端请求间隔和两端收包超时 |
| `GracePeriod` | 120 秒 | 从首次断开起的恢复期限，0 禁用恢复 |
| `HandshakeTimeout` / `Handshakes` | 10 秒 / 256 | 服务端单次握手时限和总并发上限 |

发送历史使用固定容量的环形缓冲区，收到累计 ACK 后复用已确认的槽位。缓冲区满时返回 `session.ErrWouldBlock`，保留全部未确认消息。单包超限返回 `session.ErrTooLarge`。两种拒绝都不消耗序号。接收队列满时以 `session.ReceiveQueueFull` 结束会话。

`s.(session.Diagnostics).Stats()` 可查看收发计数、连接代次和最老未确认消息的年龄。`SendBufBytes` 仅统计未确认载荷的总字节数。每个会话单向最多保留 `SendMessages × MaxPlain` 字节的序列化载荷，默认值为 512 KiB。估算实例内存时还需计入环形数组本身，以及仍处在恢复期的离线会话。

[协议定义](proto/message.proto) 使用 16 字节大端帧头和 Protobuf 消息体。编解码器支持最长 65,524 字节的原始载荷。每个 `transport.Link` 记录携带一帧，受 65,535 字节记录上限约束，明文 `MaxPlain` 最多 65,519 字节，开启记录加密后最多 65,503 字节。TCP 和 KCP 记录另有两字节长度前缀，WS 和 WSS 使用二进制消息。

`server.WithCompression(true)` 允许两端对至少 1,024 字节的 APP 尝试 LZ4 块压缩，仅在封装后更小时启用。接收端始终能解压合法的压缩 APP。

认证凭据和恢复令牌需要受保护的链路。公网可使用校验证书的 WSS，通过 `server.WithDriver(ws.NewTLS(ws.WithTLSConfig(cfg)))` 配置服务端证书。可选的记录加密沿用原有换钥流程，双方需配套使用 `server.WithServerKey(privateKey)` 和 `client.WithServerPublicKey(publicKey)`，经可信渠道分发 Ed25519 公钥。默认不启用记录加密。

## 验证

```sh
go vet ./...
go test -race -count=1 ./...
python3 scripts/check_layers.py
```
