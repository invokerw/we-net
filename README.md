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

成功应答写出后，服务端才按 `ID()` 和 `UserID()` 登记会话。同账号新登录会踢出旧会话，按顺序执行旧会话的 `OnClose` 和新会话的 `OnOpen`。如果等待期间新登录又被替换或终止，服务端跳过这次登录的整组回调。可用 `srv.GetSession(id)` 和 `srv.GetSessionByUserID(userID)` 查找当前会话。`srv.Stats()` 可查看会话总数、在线数 `Connected` 和等待恢复数 `Disconnected`。

### 收发与关闭

- `s.Send(ctx, payload)` 发送 `data_type=0` 的 `GameData`。需要区分业务类型时，使用 `s.SendGameData(ctx, msg)` 并实现 `OnGameData(context.Context, session.Session, *pb.GameData) error`。实现该接口后，APP 只交给 `OnGameData`，否则 `OnMessage` 接收内层字节。
- **发送成功表示消息已入队并写入本地恢复历史。** 读协程按序接管通过校验的消息，随后在锁外调用业务处理器。ACK 只用于维护断线恢复历史，随 APP 或心跳捎带。两端都能处理收到的纯 ACK，但不会主动发送。业务结果由应用单独确认。
- `Send` 和 `SendGameData` 只有在发送队列 `sendCh` 已满时才返回 `session.ErrWouldBlock`。这次发送不消耗序号，也不改变恢复历史，业务可以稍后重试。消息回调中应避免阻塞等待容量，直接把错误返回给读协程会终止会话。
- **同一会话的回调由读协程串行执行。** 回调返回后才读取下一帧。耗时处理会延迟后续消息和心跳，可能导致断线。需要耗时操作时，业务层可以自行安排有序处理。每次 `OnOpen` 对应一次 `OnClose`。消息回调返回错误会终止会话。`OnClose` 可通过 `errors.As` 读取 `*session.KickoutError`。
- 回调中用 `s.RequestClose()` 请求结束。在回调外使用 `s.WaitClosed(ctx)` 或 `s.Close(ctx)` 等待退出。关闭会立即取消 I/O 并丢弃待发包，需要写完的消息应在关闭前排空。客户端主动关闭后，服务端仍按临时掉线处理，明确退出游戏需要业务协议。
- `c.Close(ctx)` 永久关闭客户端并取消重连。`srv.Shutdown(ctx)` 停止接入，取消候选握手，结束会话并等待回调退出。应从回调外调用这两个方法。

## 断线恢复

客户端检测到断线后触发 `OnDisconnect` 并退避重拨。离线时两端仍可发送。`RESUME.last_ack` 报告客户端已接收的下行位置，`RESUME_ACK.server_ack` 报告服务端已接收的上行位置。

**断线恢复尽力补发，能否接续取决于双方还保留哪些消息。** `sendBuffer` 是环形历史，满时自动淘汰最旧的包，已排队的包仍会正常写出。例如历史只剩 5、6、7，对端已收到 4 就能补发这三条。若只收到 3，第 4 条已缺失，本次恢复返回 `session.CursorMismatch`，业务需要重新登录并同步状态。

握手交换进度后，两端各自在候选连接上按原序号同步补发。**本端全部写完才切换连接并开始读包。** 如果双向积压都超过传输缓冲区，两端可能互相等待。写入或握手超时会中止本次恢复，原会话在恢复期限内保留未确认历史，供下次重试。

`OnReconnect` 表示新连接已提交，后续仍可能收到补发消息。原会话保留上下文，不再调用 `OnOpen`。若旧回调尚未结束，新连接可以补发，但读协程会等旧回调返回，再依次执行 `OnDisconnect`、`OnReconnect` 并开始读取新连接。对端仍在线、已有恢复候选或上次恢复的连接尚待交接时，客户端在恢复期内重试。令牌失效、会话过期或历史缺失时结束原会话。业务可在 `OnClose` 返回后再次调用 `Connect` 并同步状态。

恢复令牌由本地会话 ID 和随机凭据组成，仅在原实例的当前会话存活时有效。服务端进程重启会丢失历史。多实例部署需要将恢复请求路由回原实例。

## 容量与传输

用 `server.DefaultLimits()` 和 `session.DefaultLimits()` 取得默认值，再分别通过 `server.WithLimits` 和 `client.WithLimits` 传入。两端独立配置发送历史容量，服务端在认证响应中下发单包上限、心跳和恢复时间。

| 参数 | 默认值 | 含义 |
| --- | ---: | --- |
| `MaxPlain` | 8 KiB | 序列化后、压缩前的整条 `GameData` 大小 |
| `SendMessages` | 1,000 条 | 每端每会话环形历史保留的最近未确认消息数，包含离线推送 |
| `HeartbeatInterval` / `HeartbeatTimeout` | 1 秒 / 5 秒 | 客户端请求间隔和两端收包超时 |
| `GracePeriod` | 120 秒 | 从首次断开起的恢复期限，0 禁用恢复 |
| `HandshakeTimeout` / `Handshakes` | 10 秒 / 256 | 服务端单次握手时限和总并发上限 |

每个会话保留一个写协程和一个容量为 `2 × SendMessages` 的发送队列。发送队列与 `SendBuffer` 共享完整 APP 包的指针，心跳响应只占队列空间。累计 ACK 会释放已确认的历史前缀。单包超限时 `Send` 返回 `session.ErrTooLarge`，不消耗序号。

停止发送后，写协程继续写完已入队的消息，**排空发送队列无需等待 ACK**。最后一帧可能已经出队但仍在写入。在无断线、无重传的压测中，生产者停止后可用 `Sent == Enqueued` 判断本地 APP 全部写完。恢复历史可以仍有未确认的包。

单向持续推送时，即使一直没有 ACK，写协程也能继续发送。可按断线时希望补回的消息数设置 `SendMessages`。服务端统一扫描收包和恢复超时，默认每秒检查一次。恢复请求到达时还会单独检查是否过期。

`s.(session.Diagnostics).Stats()` 中的 `Acked` 只统计对端累计确认的消息，淘汰不会推进确认。`SendBufBytes` 和 `OldestUnacked` 只统计环内的载荷字节数和最旧消息的年龄。环内载荷上限为 `SendMessages × MaxPlain`，默认约 7.81 MiB。队列、在途写入和补发快照可能仍引用环外的包。历史和队列在创建时预分配，64 位平台上默认每端每会话这两块元素空间共约 54.7 KiB。

[协议定义](proto/message.proto) 使用 16 字节大端帧头和 Protobuf 消息体。编解码器支持最长 65,524 字节的原始载荷。每个 `transport.Link` 记录携带一帧，受 65,535 字节记录上限约束，明文 `MaxPlain` 最多 65,519 字节，开启记录加密后最多 65,503 字节。TCP 和 KCP 记录另有两字节长度前缀，WS 和 WSS 使用二进制消息。

`server.WithCompression(true)` 允许两端对至少 1,024 字节的 APP 尝试 LZ4 块压缩，仅在封装后更小时启用。接收端始终能解压合法的压缩 APP。

认证凭据和恢复令牌需要受保护的链路。公网可使用校验证书的 WSS，通过 `server.WithDriver(ws.NewTLS(ws.WithTLSConfig(cfg)))` 配置服务端证书。可选的记录加密沿用原有换钥流程，双方需配套使用 `server.WithServerKey(privateKey)` 和 `client.WithServerPublicKey(publicKey)`，经可信渠道分发 Ed25519 公钥。默认不启用记录加密。

## 验证

```sh
go vet ./...
go test -race -count=1 ./...
python3 scripts/check_layers.py
```
