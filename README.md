# we-net

面向游戏的 Go 长连接库。一个逻辑会话可以跨多次 TCP、WebSocket 或 KCP 连接保留身份、业务上下文和双向收发进度。客户端自动重拨原端点，服务端在原进程中恢复该会话。

[Manager](internal/session/manager.go) 在服务端管理会话索引、心跳超时和断线保留期。客户端和服务端使用同一个 [SessionImpl](internal/session/session.go) 收发业务消息，保留未确认的消息。[设计文档](docs/design.md) 第 4 节给出帧格式，第 7 节说明实现细节。

每条业务消息占一帧 `PACKET_APP`。帧头的 `MsgID` 直接标识消息类型，`Payload` 携带应用提供的字节。**APP 帧格式与旧版不兼容，客户端和服务端需同步升级。**

## 运行回显

使用 Go 1.27.4 或更高版本，在项目根目录运行 [示例](cmd/example/echo/main.go)。示例在同一进程中启动两端，使用本机随机端口，校验并打印回包后退出。

```sh
go run ./cmd/example/echo
go run ./cmd/example/echo -auth -compress -encrypt -message 'hello, we-net'
go run ./cmd/example/echo -endpoint ws://127.0.0.1:0/game
go run ./cmd/example/echo -endpoint kcp://127.0.0.1:0
```

## 建立会话

服务端通过 `server.WithCallbacks` 在 `New` 时传入回调，客户端通过 `client.WithCallbacks` 在 `New` 时传入回调。下面用消息号 `1` 回显文本，`ctx` 由调用方提供并设置超时。完整的错误处理和退出流程见[回显示例](cmd/example/echo/main.go)。

```go
srv, err := server.New([]string{"tcp://127.0.0.1:0"}, server.WithCallbacks(server.ServerCallbacks{
    OnMessage: func(s session.Session, msgID uint16, payload []byte) {
        if err := s.Send(msgID, payload); err != nil {
            log.Print(err)
        }
    },
}))
if err != nil { return err }
defer srv.Shutdown(context.Background())
if err := srv.Start(); err != nil { return err }

reply := make(chan []byte, 1)
c, err := client.New("tcp://" + srv.ListenAddrs()[0], client.WithCallbacks(client.ClientCallbacks{
    OnMessage: func(_ session.Session, msgID uint16, payload []byte) {
        if msgID == 1 {
            reply <- payload
        }
    },
}))
if err != nil { return err }
defer c.Close(context.Background())
s, err := c.Connect(ctx)
if err != nil { return err }
if err := s.Send(1, []byte("hello")); err != nil {
    return err
}
select {
case payload := <-reply:
    log.Print(string(payload))
    return nil
case <-ctx.Done():
    return ctx.Err()
}
```

`server.New` 解析监听端点，创建管理器并启动每秒一次的清理循环。`Start` 等待全部监听端点就绪，失败会关闭已打开的监听器和管理器。启动成功后可用 `srv.Wait()` 等待服务停止并获取监听错误。也可用 `Serve(ctx)` 一次完成启动和等待。运行中取消 `ctx` 或主动 `Shutdown` 时，等待正常结束并返回 `nil`。并发 `Connect` 共享同一次认证。

### 链路握手

每次登录或重拨都先完成[链路握手](internal/protocol/handshake.go)。TCP、WS、WSS 由服务端先发 `ServerHello`。KCP 客户端先发带填充的 `HandshakeStart` 触发接入。**握手格式变更时，客户端与服务端需要配套升级。**

`ServerHello` 下发记录加密方式、压缩方式、单条 APP 载荷上限、心跳间隔、收包超时和断线恢复期限。启用记录加密时，客户端先验证服务端签名，再交换 `KeyReq` 和 `KeyAck`，从 `SessionAuth` 或 `SessionResume` 开始加密整帧。双方的加密配置必须匹配，客户端校验失败会关闭连接，不发送登录凭据或恢复令牌。

### 认证和顶号

默认仅允许空方法的匿名连接。注册 `server.WithAuthenticator(method, fn)` 后，仅已注册的方法可以登录。客户端用 `client.WithAuth(&pb.SessionAuth{Method: method, Payload: ticket})` 传入凭据，其中 `pb` 是 `github.com/invokerw/we-net/proto` 的导入别名。

认证器接收带有截止时间的 `context.Context` 和完整的 `SessionAuth`，校验凭据后返回 `*server.AuthResult`。其中 `UserID` 是可信的非空账号标识，仅供服务端索引和处理重复登录，公共 `Session` 接口不提供账号 ID。

服务端的 `s.AuthData()` 返回认证器的 `UserData`。只有 `Response` 会通过 `SessionAuthAck.user_data` 发给客户端，客户端用 `s.AuthData().([]byte)` 读取并按业务格式解析。两端还可独立使用 `SetUserData` 和 `GetUserData` 保存业务绑定。

`SessionAuthAck` 只包含 `success`、`reason`、`session_token` 和 `user_data`。启用恢复时，认证成功后服务端下发非空令牌。客户端保存原始字节，恢复时原样回传。禁用恢复时，服务端省略令牌。

`s.ID()` 在客户端始终返回 `0`。客户端恢复成功会沿用同一个 `Session` 对象，重新登录才会创建新对象。服务端的 `s.ID()` 返回本实例分配的会话 ID。

服务端写出成功应答后登记会话。`srv.Manager().GetSession(id)` 按会话 ID 查询，`srv.Manager().GetSessionByUserID(userID)` 按非空用户 ID 查询。同账号重新登录会替换两张索引，随后在锁外踢出旧会话，通知 `OnSessionDestroyed`，再调用 `OnSessionNew`。不同连接的回调可能并发，业务清理绑定时应核对会话 ID。

服务端在新会话登记或恢复提交后释放握手名额，再执行顶号通知和业务回调。当前连接等回调返回后才开始读包。慢回调仍会延迟这条连接上的消息和心跳。

### 收发与关闭

应用自行约定 `MsgID`（`0`～`65535`）、消息方向和载荷格式，无需向 we-net 注册消息类型。`nil` 和空切片都表示零字节载荷。例如 `s.Send(11, nil)` 可以发送无参数请求，服务端用 `s.Send(12, responseBytes)` 返回结果。每个方向的所有 APP 共享一组序号。

- `s.Send(msgID, payload)` 复制载荷，将 APP 放入未确认缓冲区和发送队列。返回后可复用原切片。成功仅表示本地接管。累计 ACK 随 APP 或心跳捎带，用于释放已确认的消息。业务处理结果需要应用单独确认。
- 回调配置中的 `OnMessage` 在读连接的协程中执行。回调收到会话、消息号和解压后的原始载荷，可直接调用 `Send`。应用按消息号校验、解析或转发载荷。服务端未注册回调时收到 APP 会关闭会话，客户端未注册时会跳过回调。耗时处理会推迟后续读包和心跳。
- `s.Kickout` 由服务端同步尝试写出通知，然后关闭会话。客户端可以在回调配置的 `OnClose` 中用 `errors.As` 读取 `*session.KickoutError`。
- `s.Close()` 结束当前会话，关闭 `s.CloseChan()` 并丢弃待发包。服务端在清理循环移除会话时调用 `OnSessionDestroyed`。客户端主动关闭时，服务端仍可能按临时掉线处理。
- `c.Close(ctx)` 永久关闭客户端并取消重连。`srv.Shutdown(ctx)` 停止接入，取消握手并关闭管理器。两者和 `srv.Wait()` 都需等待相关回调退出，应从回调外调用。

## 断线恢复

启用恢复时，客户端通过回调配置的 `OnDisconnect` 通知断线，随后退避重拨原端点。两端在 `StateDisconnected` 期间仍可发送 APP。重拨时重新校验 `ServerHello`，加密链路重新换钥。如果压缩方式、消息上限、心跳参数或恢复期限与首次登录不同，客户端终止恢复。恢复请求 `SessionResume.client_received` 报告客户端连续收到的最后一个下行序号。服务端用 `SessionResumeAck.success` 表示结果。

- 成功时，`server_received` 是服务端连续收到的最后一个上行序号，`0` 表示尚未收到上行 APP。客户端沿用首次认证的 `AuthData()` 和已有业务绑定。
- 失败时，`reason` 给出公开的失败原因。只有 `RESUME_BUSY` 允许在保留期内重试。空应答视为协议错误。

**服务端先写恢复应答，双方再按原序号同步补发未确认消息。** 补发成功后才裁剪缓冲区、清空旧队列并换上新连接。`s.OnResume` 在会话锁外执行，原有身份和业务绑定继续有效，服务端不会再次调用 `OnSessionNew`。恢复期间的 `Send` 可能等待补发结束。

如果两端都积压了超过传输缓冲区容量的数据，双方可能同时等待写入。握手超时会终止本次恢复尝试。遇到网络故障时，客户端在保留期内重试。凭据无效、会话已过期或确认位置超出窗口时，需要重新登录并同步业务状态。令牌只在原服务端实例内有效。

## 容量与传输

`server.DefaultLimits()` 返回服务端默认配置，可修改后传给 `server.WithLimits`。单包上限、心跳参数和恢复期限统一由 `ServerHello` 下发。

| 参数 | 默认值 | 含义 |
| --- | ---: | --- |
| `MaxPlain` | 8 KiB | 压缩前的单条 APP 载荷字节数上限，按 `len(payload)` 计算，不含帧头 |
| `HeartbeatInterval` / `HeartbeatTimeout` | 5 秒 / 15 秒 | 客户端固定心跳间隔和两端收包超时，超时必须大于间隔 |
| `ReconnectTimeout` | 300 秒 | 首次断开后的恢复期限，0 禁用恢复 |
| `HandshakeTimeout` / `Handshakes` | 10 秒 / 256 | 服务端单次握手时限和并发上限 |

每端每会话最多保留 **1,000 条未确认的 APP**，发送队列固定为 2,000 项，APP 和心跳共用。缓冲区或队列满时，下一次 APP 发送返回错误并关闭会话。单向推送若只靠心跳捎带 ACK，每秒 200 条就可能在一个默认心跳周期内填满缓冲区。单包超限返回 `session.ErrTooLarge`，不消耗序号。

[KCP 驱动](transport/kcp/kcp.go) 在两端启用低延迟模式 `SetNoDelay(1, 20, 2, 0)`，更新间隔为 20 ms，快速重传阈值为 2，保留拥塞控制。

`srv.Manager().SessionStats()` 统计索引中的会话总数、连接数和断线数。`srv.Stats()` 还提供[累计计数](server/stats.go)。

- `Accepted` 统计监听器接收的所有链路，其中因握手名额已满而立即关闭的链路计入 `Rejected`。
- `AuthSuccesses` 和 `ResumeSuccesses` 分别在登记和恢复提交后增加。已进入认证或恢复流程的失败请求分别计入 `AuthFailures` 或 `ResumeFailures`。
- `HandshakeTimeouts` 统计超过服务端握手时限的失败尝试。认证或恢复期间超时也会增加对应的失败计数。主动停机取消握手不会增加超时计数。
- `Kicked` 和 `Destroyed` 统计顶号和销毁。`Sent` 在 APP 入队后增加，`Received` 在载荷大小和序号校验通过后、业务回调前增加。心跳和补发不重复计入。

所有包共用 [16 字节大端帧头](internal/codec/packet.go)。[握手、心跳和会话控制消息](proto/message.proto) 使用 Protobuf，纯 ACK 只有帧头。APP 直接携带业务字节，可选压缩。编解码器支持最长 65,524 字节的原始载荷。每个 `transport.Link` 记录携带一帧，受 65,535 字节记录上限约束，明文 `MaxPlain` 最多 65,519 字节，开启记录加密后最多 65,503 字节。TCP 和 KCP 记录另有两字节长度前缀，WS 和 WSS 使用二进制消息。

`server.WithCompression(true)` 允许两端对至少 1,024 字节的 APP 尝试 LZ4 块压缩，仅在封装后更小时启用。接收端始终能解压合法的压缩 APP。

认证凭据和恢复令牌需要受保护的链路。公网可使用校验证书的 WSS，通过 `server.WithDriver(ws.NewTLS(ws.WithTLSConfig(cfg)))` 配置服务端证书。记录加密默认关闭，独立于 WSS。启用时双方需配套使用 `server.WithServerKey(privateKey)` 和 `client.WithServerPublicKey(publicKey)`，经可信渠道分发 Ed25519 公钥。

## 性能测试

[基准程序](cmd/benchmark/main.go) 默认在本机分别测试 `transport.Link` 记录回显和 we-net 会话回显，覆盖 TCP、WebSocket 和 KCP。两层使用同样的载荷和并发数，程序输出 Markdown 表格。[Benchmark.md](Benchmark.md) 包含指标说明、分层实测和 TCP 版本对比。[Linux 弱网实测](Benchmark.md#linux-弱网实测) 比较了时延、抖动、丢包和包序对三种协议的影响。

```sh
go run ./cmd/benchmark -layer transport
go run ./cmd/benchmark -layer we-net
go run ./cmd/benchmark -layer all -transport tcp -conns 1,32 -size 64,1024,4096 -count 4
```

## 验证

```sh
go vet ./...
go test -race -count=1 ./...
python3 scripts/check_layers.py
```
