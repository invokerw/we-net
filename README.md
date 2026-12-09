# we-net

面向游戏长连接的 Go 网络库，设计涵盖多协议接入、有序消息与累计 ACK、断线恢复、压缩加密和压测工具。[实现设计文档](docs/design.md)

## M1 链路与帧

`transport/drivers.NewRegistry()` 装配 TCP、WS、WSS 和 KCP。用 `Lookup(endpoint)` 选择驱动，再用 `Listen`、`Accept` 和 `Dial` 建立链路。WSS 监听端通过 `ws.NewTLS(ws.WithTLSConfig(cfg))` 提供证书。KCP 在收到首个数据包时接入，客户端拨号后先发送 Noise 握手记录。KCP 本地 `Close` 唤醒本地读写，对端通过加密的 `CLOSE` 帧识别正常停用，静默失联由上层截止时间处理。

`internal/protocol` 在每条新链路上进行 Noise NK 握手，校验服务端静态公钥，再收发控制帧和 DATA。跨语言测试可使用[握手和双向密文向量](internal/protocol/secure/testdata/noise-nk-v1.json)。向量中的密钥为测试常量，编码均为十六进制。

`session`、`server`、`client` 的公共签名已冻结。四种驱动共用记录契约、双向消息上限和加密帧互操作测试。

## M2 有序会话

`internal/protocol.Engine` 实现 `session.Session`。`SendBatch` 整批占用连续序号，`WaitAck` 等到对端把消息放入接收队列，`Recv` 和 `RecvBatch` 返回可独立持有、修改的载荷。发送缓冲、接收队列和累计水位都随逻辑会话跨链路保留。新绑定在 READY 交换中接管这两条消息流。

接收端用 `Gap` 请求缺失后缀，用 `Paused` 通告背压。写者优先处理控制帧，再按序补发和发送新 DATA。跨会话共享配额归还后，等待中的生产者或接收端会重新检查容量。首发选定的压缩帧体可用于补发，每次写入都会重新加密。

在项目根目录运行 `go test -race ./...`。会话测试在真实 TCP 上验证双向丢帧、乱序和重复后的逐条交付，并用假时钟覆盖 ACK 延迟、超时、暂停探测和旧绑定隔离。小包和压缩测试的测量口径、结果与复现命令见[分配基线](docs/m2-baseline.md)。

## M3 两端与恢复

服务端通过 `server.WithListen` 配置端点，通过 `WithServerKey` 和 `WithAuthenticator` 配置 X25519 私钥和业务身份认证，再调用 `Serve(ctx)`。客户端配置 `client.WithEndpoints` 和 `WithServerPublicKey` 后调用 `Connect(ctx)`。首次 `Active` 回调返回后，`Connect` 交付会话。服务端每个会话只调用一次 `OnSession`，其 `ctx` 在逻辑会话终止时取消。

断线后，客户端优先重试上次成功的端点，再轮换同组端点。只要原服务进程仍保存会话，TCP、WebSocket 和 KCP 可以互相接管，业务继续使用同一个 `session.Session`。客户端在取得 OPEN_OK 时保存恢复资料，服务端在收到 READY 时提交新绑定。双方从对端已接收的序号继续发送。`Shutdown(ctx)` 停止接入和新的发送入队，等待已入队的消息得到确认，直到排空或达到截止时间。

`Server.Stats()` 可查看活动会话、挂起会话、挂起字节、淘汰数和恢复结果。96 个会话同时断线的实测值与复现命令见[挂起内存基线](docs/m3-detached-memory.md)。

## M4 压测与示例

运行 `go run ./examples/echo` 会在本机建立经 Noise 认证的 TCP 会话，发送一条消息、等待 ACK，并打印回显。用 `-endpoint` 可以指定其他监听地址。[回显示例](examples/echo/main.go)

`wenetbench` 提供 `echo`、`push`、`resume`、`slow`、`compress` 和 `mixed` 六种场景。先在一个终端启动压测服务，再在另一个终端用它生成的公钥连接。示例中的服务只绑定回环地址，压测凭据只用来区分运行和玩家。

```sh
go build -o ./wenetbench ./cmd/wenetbench
./wenetbench serve -listen tcp://127.0.0.1:7000 -listen ws://127.0.0.1:7001/game \
  -public-key-out /tmp/wenet.pub -max-conns-per-ip 2048 -max-handshakes-per-ip 64
```

```sh
./wenetbench run -endpoints tcp://127.0.0.1:7000,ws://127.0.0.1:7001/game \
  -server-key /tmp/wenet.pub -scenario resume -clients 100 -ramp 5s -duration 30s \
  -disconnect-every 5s -rate 20 -payload 256 -seed 42 -json resume.json
```

`run -help` 列出全部参数。每个玩家使用独立业务序号，JSON 分方向记录计划、入队、确认和实收，并给出首个错误。排空超时或交付校验失败时，命令写出报告并以非零状态退出。

1,000 玩家常规回显与慢消费的原始 JSON、分位数、两端资源占用和复现命令见 [M4 发布说明](docs/m4-release.md)。
