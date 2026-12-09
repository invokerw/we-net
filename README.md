# we-net

面向游戏长连接的 Go 网络库，设计涵盖多协议接入、有序消息与累计 ACK、断线恢复、压缩加密和压测工具。[实现设计文档](docs/design.md)

## M1 链路与帧

`transport/drivers.NewRegistry()` 装配 TCP、WS、WSS 和 KCP。用 `Lookup(endpoint)` 选择驱动，再用 `Listen`、`Accept` 和 `Dial` 建立链路。WSS 监听端通过 `ws.NewTLS(ws.WithTLSConfig(cfg))` 提供证书。KCP 在收到首个数据包时接入，客户端拨号后先发送 Noise 握手记录。KCP 本地 `Close` 唤醒本地读写，对端通过加密的 `CLOSE` 帧识别正常停用，静默失联由上层截止时间处理。

`internal/protocol` 在每条新链路上进行 Noise NK 握手，校验服务端静态公钥，再收发控制帧和 DATA。跨语言测试可使用[握手和双向密文向量](internal/protocol/secure/testdata/noise-nk-v1.json)。向量中的密钥为测试常量，编码均为十六进制。

`session`、`server`、`client` 的公共签名已冻结。四种驱动共用记录契约、双向消息上限和加密帧互操作测试。

## M2 有序会话

`internal/protocol.Engine` 实现 `session.Session`。`SendBatch` 整批占用连续序号，`WaitAck` 等到对端把消息放入接收队列，`Recv` 和 `RecvBatch` 返回可独立持有、修改的载荷。发送缓冲、接收队列和累计水位都随逻辑会话跨链路保留。端点在 READY 交换完成后调用 `Activate` 接入已认证的链路。公开的 `server.Serve` 和 `client.Connect` 由 M3 接入，目前返回 `errors.ErrUnsupported`。

接收端用 `Gap` 请求缺失后缀，用 `Paused` 通告背压。写者优先处理控制帧，再按序补发和发送新 DATA。跨会话共享配额归还后，等待中的生产者或接收端会重新检查容量。首发选定的压缩帧体可用于补发，每次写入都会重新加密。

在项目根目录运行 `go test -race ./...`。会话测试在真实 TCP 上验证双向丢帧、乱序和重复后的逐条交付，并用假时钟覆盖 ACK 延迟、超时、暂停探测和旧绑定隔离。小包和压缩测试的测量口径、结果与复现命令见[分配基线](docs/m2-baseline.md)。
