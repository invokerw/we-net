# we-net

面向游戏长连接的 Go 网络库，设计涵盖多协议接入、有序消息与累计 ACK、断线恢复、压缩加密和压测工具。[实现设计文档](docs/design.md)

## M1 链路与帧

`transport/drivers.NewRegistry()` 装配 TCP、WS、WSS 和 KCP。用 `Lookup(endpoint)` 选择驱动，再用 `Listen`、`Accept` 和 `Dial` 建立链路。WSS 监听端通过 `ws.NewTLS(ws.WithTLSConfig(cfg))` 提供证书。KCP 在收到首个数据包时接入，客户端拨号后先发送 Noise 握手记录。KCP 本地 `Close` 唤醒本地读写，对端通过加密的 `CLOSE` 帧识别正常停用，静默失联由上层截止时间处理。

`internal/protocol` 在每条新链路上进行 Noise NK 握手，校验服务端静态公钥，再收发控制帧和 DATA。跨语言测试可使用[握手和双向密文向量](internal/protocol/secure/testdata/noise-nk-v1.json)。向量中的密钥为测试常量，编码均为十六进制。

`session`、`server`、`client` 的公共签名已冻结。`server.Serve` 和 `client.Connect` 在 M1 返回可由 `errors.Is(err, errors.ErrUnsupported)` 识别的错误。有序会话引擎与两端生命周期分别在 M2、M3 接入。

在项目根目录运行 `go test -race ./...`，可验证四种驱动的记录契约、KCP 丢包重传、双向消息上限和加密帧互操作。
