# M2 有序会话分配基线

2026-12-09 在 Apple M6、macOS 27.0（arm64）、Go 1.27.4 上测量原始基线，2026-12-11 在同一环境补测 2 KiB LZ4 场景。客户端和服务端引擎在同一进程，使用默认会话容量，通过 TCP 回环和 Noise NK 交换消息。每个场景预热一组，随后以 `GOMAXPROCS=4` 跑五轮。表中各列取五轮中位数。

这组基准直接调用 `internal/protocol.Engine`。每个操作发送并消费 16 条消息，再用引擎的 `WaitAck` 等待最后一条得到确认。单条场景逐次调用引擎的 `Send` 和 `Recv`，批量场景用 `SendBatch` 和 `RecvBatch`。应用层通过 `OnMessage` 接收载荷。2 KiB 载荷由同一字节重复组成，用于测量未压缩和逐消息压缩的开销。分配数据包含收发两端、加解密和 TCP 记录读写，建连与握手在计时前完成。[基准代码](../internal/protocol/benchmark_test.go)

| 场景 | ns / 16 条 | 分配字节 / 16 条 | 分配次数 / 16 条 |
| --- | ---: | ---: | ---: |
| 64 B，单条读写 | 62,622 | 18,059 | 292 |
| 64 B，批量读写 | 62,500 | 18,069 | 292 |
| 2 KiB，批量读写，none | 122,237 | 254,118 | 295 |
| 2 KiB，批量读写，DEFLATE（历史基线） | 107,521 | 125,753 | 358 |
| 2 KiB，批量读写，LZ4 | 72,041 | 78,760 | 292 |

在项目根目录运行以下命令可测量当前版本的小包、未压缩和 LZ4 场景。

```sh
go test -run '^$' -bench '^BenchmarkOrderedSession$' -benchmem -benchtime=1s -count=5 -cpu=4 ./internal/protocol
```

同为 64 B 小包，Linux 回环实测补充了每条业务消息的系统调用数，以及包含凑批等待的回显 p99。[单条与每批 16 条对照](linux-send-batch.md)
