# M2 有序会话分配基线

2026-12-09 在 Apple M6、macOS 27.0（arm64）、Go 1.27.4 上测量。客户端和服务端引擎在同一进程，使用默认会话容量，通过 TCP 回环和 Noise NK 交换消息。每个场景预热一组，随后以 `GOMAXPROCS=4` 跑五轮。表中各列取五轮中位数。

每个操作发送并消费 16 条消息，然后由发送端 `WaitAck` 等待最后一个序号。小包单条场景逐次调用 `Send` 和 `Recv`。批量场景一次 `SendBatch` 提交 16 条，再用 `RecvBatch` 读齐。2 KiB 载荷由同一字节重复组成，用于对照 `none` 和逐消息 DEFLATE。分配数据包含收发两端、加解密和 TCP 记录读写，建连与握手在计时前完成。[基准代码](../internal/protocol/benchmark_test.go)

| 场景 | ns / 16 条 | 分配字节 / 16 条 | 分配次数 / 16 条 |
| --- | ---: | ---: | ---: |
| 64 B，单条读写 | 62,622 | 18,059 | 292 |
| 64 B，批量读写 | 62,500 | 18,069 | 292 |
| 2 KiB，批量读写，none | 122,237 | 254,118 | 295 |
| 2 KiB，批量读写，deflate | 107,521 | 125,753 | 358 |

在项目根目录运行以下命令可复现测量。

```sh
go test -run '^$' -bench '^BenchmarkOrderedSession$' -benchmem -benchtime=1s -count=5 -cpu=4 ./internal/protocol
```

同为 64 B 小包，Linux 回环实测补充了每条业务消息的系统调用数，以及包含凑批等待的回显 p99。[单条与每批 16 条对照](linux-send-batch.md)
