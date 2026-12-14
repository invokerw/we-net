# M4 发布说明与千人压测基线

2026-12-09 在 Apple M6（12 个逻辑 CPU）、macOS 27.0 arm64、Go 1.27.4 上实测。服务端和客户端均从干净的本地提交 `c4b6762` 构建。

## 交付与实测

`cmd/wenetbench` 支持回显、推送、恢复、慢消费、压缩和混合场景。恢复压测用可选的 `client.WithDriver` 包装真实适配器，按玩家切断物理链路。当前版本可运行 `go run ./cmd/example/echo`。[回显示例](../cmd/example/echo/main.go)

两轮均有 1,000 个玩家完成排空。每轮的 1,200,000 条上行和 1,200,000 条回显都逐条相符，缺失、重复、乱序、内容错误和排空超时均为零。原始报告保存了两个进程的配置、采样和业务计数。[常规回显 JSON](m4-baseline/echo.json) · [慢消费 JSON](m4-baseline/slow.json)

| 实测指标 | 常规回显 | 暂停消费 2 秒 |
| --- | ---: | ---: |
| 双向实收吞吐（条/s） | 39,963 | 39,964 |
| 双向有效载荷（MiB/s） | 9.76 | 9.76 |
| 计划发送至回显 p50 / p95 / p99（µs） | 63 / 127 / 239 | 71 / 207 / 1,572,863 |
| 成功入队至 ACK p50 / p95 / p99（µs） | 6,143 / 20,479 / 20,479 | 20,479 / 20,479 / 491,519 |
| 服务端发送缓冲采样峰值（B） | 98,048 | 7,730,688 |
| 客户端 / 服务端 CPU（秒） | 48.10 / 46.82 | 49.77 / 48.41 |
| 客户端 / 服务端堆采样峰值（MiB） | 75.44 / 62.44 | 60.37 / 63.60 |
| 客户端 / 服务端 goroutine 采样峰值 | 7,011 / 5,012 | 7,011 / 5,012 |
| 业务阶段含排空（秒） | 60.055 | 60.055 |

慢消费轮的 1,000 个玩家恢复读取时，接收队列合计持有 2,048,000 B。结束采样时，两轮服务端都只剩监控会话，发送与接收缓冲均为零。

## 测量口径

- 服务端和客户端各用一个进程，分别设 `GOMAXPROCS=4`。每轮启动全新的压测服务、生成临时 X25519 密钥，通过 OS 分配的 TCP 回环端口建立经 Noise 认证的会话。额外的一个监控会话负责读取服务端 `Stats()`，不计入玩家或业务消息数。
- 1,000 个玩家在 10 秒内依次建连，全部就绪后每人发送 60 秒。每秒 20 条、每条 256 B、单条入队、随机载荷、禁用业务消息压缩。负载种子为 42，玩家发包相位由种子决定。每次运行另生成 `run_id` 区分不同批次。
- 慢消费场景中，每个玩家正常上传，但先暂停读取回显 2 秒，接收队列容量为 8 条。两轮都给最后一条消息最多 30 秒排空。JSON 分方向核对计划、入队、ACK、实收、重复、乱序和内容，业务校验逐条覆盖身份、序号及载荷。
- 回显延迟从计划发送时刻起算，包含本机调度、发送排队、网络和对端处理时间。ACK 延迟从消息成功入队起算，到压测器观察到对端累计确认覆盖该消息为止，两个端点的样本合并。分位数取微秒直方图桶的上界。吞吐分母包含启动负载、稳态和排空，分子包含两个方向的有效业务消息。
- 堆和 goroutine 峰值约每 250 ms 采样。CPU 为进程用户态与内核态 CPU 秒数之和，覆盖爬坡至排空。`records` 按适配器成功读写的完整记录计数，包含握手、控制和监控流量。适配器封装、IP 开销和系统调用次数需要外部系统观测。

## 复现

在项目根目录运行以下命令。脚本为两轮分配独立回环端口，将 JSON 放进指定目录，并在每轮结束时关闭服务。

```sh
go build -buildvcs=true -o /tmp/wenetbench ./cmd/wenetbench
python3 scripts/m4_baseline.py /tmp/wenetbench /tmp/wenet-m4-results
```

当前 `wenetbench run` 用 `-endpoint` 指定单个地址。`resume` 会关闭玩家的物理链路，等待客户端在原地址恢复同一会话，并记录首次失联至再次 Active 和当时客户端发送积压得到 ACK 的时间。`mixed` 同时开启上行、推送、断链和部分玩家慢消费。新报告的 `config.endpoint` 是字符串，服务端快照的 `endpoints` 仍列出所有监听地址。上面的历史报告保留原格式。

`-rate 0` 可以观察空载长连。`-batch 16` 按固定速率把 16 条消息集中入队。`compress` 默认发送 2 KiB 可压缩载荷，可以用相同 `-seed`、`-payload` 和 `-pattern` 分别运行 `-compression none` 与 `-compression lz4`。

## 验证

```sh
go vet ./...
python3 scripts/check_layers.py
go test -race -count=1 ./...
go test ./internal/protocol/wire -run '^$' -fuzz '^FuzzControl$' -fuzztime=10s -parallel=4
go test ./internal/protocol/wire -run '^$' -fuzz '^FuzzDecodeData$' -fuzztime=10s -parallel=4
go run ./cmd/example/echo -message 'M4 echo'
```

历史版本的全库竞态与 goleak 检查通过。场景测试覆盖 TCP、WebSocket、KCP 之间轮换、消费者恢复、空载、压缩批量，以及超时后输出首个未交付流水号。两个 fuzz 目标分别执行 3,301,969 次和 2,616,684 次，通过。已在本机构建 darwin/arm64 并交叉构建 linux/amd64 和 windows/amd64。弱网验证覆盖 KCP 数据报丢包和解密后的固定种子 DATA/ACK 故障注入。本节千人基线使用 macOS 回环。后续在独立 Linux 环境使用 `tc netem` 验证了延迟、抖动、丢包和跨协议恢复。[Linux 弱网实测](linux-netem.md)
