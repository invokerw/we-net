# Go 回显基准与历史数据

独立运行 `go run ./cmd/benchmark` 的方法和实测数据见 [Benchmark.md](../Benchmark.md)。本页保留 `go test -bench` 的测试记录和复测方法。

[BenchmarkEcho](echo_test.go) 的第一层子基准区分 `transport` 和 `we-net`。前者直接用 `Link.WriteRecord` 和 `Link.ReadRecord` 回显记录，后者经过 `Session.Send` 和 `OnMessage`。两者共用[计时和校验代码](../internal/benchmark/echo.go)，在同一进程内通过 `127.0.0.1` 的随机端口通信。每条连接收到上一条回包后才发送下一条请求。

## 复测

在项目根目录执行。运行时尽量避免其他高负载任务，计时跑分时关闭竞态检测。

```sh
# 分别运行两层，每层包含三种传输、三种载荷和两种连接数
go test ./benchmark -run '^$' -bench '^BenchmarkEcho$/^transport$' -benchmem -benchtime=1s -count=5
go test ./benchmark -run '^$' -bench '^BenchmarkEcho$/^we-net$' -benchmem -benchtime=1s -count=5

# 同时选取两层的 TCP 32 连接、1 KiB 用例，每轮固定 10 万次往返
go test ./benchmark -run '^$' -bench '^BenchmarkEcho$/^(transport|we-net)$/^tcp$/^1024B$/^conns=32$' -benchmem -benchtime=100000x -count=4

# 单独测发送窗口在不同积压深度和确认批量下的维护成本
go test ./internal/reliable -run '^$' -bench '^BenchmarkSendBufferSlide$' -benchmem -count=5
```

- 每条连接建连并成功回显一次后才开始计时。计时不含启动、接入、预热、分位数排序和关闭。we-net 使用匿名认证，保留心跳和累计 ACK，关闭压缩和加密。
- `echo/s` 是每秒成功往返数。`MB/s` 按双向业务载荷计算，每次计入两倍载荷字节数，不含任何协议头。`B/op` 和 `allocs/op` 包含客户端、服务端和测试驱动在计时期间的堆分配。
- `p50-us` 和 `p99-us` 是逐次测量的往返延迟，单位为微秒。并发时 `ns/op` 是总耗时除以完成次数，不能作为单次请求的延迟。
- 回环测试可以比较本机收发成本。跨机带宽、丢包、业务处理、流水线发送和重连都会改变结果，线上容量需要单独压测。
- [BenchmarkSendBufferSlide](../internal/reliable/buffer_bench_test.go) 先压入 `pending` 条消息，每次操作用一个累计 ACK 释放 `ack` 条，再补入相同条数。`ns/op` 对应这一批操作，计时不含网络、编码和业务载荷分配。

## 2026-12-29 we-net 层历史结果

以下数据采自提取[共用收发逻辑](../internal/benchmark/echo.go)之前的 Go 基准。当时各连接依次预热，现在改为并发预热，并保证每条连接至少完成一次计时请求。Go 基准仍按每条连接预热 1 次、自动校准请求总数运行。

macOS 27.0，Apple M6，12 核，24 GiB 内存，Go 1.27.4 darwin/arm64，`GOMAXPROCS=12`。下面两张表每组 5 轮，Go 根据 `-benchtime=1s` 自动校准迭代次数。每项取 5 轮中位数，括号内为吞吐最小值和最大值。P99 是各轮 P99 的中位数。

### 当前版本 `cb4c419`

32 条连接下，64 B 的 TCP 和 WS 吞吐接近，TCP 的 P99 更低。载荷增至 1 KiB 和 4 KiB 时，TCP 在本机的吞吐最高。各组波动不同，尤其是 KCP 的 4 KiB 并发组，比较时可对照[逐轮数据](testdata/2026-12-29.csv)。

| 载荷 | 连接 | 传输 | 往返/秒（范围） | P50 µs | P99 µs | B/op | 分配次数/op |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 64 B | 1 | TCP | 46,291（44,039–48,816）| 20.04 | 46.50 | 1,764 | 27 |
| 64 B | 1 | WS | 31,360（23,946–42,230）| 28.33 | 75.04 | 2,544 | 28 |
| 64 B | 1 | KCP | 30,493（24,090–33,617）| 28.12 | 98.17 | 1,929 | 33 |
| 1 KiB | 1 | TCP | 44,014（40,250–45,096）| 21.04 | 61.50 | 10,084 | 27 |
| 1 KiB | 1 | WS | 24,205（23,241–26,541）| 36.50 | 115.50 | 10,192 | 34 |
| 1 KiB | 1 | KCP | 34,438（20,872–35,009）| 26.83 | 82.79 | 10,272 | 33 |
| 4 KiB | 1 | TCP | 39,298（30,445–39,716）| 22.42 | 78.54 | 38,500 | 27 |
| 4 KiB | 1 | WS | 20,362（17,920–24,602）| 40.71 | 183.10 | 41,496 | 46 |
| 4 KiB | 1 | KCP | 9,281（8,411–10,018）| 84.38 | 233.10 | 39,022 | 43 |
| 64 B | 32 | TCP | 172,610（170,127–174,702）| 172.80 | 454.50 | 1,764 | 27 |
| 64 B | 32 | WS | 173,538（171,357–175,088）| 158.90 | 681.90 | 2,544 | 28 |
| 64 B | 32 | KCP | 75,117（66,740–77,773）| 347.50 | 1,430.00 | 1,929 | 33 |
| 1 KiB | 32 | TCP | 158,181（152,506–162,026）| 171.80 | 743.80 | 10,084 | 27 |
| 1 KiB | 32 | WS | 141,179（121,047–146,846）| 173.20 | 1,256.00 | 10,192 | 34 |
| 1 KiB | 32 | KCP | 56,953（52,360–71,660）| 456.60 | 1,834.00 | 10,265 | 33 |
| 4 KiB | 32 | TCP | 120,504（112,480–128,763）| 193.40 | 950.80 | 38,502 | 27 |
| 4 KiB | 32 | WS | 100,754（92,161–105,535）| 216.10 | 1,250.00 | 41,498 | 46 |
| 4 KiB | 32 | KCP | 31,717（26,205–41,006）| 885.40 | 2,676.00 | 39,024 | 43 |

### APP 帧改版前后，TCP

旧版 `166d2e9` 用 `GameData{DataType: 1, Payload: data}`，每条连接复用请求对象。当前版 `cb4c419` 用 `Send(1, data)`。两端使用各自版本，业务载荷相同，旧版额外携带 Protobuf 包装。两个版本分开编译，每轮交替先后顺序，均在同一台机器上串行运行。

| 载荷 | 连接 | 旧版往返/秒（范围） | 当前往返/秒 | 吞吐变化 | P99 µs 旧 → 新 | B/op 旧 → 新 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 B | 1 | 45,574（44,396–47,174）| 46,291 | +1.6% | 46.04 → 46.50 | 2,244 → 1,764 |
| 1 KiB | 1 | 42,095（37,895–42,227）| 44,014 | +4.6% | 73.17 → 61.50 | 12,644 → 10,084 |
| 4 KiB | 1 | 36,530（36,017–36,679）| 39,298 | +7.6% | 86.67 → 78.54 | 48,484 → 38,500 |
| 64 B | 32 | 172,628（156,700–176,291）| 172,610 | -0.01% | 451.80 → 454.50 | 2,244 → 1,764 |
| 1 KiB | 32 | 150,545（148,775–158,495）| 158,181 | +5.1% | 865.80 → 743.80 | 12,645 → 10,084 |
| 4 KiB | 32 | 120,744（112,750–121,341）| 120,504 | -0.2% | 896.20 → 950.80 | 48,486 → 38,502 |

最稳定的变化是每次往返的堆分配从 **33 次降到 27 次**，累计分配字节减少约 20%～21%。32 连接、1 KiB 的吞吐中位数提高 5.1%，P99 降低 14.1%。同样连接数下，64 B 和 4 KiB 吞吐基本持平，4 KiB 的 P99 上升 6.1%。五轮数据存在波动，这些差异只描述本次观测。

### 延长复测，TCP 32 连接、1 KiB

单独验证命令时出现过旧版吞吐更高的单轮结果。为检查差异是否稳定，另用 `-benchtime=3s` 做了 6 对独立测试，奇数轮先跑旧版，偶数轮先跑当前版。6 对中当前版的吞吐均更高，P99 均更低。下表对比两个版本各自的中位数，[逐轮数据](testdata/2026-12-29.csv) 的 `benchtime` 列区分两种测试时长。

| 指标 | 旧版 `166d2e9` | 当前 `cb4c419` | 变化 |
| --- | ---: | ---: | ---: |
| 往返/秒 | 163,182 | 168,759 | +3.4% |
| P50 | 172.50 µs | 170.15 µs | -1.4% |
| P99 | 670.8 µs | 599.7 µs | -10.6% |
| 每次往返分配字节 | 12,644 | 10,084 | -20.2% |
| 每次往返分配次数 | 33 | 27 | -18.2% |

### 复测旧版

用下面的命令可以在临时目录复测旧版。[适配补丁](testdata/166d2e9.patch) 只改基准使用的收发 API，不改库的实现。需要本地 Git 历史中包含 `166d2e9`。

```sh
old=$(mktemp -d)
git archive 166d2e9 | tar -x -C "$old"
mkdir -p "$old/benchmark" "$old/internal/benchmark"
cp benchmark/echo_test.go "$old/benchmark/"
cp internal/benchmark/*.go "$old/internal/benchmark/"
patch -d "$old" -p1 < benchmark/testdata/166d2e9.patch
go -C "$old" test ./benchmark -run '^$' -bench '^BenchmarkEcho$/^we-net$/^tcp$' -benchmem -benchtime=1s -count=5
```

复测 3 秒的对照组时，在上面的同一终端运行以下命令。

```sh
out=$(mktemp -d)
go test -c -o "$out/current.test" ./benchmark
go -C "$old" test -c -o "$out/previous.test" ./benchmark
for cycle in 1 2 3; do
    for version in previous current current previous; do
        echo "Cycle $cycle $version"
        "$out/$version.test" -test.run '^$' -test.bench '^BenchmarkEcho$/^we-net$/^tcp$/^1024B$/^conns=32$' -test.benchmem -test.benchtime=3s
    done
done
```

### 额外检查

**TCP 大包分配。** 对 32 连接、4 KiB 的当前版另做一次 2 秒 `pprof` 采样。按累计分配字节计，[帧编码](../internal/codec/packet.go) 占 25.5%，[写入带长度前缀的记录和读取记录](../transport/internal/stream/link.go) 分别占 25.2% 和 25.1%，[发送时复制载荷](../internal/session/session.go) 占 21.3%。若要降低分配量，可以先评估如何让编码和写入共用一块缓冲区，同时保留 `Send` 返回后调用方可复用载荷的约定。

```sh
out=$(mktemp -d)
go test -c -o "$out/echo.test" ./benchmark
"$out/echo.test" -test.run '^$' -test.bench '^BenchmarkEcho$/^we-net$/^tcp$/^4096B$/^conns=32$' -test.benchtime=2s -test.memprofile="$out/echo.mem"
go tool pprof -top -alloc_space "$out/echo.test" "$out/echo.mem"
```

**KCP 短测对预热敏感。** 32 连接、4 KiB 时，额外用临时副本记录每轮计时前后的 `kcp.DefaultSnmp.Copy().RetransSegs` 差值和耗时至少 50 ms 的往返数。每条连接预热 1 次后只测 100 次，6 次达到 50 ms，P99 约 101 ms。把每条连接的预热增至 8 次后，3 轮各 100 次均未达到 50 ms。保留 1 次预热、延长到 3 轮各 10 万次时，30 万次中有 16 次达到 50 ms，三轮 P99 为 1.93～1.97 ms。上述补测的重传计数增量均为 0。短测受连接初期状态影响，具体原因仍待确认。
