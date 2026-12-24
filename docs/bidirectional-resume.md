# 双向会话恢复验收

## we-net/11 握手内双向补发

```sh
go test -race -count=1 -timeout=120s -run 'Test(Replay|Reserve|Resume|Commit|InitialReadyOK|CandidateDisconnects|BidirectionalResume|OfflineExpiry|TransportRecoveryMatrix)' ./internal/protocol ./client ./server
```

- [双端回环](../client/bidirectional_resume_test.go)在上行缺 43、44、45，下行缺 105 时验证 `RESUME.ack=104`、`RESUME_OK.ack=42`、`READY.ack=105` 和 `READY_OK.ack=45`。中途只收到 43 就断线，下一轮只补 44、45。不重复交付，也不把中断的握手计为恢复成功。
- [握手读写](../internal/protocol/recovery_test.go)使用无缓冲通道让双方同时补发。写入失败会取消读取，读取失败也会取消写入。未收齐、超时、代次过期和待首发消息丢失时不得提交。只有一个待发槽位时仍可补发 12 条历史消息。
- [接收与通知](../client/bidirectional_resume_test.go)在两个 `OnMessage` 都被阻塞时验证握手能够完成，新消息按序排在补发消息之后。首次 READY_OK 丢失时，客户端在 `OnOpen` 前就能补齐欢迎消息，仍然只交付一个会话。
- [服务端握手](../server/handshake_test.go)在写 READY_OK 时暂停，确认已补发的消息可以入队，服务端尚未采纳对端的最终确认，也没有首发新消息。写入期间超过原宽限期时，写成功仍可提交，写超时立即回收。
- [滚动历史](../internal/protocol/engine_test.go)覆盖被新消息淘汰的补发引用、独立的发送名额和历史深度、首发中断和确认进度。[服务端恢复](../server/lifecycle_test.go)覆盖提前 READY、重试时缩短补发区间和等待 READY 时宽限期到期。

## we-net/7 独立历史与有限恢复（历史记录）

2026-12-17 在本机启用竞态检测，随机排列测试顺序，以下用例组连续运行 5 轮通过。详见 [v7 恢复边界](handshake-v7.md#恢复边界)。

```sh
go test -race -count=5 -shuffle=on -timeout=100s -run 'Test(Replay|Receive|Overflow|ServerOverflow|Continuous|Duplex|Pending|Resume|Bidirectional|LostReady|FullSession|IndependentReplay|EncryptedBidirectional|ShutdownDeadline)' ./internal/protocol ./client ./server
```

- [双端回环](../client/bidirectional_resume_test.go)验证上行恰好缺 4 条、下行恰好缺 3 条时可恢复。任一方向多缺一条，双方都不补发。`TestResumePendingSendDuringOffer` 在候选握手期间追加待发消息，确认历史仍能补齐。
- [发送与接收](../internal/protocol/engine_test.go)验证单个待发槽位可在没有 ACK 时连续写 70 条。写到第 32 条时断线的 64 条批次，只补发前 32 条，后 32 条在双向 `RESUME_DONE` 后首次发送。
- [恢复并发](../internal/protocol/recovery_test.go)验证双方在回调内同时回复、完成帧写入期间收到新 DATA、部分确认后再断线。`replayEnd` 必须与同一候选握手报告的 `txTried` 相等。
- [接收过载](../client/overflow_test.go)分别验证服务端关闭帧送达和丢失。送达时客户端收到 `ReceiveQueueFull` 并停止恢复。丢失时客户端只重拨一次，服务端以 `SessionGone` 拒绝旧会话。两种情况均只记录一次过载告警。

## we-net/6 补发与恢复（历史记录）

两端分别配置 `ReplayMessages`，零值跟随本端 `SendMessages`，默认 64 条。ACK 立即释放已确认槽位。普通断线时，按序保留最近 N 条尚未确认的消息，包含已编号但还未发送的消息。预留的补发区间和随后入队的新消息共享发送环。重试时新消息不会覆盖已承诺的补发区间。见[恢复边界](handshake-v6.md#重放历史与恢复边界)。

`TestBidirectionalResume` 为客户端设置 64 个发送槽位、4 条历史，为服务端设置 104 个发送槽位、3 条历史。上行缺 4 条且下行缺 3 条时可以恢复。任一方向多缺 1 条时，双方都不补发。

```sh
go test -race -count=3 -shuffle=on -run 'Test(BidirectionalResume|ResumeComplete|ResumeDone|DefaultReplay|Replay|InvalidReplay|TransportRecoveryMatrix|ResumeTakeover|ResumeAcrossDataAndAckCuts)' ./client ./internal/protocol ./server
```

- [双端回环测试](../client/bidirectional_resume_test.go)在历史深度为 3 时，让双方各排队 4 条新消息。两端都收到累计 ACK 后，暂缓一端的 `OnMessage` 返回，确认新消息仍在队列中。分别在双方尚未完成和仅一端完成时断线，核对恢复后的消息序号、内容和重复计数。
- [协议测试](../internal/protocol/recovery_test.go)覆盖候选握手中断、部分 ACK 后再次断线、满队列、回调错误、异常控制帧和完成帧写入期间的并发读写。[发送窗口测试](../internal/protocol/engine_test.go)覆盖单槽队列，以及默认配置下同时补发 32 条在途消息和 32 条尚未发出的消息。
- [客户端关闭测试](../client/recovery_test.go)在补发回调中先入队回复，再调用 `Client.Close`。检查回调能立即返回、对端收到回复、最后一条消息得到确认后会话正常关闭。

下文保留早期版本的验收记录。

## 历史验收环境

2026-12-09，在本机 macOS 27.0（26A425）、Apple M6、12 个逻辑 CPU、Go 1.27.4 darwin/arm64 上运行。工作分支为 `invokerw/bidirectional-resume`，基线为本地 `main` 的 `7b3e0dc`，实现和测试提交为 `d3a23f137e01`。

## 在本机验收

在该分支的工作目录运行以下命令。第一条用例直接打印握手上报、两个方向的实际 DATA 序号与包数，随后可运行整组及竞态检查。

```sh
go test -count=1 -v -run '^TestBidirectionalResume$/^both$' ./client
cases='^(TestBidirectionalResume|TestResumeInterrupted(Replay|Write)|TestResumeEvictionDuringOffer|TestResumePartialTCPWrite)$'
go test -count=1 -v -run "$cases" ./client ./transport/tcp
go test -count=10 -race -run "$cases" ./client ./transport/tcp
go test -count=1 ./...
go test -race -count=1 ./...
go vet ./...
python3 scripts/check_layers.py
go test ./internal/protocol/wire -run '^$' -fuzz '^FuzzControl$' -fuzztime=10s
go test ./internal/protocol/wire -run '^$' -fuzz '^FuzzDecodeData$' -fuzztime=10s
```

示例场景打印了这一行。

```text
N=3 RESUME.rx=104 RESUME_OK.rx=42 C->S=[43 44 45] (3) S->C=[105] (1) new=[]/[] result=Active
```

## 两端上报与实发 DATA

以下场景中两端各保留最近 3 个已编号的包。测试经 `server.Serve`、`client.Connect`、`Send` / `SendBatch` 和自动重连运行，当时通过 `OnMessage` 交付载荷。在原链路上先让两边应用逐条读完上行 1–42、下行 1–104。回环 TCP 中继使用测试密钥建立两条独立的 AES-GCM 链路，观测帧类型、方向和序号，在指定链路与序号上制造故障。断链后的 DATA 从新链路读取，应用再核对载荷内编码的标识和顺序，并等待累计 ACK。[端到端场景](../client/bidirectional_resume_test.go) · [帧观测与故障注入](../client/resume_trace_test.go)

表中 C.rx 是 RESUME 头部的 ACK，S.rx 是 RESUME_OK 头部的 ACK，方括号后的数字是该方向补发包数。

| 场景 | C.rx | S.rx | 上行 C→S | 下行 S→C | 恢复结果 |
| --- | ---: | ---: | --- | --- | --- |
| 两端同时缺包 | 104 | 42 | [43,44,45] ×3 | [105] ×1 | 成功 |
| 只有上行缺包 | 104 | 42 | [43,44,45] ×3 | [] ×0 | 成功 |
| 只有下行缺包 | 104 | 42 | [] ×0 | [105] ×1 | 成功 |
| 双方已追平 | 104 | 42 | [] ×0 | [] ×0 | 成功 |
| 双方都恰缺 N 包 | 104 | 42 | [43,44,45] ×3 | [105,106,107] ×3 | 成功 |
| 客户端须补 4 包，43 已淘汰 | 104 | 42 | [] ×0 | [] ×0 | 客户端在 READY 前拒绝 |
| 服务端须补 4 包，105 已淘汰 | 104 | 直接 REJECT | [] ×0 | [] ×0 | 服务端本地接收到 42，未发 RESUME_OK |
| 双方预留后各加入 4 包 | 104 | 42 | [43,44,45] ×3 | [105] ×1 | 成功，随后上行 46–49、下行 106–109 |
| 服务端应收 43，实际先到 44 | 104 | 42 | [43] ×1 | [] ×0 | 跳号断链后成功 |
| 客户端应收 105，实际先到 106 | 104 | 42 | [] ×0 | [105] ×1 | 跳号断链后成功 |
| 写 43 时断开，对端尚未收到 | 104 | 42 | [43] ×1 | [] ×0 | 成功 |
| 写 43 返回错误，对端已入队 | 104 | 43 | [] ×0 | [] ×0 | 成功 |
| RESUME_OK 在途，新增 46 淘汰 43 | 104 | 42 | [] ×0 | [] ×0 | 客户端拒绝，服务端已预留的 105 也未交付 |
| 补发途中再断线，第二次恢复 | 105 | 43 | [44,45] ×2 | [] ×0 | 成功，前一次上报 104/42，应用已收到 43 和 105，44 在转发前被截断 |

三组拒绝均返回 `CursorMismatch`，双方恢复成功计数均为 0，两端接收水位停在 104/42。成功场景中每一方向的应用收包从原进度连续推进，重复交付为 0。

另一个 TCP 用例直接在真实 `net.Conn.Write` 中写出 **56/113 字节**后关闭套接字。生产 TCP 读者读到一条不完整记录，恢复后应用收到上行 [1] 一次，上行补发计数为 1，下行为 0，沿用原会话 ID。使用 18 字节公共帧头时，同一用例写出 54/109 字节。v11 的包头为 20 字节，写出 55/111 字节。此用例以套接字写入量、应用实收和写者计数取证，未截取握手明文。[TCP 半写测试](../transport/tcp/resume_test.go)

## 回归结果

每次运行均关闭 Go 的测试结果缓存。耗时为整条命令的墙钟时间，包含测试启动。通过数取 `go test -json` 中的叶测试，包含 fuzz 种子用例，同一父测试不重复计数。全仓有 12 个带测试的包和 3 个无测试文件的包。

| 本机检查 | 通过 | 失败 | 跳过 | 耗时 |
| --- | ---: | ---: | ---: | ---: |
| 定向协议与真实 TCP 场景 | 15 | 0 | 0 | 1.582 s |
| 全量测试 | 168 | 0 | 0 | 5.828 s |
| 全量 `-race` | 168 | 0 | 0 | 7.198 s |
| 定向 `-race -count=10` | 150 | 0 | 0 | 9.842 s |
| `go vet ./...` | 1 | 0 | 0 | 0.170 s |
| 分层检查 | 1 | 0 | 0 | 0.107 s |
| `FuzzControl` | 1（6,254,019 次执行） | 0 | 0 | 10.483 s |
| `FuzzDecodeData` | 1（5,468,205 次执行） | 0 | 0 | 11.410 s |

上表是多端点版本的历史结果，当时覆盖 TCP、WS、KCP 间的六种有向切换，以及 WSS 的加密绑定。当前测试在 TCP、WS、WSS、KCP 各自的原地址上验证恢复，分别覆盖协议加密和 LZ4 的开关组合。会话引擎单测另覆盖离线批次自身绕环、ACK 释放槽位、过期写者、跳号帧捎带的 ACK 和慢消费者。[会话引擎测试](../internal/protocol/engine_test.go) · [单端点恢复矩阵](../client/recovery_test.go)

## 兼容性

旧版自动历史上限为 16 条。以下历史测量的两个提交都使用 `we-net/1`。当前 `we-net/6` 需要两端同时升级。测量时将基线与 `d3a23f137e01` 的 `wenetbench` 各编译为独立进程，做 1 玩家、20 条/秒、2 秒、每 500 ms 断链并在 TCP / WS 间轮换的混合版本实测。新客户端连旧服务端、旧客户端连新服务端两组各恢复 4/4 次，各收齐 40 条上行和 40 条回显，缺失、重复、乱序和内容错误均为 0，客户端命令分别用时 3.223 s 和 2.728 s。旧端仍有其在线重传行为，表中的精确补发与整次拒绝用两端均升级的组合验收。[协议与配置边界](design.md#64-流控与队列容量)

<details>
<summary>复现混合版本双进程实测</summary>

以下命令从两个历史提交构建旧版压测器，因此仍使用当时的 `-endpoints` 参数。当前版本的单地址命令见[压测工具](design.md#11-压测工具-wenetbench)。在仓库根目录用 Bash 或 zsh 运行，临时目录保存两个二进制文件和两份 JSON 报告。端口可替换为其他空闲的回环端口。

```sh
bench_tmp=$(mktemp -d)
mkdir -p "$bench_tmp/base" "$bench_tmp/resume"
git archive 7b3e0dc | tar -x -C "$bench_tmp/base"
(cd "$bench_tmp/base" && go build -o "$bench_tmp/old" ./cmd/wenetbench)
git archive d3a23f137e01 | tar -x -C "$bench_tmp/resume"
(cd "$bench_tmp/resume" && go build -o "$bench_tmp/new" ./cmd/wenetbench)

run_pair() (
  pub="$bench_tmp/$1-$2.pub"
  "$bench_tmp/$2" serve -listen tcp://127.0.0.1:17401 -listen ws://127.0.0.1:17402/game -public-key-out "$pub" &
  bench_pid=$!
  trap 'kill -INT "$bench_pid" 2>/dev/null; wait "$bench_pid"' EXIT
  until test -s "$pub"; do kill -0 "$bench_pid" || exit 1; sleep 0.05; done
  "$bench_tmp/$1" run -endpoints tcp://127.0.0.1:17401,ws://127.0.0.1:17402/game -server-key "$pub" -scenario resume -clients 1 -duration 2s -rate 20 -payload 64 -disconnect-every 500ms -seed 42 -json "$bench_tmp/$1-$2.json"
)
run_pair new old
run_pair old new
```

</details>

本次未在 Linux 或 Windows 原生运行，也未重新测量 Linux netem、千人负载或 WSS 的双向缺包矩阵。以上墙钟耗时和故障序号来自本机回环测试。
