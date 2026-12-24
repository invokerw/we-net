# Server 与 Engine 职责迁移

> 本文记录 v4 时期的 Server 与 Engine 重构。后续的接口、认证与报文变更见 [we-net/6](handshake-v6.md) 和 [we-net/7](handshake-v7.md)。

迁移基线为 `aac9a62`。保持 `server`、`client`、`session` 公开 API、`we-net/4` 报文和现有重连语义。沿用原有包和每条链路的读写模型。

## 目标结构

| 生命周期 | 负责人 | 工作范围 |
| --- | --- | --- |
| 服务 | `Server` | 监听、接入限制、认证、握手 I/O、启动与停服 |
| 服务内的会话集合 | `sessionRegistry` | 身份与凭证、候选链路、全局预算、离线淘汰、统计、冻结与排空 |
| 逻辑会话 | `Engine` | 协议状态机、双向游标一致性、恢复边界、链路切换 |
| 逻辑会话 | `sendBuffer` / `recvBuffer` | 环形队列、窗口、存储计费、发送历史和接收进度 |
| 逻辑会话 | `Dispatcher` | 首次激活、串行消费、断线与恢复事件、关闭通知 |
| 物理链路 | `activeBinding` | 读写循环、定时器、心跳、连接退出 |

### 代码入口

```mermaid
flowchart TD
    Handshake[Server.handshake] -->|reserve / commit / abandon| Registry[sessionRegistry]
    Shutdown[Server.Shutdown] -->|freeze / drain| Registry
    Registry -->|Reserve / Ready / Commit| Engine
    Client[客户端登录与恢复] --> Engine
    Engine --> TX[sendBuffer]
    Engine --> RX[recvBuffer]
    Engine -->|每次提交建立一条链路| Link[activeBinding]
    Engine -->|按顺序发布| Events[Dispatcher]
    Engine -->|合并标记| Changes
    Registry -->|取出变更并核对快照| Changes
    Events --> Handler[EventHandler]
```

- 当前[握手入口](../server/handshake.go)将[首次握手](../server/open.go)和[恢复握手](../server/resume.go)分开，两者共用[注册表](../server/registry.go)。两端共用[恢复逻辑](../internal/protocol/recovery.go)。
- v4 发送经服务端句柄或通用句柄进入发送缓冲。v6 两端统一通过[通用句柄](../internal/protocol/session.go)进入[发送缓冲](../internal/protocol/sendbuf.go)。[写循环](../internal/protocol/active.go)通过[出站调度](../internal/protocol/outbound.go)选择下一帧，旧写者归还自己持有的条目。
- 读循环将帧交给[入站处理](../internal/protocol/inbound.go)。[接收缓冲](../internal/protocol/recvbuf.go)入队后推进接收水位，[消息消费](../internal/protocol/handler.go)成功后推进业务处理水位。
- [Dispatcher](../internal/protocol/events.go) 保留业务事件的顺序。[Changes](../internal/protocol/changes.go) 为[离线检查](../server/offline.go)合并状态和存储变化，允许一次读取最终状态。

### 握手与停服

1. `Server.handshake` 建立 Binding，读取 OPEN 或 RESUME 并完成认证。
2. Registry 处理过期和配额，预留候选链路。接管活跃会话可能新增离线占用，预留后也要复核。
3. 握手在锁外写入 OPEN_OK 或 RESUME_OK，读取并校验 READY。失败时只放弃本次预留。
4. Registry 在提交前重新检查淘汰、关闭、候选归属和超时。成功后在同一临界区先释放握手名额，再启动首次 OnOpen。新链路先写 READY_OK，再发 DATA。未提交的连接由握手关闭。
5. 停服与提交串行。冻结发送，取消接入，在锁外排空，等待已移除会话的旧写者和业务回调退出，再触发 OnShutdown。

### 数据与通知

- Engine 的锁覆盖游标、队列与链路切换。接收水位与业务处理水位分别推进。旧链路退出时只释放自己的资源。
- Engine 向 `Changes` 合并登记状态或占用变化。Registry 取出变更后重新读取会话快照。离线发送在引擎解锁后、向业务返回前同步检查配额，覆盖等待 READY 的 RESUME。
- 生命周期事件保持顺序。首次激活可能通过 RESUME 完成，OnOpen 只执行一次。客户端发布会话后才启动业务消费，未发布即关闭时释放等待者。OnClose 等待之前的恢复通知。
- 嵌套取锁顺序为 `Server.mu → sessionRegistry.mu → Engine.mu`。取出变更集合后释放集合锁，再读 Engine。网络 I/O、业务回调和阻塞等待在锁外进行。

## 迁移步骤与验收清单

- [x] 1. 收拢候选链路、注册表、离线淘汰及停服逻辑。验证认证接管、READY 与淘汰竞争、关闭时冻结与排空。
- [x] 2. 提取收发缓冲。验证 ACK、背压、批量发送、历史窗口、配额释放与重放。
- [x] 3. 用 Dispatcher 和 Changes 替换 Observe，调整两端发布与离线发送。验证首次握手中断、回调顺序、客户端登录取消和同步淘汰。
- [x] 4. 将读写及定时循环归入 activeBinding，集中恢复逻辑。验证旧链路退出、重放期间断线和重连并发。
- [x] 5. 检查分层、公开 API 与文档，完成竞态测试并记录结果。

在仓库根目录执行最终检查。

```sh
go vet ./...
go test -race -count=1 ./...
python3 scripts/check_layers.py
git diff --check
```

## 验收记录

2026-12-15 在 Go 1.27.4、darwin/arm64 上完成。`*Engine` 的方法从 68 个降至 47 个，`server/handshake.go` 从 202 行降至 97 行。`Engine.Observe` 的四个回调入口已移除。`Server` 在握手期间只通过 Registry 操作会话。

| 检查 | 结果 |
| --- | --- |
| 公开 API | 对比 `aac9a62`，`go doc -all` 在 `server`、`client`、`session` 三个包的输出逐字节一致 |
| 协议兼容 | `wire` 与 `secure` 源码无变更，已有握手、重放和传输测试通过 |
| 全量竞态 | `go test -race -count=1 ./...` 通过，含 12 个有测试的包 |
| 重点回归 | 握手名额、首次登录中断、READY 与淘汰竞争、旧写者释放、重放重试、回调时序及停服等 14 个用例在竞态检测下连续通过 5 轮 |
| 静态检查 | `go vet ./...`、`python3 scripts/check_layers.py`、`git diff --check` 通过，`gofmt -l` 无输出 |
| 跨平台构建 | `CGO_ENABLED=0` 的 linux/amd64、windows/amd64 均通过 `go build ./...`。运行时测试在 darwin/arm64 上执行 |

新增[注册表回归测试](../server/registry_test.go)覆盖 OnOpen 前的名额释放，并在没有后台清理器的环境中检查 `Send`、`TrySend`、`SendBatch`。分别在离线和等待 READY 期间触发淘汰，返回后直接断言离线计费、全局发送占用和关闭原因，避免 `Server.Stats()` 主动刷新掩盖遗漏。[变更集合测试](../internal/protocol/changes_test.go)覆盖通知合并、批次转移与淘汰清理。

### 离线内存对照

对基线 `aac9a62` 和迁移后的工作区分别执行以下[本机 TCP 回环测试](../server/memory_test.go)。每轮 96 个会话，`DetachedBytes` 上限 8 MiB。

```sh
go test -run '^TestDetachedStorm$' -count=3 -cpu=4 -v ./server
```

| 版本 | 每轮保留 | 每轮淘汰 | 挂起计费峰值 | 发送载荷 | 接收载荷 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `aac9a62` | 54 | 42 | 8,310,492 B | 7,077,888 B | 442,368 B |
| 迁移后 | 54 | 42 | 8,313,948 B | 7,077,888 B | 442,368 B |

两版各自三轮的表中数据一致。计费包含引擎、分派器、已启动的服务端会话句柄、索引条目、环槽和缓冲。当前平台每个保留会话的固定计费增加 64 B，合计增加 3,456 B。接近预算边界时，固定开销差异可能改变淘汰时机。表中数字反映 `DetachedBytes` 计费，进程堆用量还受运行时和传输层分配影响。
