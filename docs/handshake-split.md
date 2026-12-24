# OPEN 与 RESUME 握手实现

**链路协商后只分流一次。** `open` 和 `resume` 各自完成请求应答、READY 交换、提交和失败清理。在 [we-net/11](handshake-v11.md) 中，`ReadCandidate` 先校验 `TypeSession` 和允许的 `MsgID`，服务端再按 `req.MsgID` 选择 `Open` 或 `Resume`。

## 入口

```text
Server.handshake  → ServerBinding → ReadCandidate
    OPEN          → s.open   → beginOpen → OPEN_OK → READY → READY_OK → commitOpen
    RESUME        → s.resume → reserveResume → RESUME_OK → 双向补发 → READY → READY_OK → commitResume

Client.attempt    → Dial → ClientBinding
    l.engine == nil → c.open   → OPEN → OPEN_OK → 保存身份 → READY → READY_OK → CommitOpen
    l.engine != nil → c.resume → 核对参数 → RESUME → RESUME_OK → ReserveResume → 双向补发 → READY → READY_OK → prepared.Commit
```

| 端点 | 链路协商、分流和失败关链 | 首次握手 | 恢复握手 |
| --- | --- | --- | --- |
| 服务端 | [Server.handshake](../server/handshake.go) | [Server.open](../server/open.go) | [Server.resume](../server/resume.go) |
| 客户端 | [Client.attempt](../client/handshake.go) | [Client.open](../client/open.go) | [Client.resume](../client/resume.go) |

## OPEN 只建立新会话

服务端在发送 `OPEN_OK` 前分配 SID 和令牌，将新引擎以 `StateOpening` 状态登记到注册表。注册表只保存令牌摘要。客户端收到合法的 `OPEN_OK` 后，用 SID 创建引擎，保存令牌和协商参数，再发 `READY`。两端都只接受 `epoch = 1`、`ack = 0` 的确认。

- 服务端写 `READY_OK` 前检查停服、条目归属和超时。写成功后在注册表锁下复核停服和归属，订阅引擎事件，调用 `CommitOpen`，归还握手名额，再启动 `OnOpen`。订阅早于链路读写，才能捕获提交后的立即断线。
- 服务端提交失败由 `abortOpen` 撤销本次登记，注销令牌，不进入离线宽限期。客户端校验 `READY_OK` 后调用 `CommitOpen`，再由 `Connect` 交付会话。
- 首次握手未提交期间，另一个 `RESUME` 仍须检查恢复开关、令牌和参数。启用恢复且凭据、参数均匹配时返回 `Busy`。如果此时返回 `SessionGone`，客户端可能重新 `OPEN`，原连接随后也可能提交成功。

## RESUME 独占恢复状态

客户端先检查 `Offer`，再发送令牌和游标。服务端验证请求，确认会话已完成首次提交且没有其他恢复预留。服务端在发送 `RESUME_OK` 前、客户端在收到它后调用 `ReserveResume`，校验游标、隔离旧链路并固定补发区间。每次有效预留都消耗一个新代次。

补发结束后，客户端发送 `READY(ack = 服务端 txTried)`，服务端校验后回复 `READY_OK(ack = 客户端 txTried)`。各自在发送确认前检查待首发消息的连续性，在提交时再次检查并采纳最终 ACK。恢复沿用原会话和业务协程。

`abortResume` 只释放属于本轮的预留。可重试的中断保留已入队的消息和原离线截止时间，未提交的 ACK 不生效。写 `READY_OK` 期间到期，等写入结果再决定提交或回收。恢复尝试、成功和失败计数只由这条路径更新。

## 结构与提交边界

| 职责 | OPEN | RESUME |
| --- | --- | --- |
| 服务端登记 | `entry` 中的引擎保持 `Opening` | `entry.resuming` 指向本轮 `resumeAttempt`，持有取消函数、补发预留以及写应答期间的过期状态。 |
| 引擎提交 | [CommitOpen(link)](../internal/protocol/engine.go) 检查 `Opening` 和待首发消息的完整性，无需游标快照或补发预留。 | [ReserveResume(epoch, peer)](../internal/protocol/recovery.go) 返回 `*PreparedResume`，由它完成 [Replay](../internal/protocol/replay.go)、`CheckReady` 和 `Commit(link)`。 |
| 服务端业务回调 | `commitOpen` 将新订阅的分派器直接交给 `startHandler`。 | 沿用原分派器和业务协程。 |

两种提交只共用私有的 `activateLocked(link)`，安装活动链路、排入待首发消息、切换到 `Active` 并启动读写。网络 I/O 在锁外执行。服务端写出 `READY_OK` 后即使提交失败也只关闭链路，不能再发 `REJECT`。

## 首次确认丢失时如何重试

分支之间的切换只发生在下一次拨号，由 [dialWithRetry](../client/reconnect.go) 和 [Client.start](../client/connect.go) 决定。

| 断点 | 下一步 |
| --- | --- |
| 收到 `OPEN_OK` 前遇到可重试错误 | 尚无引擎，重试 `OPEN`。 |
| 已保存身份，`READY` 写入或 `READY_OK` 读取结果不确定 | `Detach` 一次，启用恢复时按原身份和宽限期重试 `RESUME`。 |
| `RESUME` 成为客户端第一次成功绑定 | 只触发一次 `OnOpen`，再交付已补齐的消息。后续恢复才触发 `OnReconnect` 和 `OnResumeComplete`。 |
| 首次 `Connect` 的恢复收到明确的 `REJECT(SessionGone)` | 清理旧身份，沿用原上下文、已固定的网关公钥和退避进度，下一次发 `OPEN`。本地宽限期到期或已交付的会话都不能触发这一步。 |
