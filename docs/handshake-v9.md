# we-net/9 · 关闭握手与累计确认

> 本文保留 v9 的协议记录。当前握手与补发流程见 [we-net/10](handshake-v10.md)。

**客户端和服务端需要配套升级。** v8 收到 CLOSE 后直接断链，无法回复 CLOSE_OK。先排空旧会话，再建立 v9 会话。分批部署时用独立端点隔离版本。旧会话和恢复令牌不能跨版本使用。

## 关闭握手

以 A 最后发出第 100 条消息、已收到 B 的第 42 条消息为例。

```text
A                                        B
DATA(seq=100, ack=42) -----------------> 接收入队，rx = 100
CLOSE(Normal, ack=42) -----------------> 停止接收新发送
                       <---------------- CLOSE_OK(ack=100)
校验确认序号并断开链路
```

1. `Session.Close` 和 `Client.Close` 使用 `Normal`，`Server.Shutdown` 使用 `Shutdown`。本端停止接收新发送，写协程按序写完已入队的 DATA，随后发送一次 `CLOSE`。空队列也执行这次握手。
2. 收到 `CLOSE` 的一端先处理帧头的累计确认，再通过同一条有序链路回复 `CLOSE_OK`。确认表示 DATA 已连续接收入队。回复无需等待业务回调返回。收到 `CLOSE(Normal)` 后，已入队的消息仍按序交付，回调上下文可能已取消。
3. `CLOSE_OK` 的类型是 `0x15`，只有 [18 字节公共帧头](design.md#51-帧格式)。`flags` 和 `seq` 为零，`ack` 为发帧方的 `rx`。本端开始写出 CLOSE 后，发起端才接受当前绑定上 `ack == txLast` 的应答。CLOSE 仍在队列中时收到的 CLOSE_OK 属于提前应答。无请求的应答、提前应答、确认不足和未来确认都按 `ProtocolError` 处理。
4. 双方同时排空时，各自写完 DATA、发送 CLOSE，再回复对端的 CLOSE_OK。两个方向独立确认。发出 CLOSE 后不再发送 DATA 或心跳。为让 KCP 等传输发出缓存的应答，回复方在会话结束后等待对端断链，最多保留链路 250 ms。

## 补发期间关闭

- 补发回调直接调用 `Close` 且没有待首发 DATA 时，本端可在已排队的补发 DATA 之后发送 CLOSE，无需等当前回调返回。
- 回调先发送回复再调用 `Close` 时，回复要等双向 `RESUME_DONE` 才能首发。若等待依赖当前回调返回，使用回调上下文的 `Close` 返回 `session.ErrWouldBlock`，后台按原截止时间继续排空。回调应返回 `nil`，回复无需重发。
- 本端已排队的 `RESUME_DONE` 先于正常 CLOSE 写出。对端可能在看到 CLOSE 前发来自己的完成帧和新 DATA。合法的完成帧不会重启发送或重复安排 CLOSE。

## 断线与超时

- 普通关闭期间仍有未确认消息时，断线后沿用原会话恢复。恢复成功后在新链路上重新完成关闭握手。若全部消息已获确认且链路已经断开，无需专为关闭重连。
- 若对端已结束会话而最后的 CLOSE_OK 丢失，未确认的发送方可能在恢复时收到 `SessionGone`。此时无法据此判断最后一条消息是否已交付。应用可以用业务序号核对。
- `Close(ctx)` 受传入的上下文限制。处于补发阶段时，仍适用[回调关闭规则](handshake-v7.md#回调中发送最后一条回复后关闭)。停服期间断线不再恢复，停服期限用尽后仍执行本地清理。过载或协议错误等强制关闭直接结束会话，尽力通知对端。

## 发送历史与链路写队列

`ReplayMessages` 决定发送历史保留最近入队的多少条 DATA。历史满后，新消息覆盖最早的条目。累计 ACK 只推进确认进度，已确认的消息仍计入 `SendBufBytes`，直到被覆盖或会话关闭。控制帧和 DATA 共用当前绑定的 FIFO 写队列。已交给写队列的 DATA 即使被历史覆盖，也会在这条链路上按序写出。

换链时丢弃旧写队列。服务端在回复 `RESUME_OK` 前、客户端在发送 `READY` 前，分别检查历史能否从对端的 `rx + 1` 连续覆盖到 `txLast`，并保留截至 `txTried` 的补发引用。等待 `READY` 期间覆盖这段历史不影响本轮补发。若服务端发现待首发消息已被覆盖，则在写 `READY_OK` 前回复 `REJECT(CursorMismatch)`。

服务端写出 `READY_OK`、客户端收到并校验该帧后，各自提交绑定，将补发引用交给新链路的写队列。双向 `RESUME_DONE` 完成后，若后续待首发消息已被覆盖，会话以 `CursorMismatch` 结束。见[发送状态机](design.md#61-发送)和[双向恢复验收](bidirectional-resume.md)。

## 普通收发与版本标识

普通 DATA 和 PING/PONG 捎带累计确认。每 5 秒安排一次 PING，写队列中已有 PING 时合并请求。纯单向传输时，发送端可能要等接近一个心跳周期才能看到确认进度。关闭握手不触发额外 PING。详见[补发与探测](design.md#63-补发与探测)。

v9 移除独立 ACK 帧及其跳号标志。收到类型 `0x11` 或标志位非零的控制帧时按协议错误处理。收到跳号 DATA 时丢弃整帧及其捎带的确认，直接断开物理链路。客户端通过 RESUME 恢复原会话，按双方最后连续入队的序号补发。

`SERVER_HELLO`、`KEY_REQ`、`KEY_ACK` 和 KCP `START` 的握手头为 `57 4e 09 kind`，签名域为 `we-net/9 hello`。其余握手字段和记录加密沿用 [v8](handshake-v8.md)。[互操作测试向量](../internal/protocol/secure/testdata/handshake-v9.json)由 [Node.js 脚本](../internal/protocol/secure/testdata/generate.mjs)生成，向量内的私钥仅供测试。
