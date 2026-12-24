# we-net/10 · 在握手中完成双向补发

客户端和服务端须配套升级并建立新会话。握手头统一为 `57 4e 0a kind`，签名域为 `we-net/10 hello`。旧版本的 `SERVER_HELLO`、`KEY_REQ`、`KEY_ACK` 和 KCP `START` 均会被拒绝。明文和加密链路使用相同的会话流程。[互操作测试向量](../internal/protocol/secure/testdata/handshake-v10.json)由 [Node.js 脚本](../internal/protocol/secure/testdata/generate.mjs)生成，仅供测试。

## 首次连接

`OPEN → OPEN_OK → READY → READY_OK`。首次绑定的 `epoch = 1`，两帧 READY 的 `ack` 为 0。服务端写出 `READY_OK` 后提交，客户端收到并校验通过后提交。提交前禁止发送业务 DATA。

## 断线恢复

假设客户端已尝试发送到 45，连续收到 104。服务端已尝试发送到 105，连续收到 42。下图省略身份凭据和 `txAck`。

```text
客户端                                          服务端
RESUME(ack=104, txTried=45) ------------------>
                           <------------------ RESUME_OK(epoch=2, ack=42, txTried=105)
DATA(43), DATA(44), DATA(45) ----------------->
                           <------------------ DATA(105)
READY(epoch=2, ack=105) ---------------------->
                           <------------------ READY_OK(epoch=2, ack=45)
Commit                                          Commit
```

1. `RESUME` 和 `RESUME_OK` 的布局不变。每端用对方的 `ack` 确定补发起点，用本端 `txTried` 确定终点。预留绑定时保存这个区间的只读引用。历史不足时发送 `REJECT(CursorMismatch)` 并关闭候选连接。
2. 两端并发读写缺失的 DATA。每条消息按原序号重新编码，接收方严格检查序号和 ACK 上界。按序入队即推进 `rx`。握手中断后保留已入队的消息和接收进度，重试从新的 `rx + 1` 开始。
3. 客户端写完上行补发，且下行已入队到服务端 `txTried`，才发送 `READY`。服务端写完下行补发、收齐上行并校验 `READY` 后回复 `READY_OK`。没有缺失消息的方向直接完成。两帧体各为一个 `epoch:u64`，含公共帧头共 26 字节。头部 `ack` 必须等于对方在本轮报告的 `txTried`。协议删除了 `replayEnd` 字段和 `0x14 RESUME_DONE` 帧。
4. 服务端写成功、客户端校验成功后各自调用 `Commit`，采纳对端的最终 ACK，直接进入 `Active`。离线和握手期间排队的新消息从 `txTried + 1` 开始首发。若待首发消息已被覆盖，禁止跳过缺口提交。

服务端发送 `RESUME_OK` 后即可开始补发，客户端此时才知道服务端的接收进度。若客户端随后发现上行历史不足，服务端可能已写出部分下行补发，双方均不得提交本轮绑定。

## 超时、事件与关闭

- 双向补发计入单次握手超时，客户端为 5 秒，服务端使用 `HandshakeTimeout`，默认 5 秒。原离线宽限期继续计算，握手失败不重置宽限期。写 `READY_OK` 期间到期时，服务端等本次写入返回后决定提交或回收。
- 补发时若下一条消息无法入队，本端以 `ReceiveQueueFull` 结束会话。服务端此时撤销恢复资格，尽力发送 `REJECT(SessionGone)`。
- 恢复握手期间会话保持 `Detached`。已交付会话的 `OnMessage` 可以消费刚入队的补发消息。提交后按顺序通知 `OnReconnect` 和 `OnResumeComplete`。完成表示双方已将补发消息连续入队，业务回调可能还在执行。
- 首次 `READY_OK` 丢失时，客户端可能通过 `RESUME` 完成首次绑定。此时先保存补发消息，提交后调用一次 `OnOpen`，随后交付 `OnMessage`。
- 活动链路沿用 [CLOSE 与 CLOSE_OK](handshake-v9.md#关闭握手)。回调可以排队回复并调用 `Close(ctx)` 等待排空，恢复握手无需等待回调返回。关闭仍受 `ctx` 和离线宽限期限制。

详见[帧格式与恢复时序](design.md#72-双向续传握手)和[双向恢复验收](bidirectional-resume.md)。
