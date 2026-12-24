# we-net/11 · 包类型和消息编号

客户端和服务端须配套升级并建立新会话。旧令牌无法跨版本恢复。明文和加密连接都使用 `57 4e 0b kind` 链路握手头，签名域为 `we-net/11 hello`。旧版本的 `SERVER_HELLO`、`KEY_REQ`、`KEY_ACK` 和 KCP `START` 均会被拒绝。

## 会话协议包

链路握手完成后，每条记录承载一个 `Packet`。包头从 18 字节增加到 20 字节。字段按大端序排列，记录边界由传输层提供。

```text
Type (1) | Flags (1) | MsgID (2) | Seq (8) | Ack (8) | Payload
```

- 业务包 `TypeApp = 0x01` 使用 `Seq` 排序，支持逐条压缩。现有 `Send` 和 `OnMessage` 沿用原始字节载荷，业务消息编号固定为 `0`。
- 会话包 `TypeSession = 0x02` 用 `MsgID` 区分握手、拒绝、心跳和关闭消息。服务端收到的第一个会话包只能是 `Open` 或 `Resume`。`Ping` 和 `Pong` 只在链路激活后收发，包体中的 64 位探测编号用于匹配应答。

`MaxPlain` 的上限降为 65,499 字节，默认值仍为 8 KiB。配置超过新上限的服务端需要调低该值。各消息编号、包体和样例见[帧格式](design.md#51-帧格式)。首次连接与双向补发沿用 [v10 时序](handshake-v10.md)。

[握手与记录测试向量](../internal/protocol/secure/testdata/handshake-v11.json)由 [Node.js 脚本](../internal/protocol/secure/testdata/generate.mjs)生成，仅供测试。向量中的 `frame` 是 `Seq=42`、`Ack=18`、载荷为 `hi` 的业务包。
