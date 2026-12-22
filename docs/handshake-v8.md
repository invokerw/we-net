# we-net/8 · 每条加密链路使用一个 ServerKey

> 本文归档 v8。当前版本的握手头、签名域和关闭流程见 [we-net/9](handshake-v9.md)。

**客户端和服务端需要一起升级。** v8 在握手时拒绝其他版本，明文链路也会检查版本。切换前先排空旧会话，升级后重新建立会话。分批部署时可以用不同端点隔离版本。Go 公开接口、帧布局、压缩、队列和[双向恢复规则](handshake-v7.md#4-断线与双向重放)保持不变。

## 握手

四字节握手头为 `57 4e 08 kind`。`SERVER_HELLO`、`KEY_REQ`、`KEY_ACK` 和 KCP `START` 的 `kind` 依次为 `01`、`02`、`03`、`04`。下文 `H`、`Q`、`A` 分别表示前三条完整记录，包含握手头。`||` 表示字节拼接。传输层长度前缀与 KCP `START` 均不参与哈希。

1. 服务端发送 `SERVER_HELLO`。客户端确认版本和配置后，若允许本次连接使用明文，可直接发送 `OPEN` 或 `RESUME`。严格模式拒绝明文。加密模式下，客户端先按[身份校验规则](design.md#52-链路握手)验证 Ed25519 签名和 RSA-3072 公钥。签名覆盖 `"we-net/8 hello" || H[0:502]`。
2. 客户端生成 16 字节随机 `ClientKey`，用 RSA-OAEP 加密后发送 `KEY_REQ`。OAEP 和 MGF1 使用 SHA-256，标签为 `SHA256(H)`。
3. 服务端为本次握手生成 16 字节随机 `ServerKey`，用 `ClientKey` 和 12 字节随机 nonce 做 AES-128-GCM 加密，附加认证数据为 `SHA256(H || Q) || A[0:4]`。`KEY_ACK` 依次包含握手头、nonce、16 字节密文和 16 字节标签。客户端验证标签成功后才使用 `ServerKey`。

## 记录加密

两端各用 `ServerKey` 创建一个 AES-128-GCM 上下文，供本条物理链路双向收发。v8 移除了方向密钥派生和每 2²⁰ 条记录的密钥轮换。`ClientKey` 只用于保护 `KEY_ACK`。`server.WithServerKey` 配置的 Ed25519 私钥只用于签名。

从 `OPEN` 或 `RESUME` 开始，客户端到服务端使用 `dir = 1`，反向使用 `dir = 2`。每个方向的计数器 `i` 从 0 开始，每条记录递增一次，控制帧和 DATA 共用计数器。`BE32` 和 `BE64` 分别表示 4 字节和 8 字节大端编码。

```text
nonce  = BE32(dir) || BE64(i)
record = AES-128-GCM.Seal(ServerKey, nonce, frame, AAD=空)
```

`frame` 包含完整的 18 字节帧头和帧体。握手阶段的 `KEY_ACK` 通过 AAD 认证 `H`、`Q` 和自身首部。后续记录的 AAD 为空，标签覆盖整帧，不再逐条绑定握手摘要。两端各自计算 nonce，线上仅发送密文和 16 字节标签。方向前缀让上下行在相同计数值下使用不同的 nonce。写入失败、认证失败或计数器即将回绕时关闭链路。重连后使用新的 `ServerKey`，重置计数器，重新加密补发帧。

[Node.js 脚本](../internal/protocol/secure/testdata/generate.mjs)生成的 [v8 测试向量](../internal/protocol/secure/testdata/handshake-v8.json)中，`up` 和 `down` 依次对应计数器 0、1、2²⁰−1、2²⁰ 和 2³²。向量内的私钥仅供测试。
