# we-net/5 握手和应用登录迁移

> 本文记录 v5 的握手和应用登录迁移。当前报文和升级步骤见 [we-net/7](handshake-v7.md)。

基线为 `b7d3a6d`。本次升级同时改变 Go 接口和线协议。客户端和服务端需要配套发布，握手遇到其他版本时拒绝连接，不协商降级。已有 v4 会话和令牌不能跨版本恢复。切换时先排空旧会话，再让客户端建立新会话并执行应用登录。分批部署时可用独立端点隔离两个版本。

## 分层与接口

| 范围 | 迁移方式 |
| --- | --- |
| 公共事件 | `session.EventHandler` 增加 `OnOpen(context.Context, session.Session)`，`session.BuiltinHandler` 提供空实现。服务端去掉第三个参数，保留 OnBoot 和 OnShutdown。客户端两个 Handler 类型复用公共定义。 |
| 业务身份 | 删除 `server.Principal`、`server.Authenticator`、`server.WithAuthenticator`、`server.Limits.AuthTimeout`、`client.Credentials` 和 `client.WithCredentials`。应用定义登录消息、身份对象、权限和登录期限。 |
| 事件派发 | `Dispatcher.Run(s, h)` 在首次成功绑定后调用 `h.OnOpen`。首次绑定可能经 RESUME 建立。OnOpen 返回后才开始处理消息和恢复事件，OnClose 最后执行。 |
| 会话恢复 | 保留会话 ID、随机恢复令牌、期限与预算、链路安全参数、压缩、游标和重放检查。`AuthDenied` 沿用原编号表示恢复令牌无效。 |

## 线协议

整数使用大端序。握手记录以 `57 4e 05 kind` 开头。KCP 先发 576 字节 START，包括 4 字节头和 572 个零字节。TCP 和 WebSocket 由服务端先发 SERVER_HELLO。

| 报文 | v5 布局 | 长度 |
| --- | --- | --- |
| SERVER_HELLO 公共前缀 | 头、加密开关 u8、压缩掩码 u8、maxPlain u32、graceMS u32、随机数 32 B | 46 B |
| 明文 HELLO | 公共前缀后追加两个零值 u16 | 50 B |
| 加密 HELLO | 公共前缀、DER 长度 u16、RSA 公钥 422 B、Ed25519 公钥 32 B、签名长度 u16、签名 64 B | 568 B |
| OPEN 主体 | mask u8、maxPlain u32 | 5 B，加帧头共 23 B |
| RESUME 主体 | SID 16 B、token 32 B、txAck u64、txTried u64 | 64 B，加帧头共 82 B |

移除 HELLO 的凭据请求标志，OPEN 和 RESUME 不再携带凭据或长度。严格检查定长报文，拒绝旧版的空凭据尾缀。签名域为 `we-net/5 hello`，方向密钥的 HKDF 标签为 `we-net/5 traffic`。KEY_REQ 和 KEY_ACK 使用新版本头。READY、READY_OK、RESUME_DONE、DATA、ACK 和重放语义保持不变。

### 换钥与互操作

HELLO、KEY_REQ、KEY_ACK、START 的 kind 分别为 `01`、`02`、`03`、`04`。传输层长度前缀和 KCP 的 START 不参与哈希。下文 `||` 表示字节拼接。`H`、`Q`、`A` 分别为包含四字节握手头的完整 HELLO、KEY_REQ 和 KEY_ACK。

1. 加密时客户端验证 Ed25519 对 `"we-net/5 hello" || H[0:502]` 的签名，再校验 RSA-3072 公钥。签名覆盖两把公钥，排除签名长度与签名。自动模式在发 KEY_REQ 前记住网关公钥，严格模式要求预置公钥匹配并拒绝明文。自动模式无法独立验证首次连接的网关身份。
2. 客户端生成随机 16 B `ClientKey`，用 RSA-OAEP 加密，哈希与 MGF1 使用 SHA-256，标签为 `SHA256(H)`。KEY_REQ 包含头和 384 B 密文，共 388 B。
3. 服务端生成随机 16 B `ServerKey`，用 `ClientKey` 做 AES-128-GCM 加密，附加数据为 `SHA256(H || Q) || A[0:4]`。KEY_ACK 包含头、12 B 随机 nonce、16 B 密文和 16 B 标签，共 48 B。
4. 从 OPEN 或 RESUME 起，两个方向分别从计数器 `i = 0` 开始加密含 18 B 帧头的完整会话帧。控制帧和 DATA 共用方向计数器。上行为 `dir = 1`，下行为 `dir = 2`。每 2²⁰ 条记录更换派生密钥，计数器持续递增。每次重连重新换钥。明文模式跳过换钥并直接传送会话帧。

```text
T     = SHA256(H || Q || A)
info  = "we-net/5 traffic" || BE32(dir) || BE64(floor(i / 2^20))
key   = HKDF-SHA256(ikm=ServerKey, salt=T, info=info, L=16)
nonce = BE32(dir) || BE64(i)
body  = AES-128-GCM.Seal(key, nonce, frame, AAD=T || nonce)
```

[独立向量](../internal/protocol/secure/testdata/handshake-v5.json)由当时的 Node.js 脚本生成。`up`、`down` 分别覆盖计数器 0、1、2²⁰−1 和 2²⁰。私钥仅用于测试。保留的 v4 向量只用于验证旧版拒绝。

## 应用登录与恢复

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    S->>C: SERVER_HELLO v5
    opt 加密
        C->>S: KEY_REQ
        S->>C: KEY_ACK
    end
    C->>S: OPEN
    S->>C: OPEN_OK
    C->>S: READY
    S->>C: READY_OK
    Note over C,S: 两端各执行一次 OnOpen
    C->>S: DATA 登录请求
    S->>C: DATA 登录结果
    Note over C,S: 登录成功后开放业务收发
```

`Connect` 成功表示逻辑会话可用。它可能在客户端的 OnOpen 执行前返回，调用方应等待应用登录结果再发送普通消息。服务端在 OnOpen 中初始化 `Session.SetContext`，为未登录会话设置独立期限。客户端在 OnOpen 中发送首条登录消息，使用 OnMessage 接收结果。禁止在 OnOpen 内等待自己的 OnMessage。登录完成前，应用拒绝普通请求并暂停业务推送。登录失败或超时后结束会话，关闭时释放定时器和业务资源。

恢复沿用原来的应用上下文和登录期限。已登录会话无需重新登录，未登录会话仍受登录限制。恢复令牌可以恢复原有权限和排队消息，须防止泄漏。公网使用已验证身份的加密链路，避免记录令牌和登录载荷。会话层不再在重放前校验账号。权限失效时应用应撤销权限并结束相关逻辑会话，不能依赖 OnReconnect 阻止重放。

### 仓库内的迁移示例

- [echo](../cmd/example/echo/main.go) 保留 `-auth`。客户端先发送 `login echo-demo`，收到 `login ok` 再发送回显内容。服务端用 `Session.SetContext` 保存登录状态，首条消息无效或 2 秒内未登录都会结束会话。固定口令仅用于本机示例。应用回调返回的错误只交给本端 OnClose，需要对端区分失败原因时应自行定义错误应答。
- [wenetbench](../cmd/wenetbench/workload.go) 的应用协议和报告版本从 2 升到 3。首条 DATA 为 `loginMsg u8, version u8, run u64, player u32`，首条消息的等待上限为 5 秒。玩家编号 0 代表监控。服务端核对后续工作负载的运行编号和玩家编号。该检查只能验证数据一致性，压测环境需受信任。

## 迁移步骤与验收

- [x] 1. 统一两端事件和 Dispatcher，保留首次激活、恢复、关闭顺序。
- [x] 2. 移除两端凭据选项、注册表身份字段和相关计费，保留错误令牌拒绝和资源回收。
- [x] 3. 更新握手版本、密钥标签和定长报文。用独立 Node.js 实现生成互操作向量，检查旧版本、篡改及异常长度。
- [x] 4. 迁移 echo 登录与压测身份校验，覆盖登录成功、失败、超时、恢复及未登录限制。
- [x] 5. 同步 README、设计文档和接口契约，运行全量竞态、分层、格式及构建检查。

### 2026-12-15 自验记录

运行环境为 macOS arm64、Go 1.27.4 和 Node.js 24.22.1。跨版本实验分别从 `b7d3a6d` 和迁移工作区编译 `wenetbench`，经本机 TCP 回环连接，客户端预置服务端公钥。

| 客户端 | v4 服务端 | v5 服务端 |
| --- | --- | --- |
| v4 | 回显成功 | `protocol error` |
| v5 | `protocol error` | 回显成功 |

- `go test -count=1 ./...` 和 `go test -race -count=1 ./...` 全部通过。登录前后断链、登录超时、错误令牌、首次激活事件、v4 拒绝及 TCP、WS、WSS、KCP 恢复矩阵在随机顺序下额外通过 3 轮竞态测试。
- 实际运行 echo，TCP 默认模式和 `-auth` 均通过，WS 和 KCP 开启登录、压缩、加密后成功回显超过 1 KiB 的消息。压测集成用例覆盖监控、回显、推送、断线、慢消费和超时报告。
- `FuzzControl` 和 `FuzzDecodeData` 各运行 10 秒，通过。`go vet ./...`、`python3 scripts/check_layers.py`、`gofmt -l .` 和 `git diff --check` 通过。
- `CGO_ENABLED=0` 下对 Linux amd64、Windows amd64 执行 `go build ./...` 交叉编译通过。这两个平台未执行运行时测试。
