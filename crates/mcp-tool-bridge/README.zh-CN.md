# MCP 工具调用接线（2026-11-14）

`McpToolBridge` 是 `linden-tool-router::McpBackend` 的真实实现。宿主在异步运行时构造它，并通过 `runtime()` 注册、连接、刷新 MCP 服务；执行器的同步 `ToolExecutor::execute` 必须放在 `spawn_blocking` 等阻塞工作线程。桥接层把路由器颁发的 `InvocationTicket` 限定在当前 Tokio 任务，运行时自己的 `ToolAuthorizer` 只批准一次且精确核对服务、工具与参数。直接调用公开的 `McpRuntime::call_tool` 没有该作用域，仍会拒绝。票据的所有克隆共享一次性占用位；取消或失败后不能用同一票据重放。

模型每个 step 前，宿主可调用 `McpToolBridge::tools_for_model_step().await`。它只检查该桥接实例允许、已连接且启用的服务（未设置允许列表时为全部此类服务）：目录尚有效时复用该服务的快照，收到 `notifications/tools/list_changed` 或默认五分钟重检期届满时并发刷新 `tools/list`；返回按服务 ID 分组的原始工具名、定义和目录修订号。未连接或发现失败的服务单列为错误，**不返回该服务以前缓存的工具**。禁用服务不出现在结果中。`notifications/tools/list_changed` 会标记旧目录；通知与刷新响应并发时最多重试三次，仍变化则将该服务标为发现失败。方法返回后才到达的通知由下一步处理；调用工具时运行时还会重新检查过期标志。此前已连接且失联的服务，仅在该会话获准使用它的模型 step 中、退避到期后尝试重连并重新发现工具；读取状态及未授权步骤不触发重连。初次未连接的服务仍需宿主显式连接。此 API 不决定模型侧工具命名。

`linden-server` 现在在每个模型 step 前调用此 API，并把当前服务目录同步到模型工具定义与 `ToolRouter`；发现失败的服务不沿用旧工具列表。服务端 HTTP 已接通审批与 MCP 表单回答，且对公开请求列表及 SSE 事件隐藏 `requestState`。具体的前端 MCP 表单提问渲染和账号配置入口仍待接入，不能把核心层测试当成客户端实机验收。

完成结果先在执行器中原样保存 MCP `content`、`structuredContent` 和 `isError`。下一轮模型历史由 `crates/model-adapter` 投影：普通纯文本结果保持原有 JSON 文本形态；含图片的结果把 MCP 文本和受限 PNG/JPEG/GIF/WebP 图片转为协议媒体块，`structuredContent`（包括显式 `null`）作为有界文字保留，`isError` 同时保留为工具结果错误标记及可见文字。图片要求规范 Base64、匹配的文件头，单项编码最多 8 MiB、所有图片解码后合计最多 16 MiB；混合的其他内容块转为有界文字，过大或不支持的媒体显式失败，不把整份含 Base64 的 MCP JSON 再作为文字送给模型。此处只核验图片头部，不宣称完整图片解码；三协议的模型 wire 由 `crates/protocol` 编码。`crates/model-adapter/tests/mcp_media_result.rs` 用本机假 MCP 结果、临时 SQLite 和假网关覆盖下一轮 Chat Completions、Responses、Messages 图片投影及错误语义，不是第三方服务实测。rmcp 3.10.0 的 `InputRequired`（MCP 2026-07-28）会转成持久 `question` 请求；宿主用 `SessionStore::resolve_request` 提交 `{"inputResponses":{"<服务端请求键>":{"action":"accept","content":{...}}}}`，执行器用保存的 `requestState` 与原参数续接。只有携带非空状态且请求项均为表单型 elicitation 时才开放此路径；答复键必须与请求键完全一致，`accept` 必须有对象形 `content`，`decline`/`cancel` 不得带 `content`。缺状态、仅状态无表单、URL 型 elicitation、sampling/roots、远程 Task 等都返回明确错误，绝不把第一次工具调用当作可安全重试。审批后进入提问无需再次审批；每一轮颁发新的单次票据。HTTP 服务先尝试 `server/discover` 的 2026-07-28 版本，旧服务回退到 2025-11-25 初始化。旧 HTTP+SSE 仍按旧协议运行，不能宣称支持其 MRTR。

执行器在调用可能有副作用的 MCP 工具之前持久化意图；进程若在调用与结果落库之间中断，恢复时停止并要求人工核对，不重复发送。此处不保证恰好一次或远端事务完成状态。`requestState` 视为不透明且可能敏感：不解析、不写日志，HTTP 事件和请求列表向 UI 输出时必须隐藏，只有本地执行器读取。

测试使用本机模拟的 Streamable HTTP MCP 服务验证审批、提问、SQLite 关闭重开与新连接继续、含特殊字符的不透明状态原样续接、缺状态、URL 型请求和错误回答均不重放；不使用公网服务或真实账户。运行：

```sh
cargo test -p linden-mcp-tool-bridge --offline
cargo clippy -p linden-mcp-tool-bridge --all-targets --offline -- -D warnings
```

该包提供后端接线；前端表单渲染、人工对账和真实客户端兼容性验收仍待完成。
