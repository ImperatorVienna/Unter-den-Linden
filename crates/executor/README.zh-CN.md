# 会话执行器（当前边界）

`linden-executor` 是 Rust 核心的**最小持久执行循环**。宿主先调用 `SessionStore::admit_inbox`，然后调用 `Executor::run`；每次模型调用为一个 step。执行器先领取 session claim，再按 `SessionStore::promote` 的 steer/queue 规则提升输入，调用注入的 `ModelClient`，将完整 assistant step 写入 SQLite；Responses 已完成的推理项及 Messages 签名/遮蔽思考以协议专属字段持久化，供下一步原样续写；模型产生工具调用时，逐项调用注入的 `ToolExecutor`，持久化工具结果后继续下一次模型 step。

工具适配器可返回 `ToolOutcome::Pause` 创建 permission 或 question 请求。请求等待时保留 claim；宿主展示请求，调用 `SessionStore::resolve_request` 后再运行执行器。permission 答复以 `decision=once` 为准来执行工具（同时接受 `allow`/`deny` 作为内部别名），`reject` 或无效值都会写入拒绝结果且不执行工具；question 的答复原样交给工具适配器。移动目录与压缩属于 inbox control，执行器返回 `AwaitingControl`，宿主验证并调用 `complete_control` 后再运行。

取消或错误释放 claim。已经提升的用户消息仍在历史中，下次运行会重试尚未得到 assistant 回复的模型 step。`ToolExecutor::requires_attempt_guard` 标记的调用（目前路由器中的 MCP 工具）在调用后端**之前**将 `started` 意图写入 SQLite；返回提问时把新请求和 `awaiting` 状态原子落库，下一轮从已保存的请求载荷和回答续接。审批与提问可以连续发生，最多 10 轮。若进程在后端调用与结果/提问落库之间中断，`started` 表示结果不确定，执行器返回 `uncertain tool call; manual reconciliation required`，不会盲目重放；现阶段没有自动对账或重新执行的 UI。未标记的本地工具仍遵循原重试语义，适配器/宿主应自行处理幂等性。**这仍不是恰好一次语义**：远端可能已经执行而本地未知。进程重启时，宿主须确认旧进程已退出并独占数据库，再调用 `resume_after_restart`；消息 ID 重启后仍须全局唯一。

`SessionStore` 新库使用 schema v2；打开 v1 库会创建 `linden_tool_attempt` 并升级到 v2。旧库中已存在请求但没有工具意图记录的 MCP 调用会停止并要求人工核对，避免迁移后重放。MCP 请求的 `requestState` 是不透明续传值，应只在本地持久化并供执行器使用，不应送到日志或 UI。

当前尚未接通的边界：

- `ModelClient::step` 是同步接口，返回聚合后的 `TurnOutput`，trait 自身不提供 token 级事件回调。`model-adapter` 目前可用 `on_event` 把流事件传给宿主；宿主应在阻塞工作线程运行适配器，不能在已有异步运行时里直接嵌套 `block_on`。
- `ModelContext.history` 给出原始 `MessageRecord`；宿主须将历史投影成 protocol 的 `InputMessage`，并处理模型、提供商和网关配置。执行器没有调用真实 HTTP，也没有做协议格式转换。
- 权限策略与自动审批逻辑属于宿主/`ToolExecutor`。执行器只执行适配器发出的 Pause，以及用户答复后的拒绝/继续，不能单独作为沙箱或权限执行点。
- 尚未实现 token 流过程落库、模型用量统计、模型自动重试/退避、会话压缩的具体执行、工具结果截断、跨进程租约和操作级幂等键。错误会向宿主返回；UI 与网络重试策略应在上层定义。

离线验证：`cargo test -p linden-executor --offline`，`cargo clippy -p linden-executor --all-targets --offline -- -D warnings`。测试使用模拟模型和工具，以及真实 SQLite 重开；未使用付费 API 或外部服务。
