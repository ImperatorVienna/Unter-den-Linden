# 网页抓取后端与模型工具

`linden-webfetch` 是通用 HTTP(S) 网页抓取的独立后端，已通过 `crates/engine/src/webfetch_tool.rs` 注册为聊天和工作模式的 `webfetch` 模型工具。CLI 会话权限规则默认要求用户审批，动作名为 `webfetch`，资源是用户提交的完整 URL；`ToolRouter` 在恢复时校验动作、工具名与精确 URL，拒绝错配批准。批准后才调用 `WebFetcher::fetch`，本 crate 仍逐跳独立验证目标及 DNS；没有工作文件夹的聊天也可使用。它与独立的生图、语音或压缩 MCP 服务无关。

输入契约参照旧 `packages/core/src/tool/plugin/webfetch.ts`：`url`、`format`（`text`、`markdown`、`html`，默认 `markdown`）、`timeout`（默认 30 秒，上限 120 秒），响应上限 5 MiB、URL 上限 8 KiB。这里只返回后端 `FetchResponse`，不负责旧版“结果进入托管存储”的行为。HTML 在 `html` 格式下原样返回；在 `text` 和 `markdown` 格式下只做有限文本提取（跳过脚本/样式类元素、保留简易段落换行及少量实体），**不是完整 HTML 转 Markdown**。二进制、非 UTF-8 字符集、压缩响应以及缺少可识别 Content-Type 的响应明确拒绝。

安全边界：只允许 HTTP(S)，拒绝 URL 凭据、片段、localhost/本地域名、IPv4/IPv6 私有及保留地址；DNS 结果为空、超过 64 个地址，或其中只要有一个受限地址，就拒绝。每跳解析后使用仅接受该主机名和已验证地址的专用 DNS 解析器，任何主机名不匹配均失败，不回退系统解析器；最多跟随 5 次重定向，逐跳重新校验。HTTP 客户端不读取代理环境配置、不发送 Cookie/Authorization，并要求 `Accept-Encoding: identity`。错误不包含请求 URL、查询参数、响应正文或 DNS 记录。请求总时长上限涵盖重定向和正文读取；未来调用者可通过取消 `fetch` future 中止请求。格式提取受 5 MiB 输出上限约束。

离线验收（测试仅使用本地假服务/解析器，不连公网）：

```bash
cargo test --offline -p linden-webfetch --lib
cargo clippy --offline -p linden-webfetch --all-targets -- -D warnings
cargo fmt --all --check
```

已用本地假 DNS/HTTP 验证后端 15 项安全测试，聊天与工作装配和精确 URL 审批另有路由测试；未发起公网请求。旧客户端实际审批/结果展示、移动端实机证书和系统 DNS，以及真实公网页面的兼容性仍待验证。同步 `LocalBackend` 适配器在独立线程运行限时 Tokio 请求，并在调用方取消时丢弃请求 future；错误只返回固定类别，不输出带查询参数的 URL。旧版完整结果托管存储与完整 HTML 转 Markdown 尚未复刻。
