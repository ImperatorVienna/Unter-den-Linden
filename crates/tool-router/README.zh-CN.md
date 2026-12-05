# 工具路由与请求边界（2026-11-15）

本包实现 `linden-executor::ToolExecutor` 的同步授权边界。模型只看到已注册的工具；MCP 工具内部按服务 ID 与原始工具名识别，`replace_mcp_tools` 原子刷新注册项。未知工具、名称冲突、未授予的路径或服务不会进入后端。

`ApprovalPolicy` 对普通工具动作返回 `Allow`、`Ask` 或 `Deny`；拒绝优先于已有的批准答复。原生 `question` 可在手动审批模式下先询问是否允许提问，再展示表单；两轮请求分别持久化，不会重做模型步骤。MCP 工具通过一次性 `InvocationTicket` 调用运行时，审批后撤销服务授权仍会拒绝执行。具有不确定副作用的调用在执行器中留下持久尝试记录，崩溃后不会自动重放。

本地文件工具按会话设置经过用户授权的工作目录。相对路径落在第一个根目录下；绝对路径及符号链接先规范化，`..` 被拒绝。已授权目录内的操作还要经过对应工具动作的审批规则。目录外路径只有在宿主实现 `decide_external_directory` 时才可能使用；默认策略一律拒绝。旧宿主在访问前先产生 `external_directory` 请求，资源精确为目标父目录或目标目录的 `/*`。批准后只针对当前调用进入 `LocalBackend::invoke_external`，由后端打开限定目录的固定句柄；本对话记住授权则由宿主更新该会话的工作目录规则，其他会话不共享。手动审批模式还会接着询问 `read` 等具体工具动作，两个批准均需完成才执行。

`WorkspaceAccess::ExistingPath` 仅接受已存在的路径；`CreatablePath` 允许已有目标或父目录已存在的新文件。路由器给后端传规范化路径，后端必须用其固定目录句柄再次约束目标。`crates/desktop-tools` 使用 `cap-std`，包含替换符号链接的回归测试。路径检查与真实文件打开之间仍可能发生目录重命名等竞态，不能将这一层称为操作系统级沙箱。

验证：

```sh
cargo test --offline -p linden-tool-router
cargo clippy --offline -p linden-tool-router --all-targets -- -D warnings
```

上述测试只用本地夹具；不连接公网 MCP 或真实账号。
