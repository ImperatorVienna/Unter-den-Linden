# 桌面文件工具

`linden-desktop-tools` 只在 `linden-core/desktop` 编译。它为 `ToolRouter::LocalBackend` 实现 `read`、`write`、`edit`、`glob`、`grep` 与 `linden_document_read`，并提供模型工具的 JSON Schema。宿主须以用户授予的当前会话工作目录同时创建 `DesktopTools::from_workspace_roots` 并调用路由器的 `set_workspace_roots`，再执行这些工具；无工作目录时普通调用一律拒绝；单次目录外审批通过后可使用该次请求明确限定的目录。相对路径从首个工作目录解析；其他已授予目录可用绝对路径访问。注册工具不会跳过路由的审批策略。

- `read` 读取 UTF-8 常规文件；`linden_document_read` 使用独立文档解析器读取小于 50 MB 的文本、PDF、Word、Excel、PowerPoint，仅在 desktop 组装；`write` 原子替换或新建文件，要求父目录已存在；`edit` 默认仅替换唯一匹配，显式 `replace_all` 可替换多处。
- `glob` 返回相对搜索根的匹配文件路径；`grep` 返回匹配行及行号。搜索跳过枚举时观察到的符号链接；并发变化只能访问授权目录句柄所约束的范围。单文件最多 1 MiB，遍历最多 10,000 个条目和 32 层，结果最多 200 条；超过限制时返回 `truncated` 或明确拒绝。
- 文档工具先授权请求路径，再解析真实路径并对不同目标再次授权；外部目录和 `read` 分开确认，最多四轮。恢复时重查目标并拒绝失效批准；Unix 逐路径分量使用 `O_NOFOLLOW` 固定句柄。非 Unix 暂保守拒绝文档模型读取，尚未完成同级抗重解析点竞态。
- 模型专用 `git_status` / `git_diff` 没有注册；独立的宿主 VCS、worktree 与快照 HTTP 路由由 `linden-server` 实现。模型如需执行 Git，在符合下述条件的工作会话里调用 `shell`，由工具路由按完整命令逐次审批。普通无 `.git` 文件夹仍可使用文件工具、会话快照和改动标签。
- 路由层拒绝 `..`、未授权绝对路径及静态符号链接逃逸；后端把路由传入的规范化路径转换为固定目录句柄下的相对路径：常规调用使用会话工作目录句柄，已批准的目录外调用仅为本次操作打开并固定批准目录句柄。读写与搜索都由 `cap-std` 解析，不再沿宿主传来的目标路径访问。写入前重验目标并检查取消；批准前不发生写入。Unix 最终文件读取另使用 `O_NOFOLLOW`，写入用同一父目录句柄中的临时文件加重命名。
- 这只是新核心的独立本机工具后端，尚未接到旧宿主的工具循环、HTTP API 或产品界面。夹具测试已验证校验后把内部目录替换成外部符号链接、把工作目录路径整体移走再换成外部符号链接，以及目录外授权后替换子路径或批准目录的符号链接，均不能把操作重定向至非批准目录。真实宿主接线、跨进程并发攻击、Windows/macOS 实机与平台特定路径语义仍待验证。

## 独立 shell 执行后端

`src/shell.rs` 的 `ShellRunner` 已装配进新核心的 Linux x86_64 **工作模式**模型工具，但只有可信宿主通过 `--host-control stdio` 签发实时主工作根租约、沙箱可用、并通过绝对 `npm_config_git` 提供所选 Git 时才注册。聊天模式、无工作根或缺少上述条件时不注册。旧 Tauri 客户端尚未接这个 FD；本机合成测试通过不等于 1.8.0 客户端或 AppImage 已可用。

模型输入为必填的 `command` 和毫秒 `timeout`；完整命令、超时、工作根、宿主租约和 shell 代际绑定一张只能使用一次的审批卡。即使有通配允许规则，shell 仍逐次要求审批，不支持“始终允许”。宿主撤权会取消并等待在途进程清理。普通 `LocalBackend::invoke` 固定拒绝，只有 `ToolRouter` 专用的已批准载荷路径能执行。

宿主显式传入空环境对象 `{}`；核心不从自己的 PATH 寻找 Git，也不替宿主安装或切换 Git。宿主选中的绝对可执行路径取自 `npm_config_git`；沙箱里的 `git` 包装脚本固定执行该路径，`PATH=/run/linden-git:/usr/bin:/bin`，并设置 `GIT_TERMINAL_PROMPT=0`。旧客户端的内置组件路径 `<components>/git/<version>/launcher/git` 会提供组件根的只读挂载；若组件与用户工作根重叠，工作根最后挂载并保持可写。系统或其他自定义路径仅挂载选中的可执行文件。自定义可执行文件若依赖旁边的额外文件，可能无法在最小沙箱中运行；不回退系统 Git。后端不复制宿主的密钥、代理或登录 shell 环境。

命令最长 16 KiB、输出最多 64 KiB、前台最长 120 秒；Linux x86_64 使用 bubblewrap 固定工作根、隔离网络、清理子进程组。缺少沙箱或其他平台失败关闭。用户手动终端 `/api/pty` 与模型 shell 是不同路径。详细边界和本机验证见 `docs/spec/shell-command.zh-CN.md`。

本机验证：

```bash
npm_config_git=/usr/bin/git cargo test --offline --locked -p linden-desktop-tools
npm_config_git=/usr/bin/git cargo clippy --offline --locked -p linden-desktop-tools --all-targets -- -D warnings
bash tooling/check-platform-capabilities.sh
```

服务器的项目识别、VCS、worktree 和快照也使用宿主给的 Git CLI，并清除继承的 `GIT_*` 环境变量、设置 `GIT_TERMINAL_PROMPT=0`；只读查询不联网。未接入的 Git 安全读取实验已删除。桌面客户端、AppImage 和非 Linux 平台的实际接线与验收仍待后续工作。
