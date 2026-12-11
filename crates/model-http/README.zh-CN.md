# 模型网关 HTTP 传输

`GatewayModelClient::fetch_catalog` 从认证网关的 `/v1/models?category=all` 读取模型 ID、协议、模态和能力。核心启动时用 `--model-origin`、`--model-id`、`--model-protocol` 指定默认模型，并用 `LINDEN_MODEL_BEARER` 鉴权；目录中的其他有效文本模型也可选，后续按网关目录刷新。模型 ID 和协议不由客户端猜测。

流式请求经 `/v1/chat/completions`、`/v1/responses`、`/v1/messages` 发送，由 `linden-protocol` 编解码。Chat Completions 和 Responses 使用 Bearer；Messages 按网关契约使用 `x-api-key` 和 `anthropic-version: 2023-06-01`。请求和响应支持取消，重定向不会携带凭据；远端连接必须是 HTTPS，HTTP 只接受本机回环。目录响应上限为 4 MiB。

本地文本模型由宿主通过 `--local-model-origin` 和 `LINDEN_LOCAL_MODEL_BEARER` 明确提供回环服务。核心只读取该服务的已就绪文本模型，并将调用固定路由到本地 `/v1/chat/completions` 或 `/local/v1/chat/completions`。本地服务不可用时不会转发到云模型。

本 crate 不读取账号文件，也不解析旧应用的模型配置。用本机模拟网关的测试覆盖三种协议、鉴权、目录、取消和重定向；核心的 `cli_gateway_model.rs` 与 `cli_local_model.rs` 覆盖模型切换、目录刷新和本地服务。真实客户端到核心到云端调用记录见客户端集成计划。
