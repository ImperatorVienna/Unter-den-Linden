//! Model catalog, pure wire encoders, and incremental stream decoders.
//! The caller owns credentials and an injected HTTP transport.

mod catalog;
mod output;
mod request;
mod stream;

pub use catalog::{
    Catalog, CatalogError, CatalogModel, GatewayRoute, NonTextModel, ReasoningLevel, TextModel,
    TextProtocol, REASONING_PARAM_KEYS,
};
pub use output::{
    OutputEvent, OutputPart, ReasoningContinuation, TurnCollector, TurnOutput, Usage,
};
pub use request::{
    encode_request, estimate_tool_wire, resolve_context_updates, CodecError, ContentPart,
    ContextUpdates, EncodedRequest, Media, MediaKind, Message, Role, ToolChoice, ToolDefinition,
    ToolResult, ToolWireEstimate, TurnRequest, INLINE_TOOLS_BETA,
};
pub use stream::StreamDecoder;
