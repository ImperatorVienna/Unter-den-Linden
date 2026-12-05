use crate::model::{
    Diagnostic, DiagnosticCode as Code, ImportError, ImportFormat, ImportOrigin, LocalConfig,
    OAuthOptions, ParsedEntry, ParsedImport, ParsedServer, RemoteConfig, RuntimeOptions, Source,
    SyntaxCode, Transport,
};
use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use serde_json::{Map, Number, Value};
use std::collections::BTreeMap;
use std::fmt;
use url::Url;

const MAX_IMPORT_BYTES: usize = 1_048_576;

struct UniqueValue(Value);

impl<'de> Deserialize<'de> for UniqueValue {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(UniqueVisitor)
    }
}

struct UniqueVisitor;

impl<'de> Visitor<'de> for UniqueVisitor {
    type Value = UniqueValue;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_bool<E: de::Error>(self, value: bool) -> Result<Self::Value, E> {
        Ok(UniqueValue(Value::Bool(value)))
    }
    fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
        Ok(UniqueValue(Value::Number(Number::from(value))))
    }
    fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
        Ok(UniqueValue(Value::Number(Number::from(value))))
    }
    fn visit_f64<E: de::Error>(self, value: f64) -> Result<Self::Value, E> {
        Number::from_f64(value)
            .map(|n| UniqueValue(Value::Number(n)))
            .ok_or_else(|| E::custom("invalid number"))
    }
    fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
        Ok(UniqueValue(Value::String(value.to_owned())))
    }
    fn visit_string<E: de::Error>(self, value: String) -> Result<Self::Value, E> {
        Ok(UniqueValue(Value::String(value)))
    }
    fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(UniqueValue(Value::Null))
    }
    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(UniqueValue(Value::Null))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut values = Vec::new();
        while let Some(value) = seq.next_element::<UniqueValue>()? {
            values.push(value.0);
        }
        Ok(UniqueValue(Value::Array(values)))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut values = Map::new();
        while let Some((key, value)) = map.next_entry::<String, UniqueValue>()? {
            if values.insert(key, value.0).is_some() {
                return Err(de::Error::custom("duplicate key"));
            }
        }
        Ok(UniqueValue(Value::Object(values)))
    }
}

pub fn parse_import(
    format: ImportFormat,
    bytes: &[u8],
    origin: ImportOrigin,
) -> Result<ParsedImport, ImportError> {
    if bytes.len() > MAX_IMPORT_BYTES {
        return Err(ImportError::TooLarge);
    }
    let input = std::str::from_utf8(bytes).map_err(|_| ImportError::InvalidUtf8)?;
    let value = match format {
        ImportFormat::ClaudeJson => parse_json(input)?,
        ImportFormat::OpenCodeJsonc => parse_json(&strip_jsonc(input)?)?,
        ImportFormat::CodexToml => {
            let parsed: toml::Value = toml::from_str(input).map_err(|err: toml::de::Error| {
                let offset = err.span().map_or(0, |span| span.start);
                let (line, column) = position(input, offset);
                ImportError::Syntax {
                    code: SyntaxCode::InvalidToml,
                    line,
                    column,
                }
            })?;
            serde_json::to_value(parsed).map_err(|_| ImportError::InvalidContainer)?
        }
    };
    let root = value.as_object().ok_or(ImportError::InvalidContainer)?;
    let container = match format {
        ImportFormat::ClaudeJson => root.get("mcpServers"),
        ImportFormat::CodexToml => root.get("mcp_servers"),
        ImportFormat::OpenCodeJsonc => root
            .get("mcp")
            .and_then(Value::as_object)
            .and_then(|mcp| mcp.get("servers")),
    }
    .ok_or(ImportError::MissingContainer)?;
    let servers = container.as_object().ok_or(ImportError::InvalidContainer)?;
    let mut entries = Vec::with_capacity(servers.len());
    for (name, value) in servers {
        let source = match format {
            ImportFormat::ClaudeJson => Source::ClaudeJson,
            ImportFormat::CodexToml => Source::CodexToml,
            ImportFormat::OpenCodeJsonc => Source::OpenCodeJsonc,
        };
        entries.push(parse_entry(name, value, source));
    }
    Ok(ParsedImport { origin, entries })
}

fn parse_json(input: &str) -> Result<Value, ImportError> {
    serde_json::from_str::<UniqueValue>(input)
        .map(|value| value.0)
        .map_err(|err| {
            let code = if err.to_string().starts_with("duplicate key") {
                SyntaxCode::DuplicateKey
            } else {
                SyntaxCode::InvalidJson
            };
            ImportError::Syntax {
                code,
                line: err.line(),
                column: err.column(),
            }
        })
}

fn position(input: &str, offset: usize) -> (usize, usize) {
    let prefix = &input[..offset.min(input.len())];
    (
        prefix.bytes().filter(|byte| *byte == b'\n').count() + 1,
        prefix
            .rsplit('\n')
            .next()
            .map_or(1, |last| last.chars().count() + 1),
    )
}

/// Replace comments and trailing commas with spaces so JSON error positions
/// still refer to the user's original line and column. No value is evaluated.
fn strip_jsonc(input: &str) -> Result<String, ImportError> {
    let mut bytes = input.as_bytes().to_vec();
    let mut index = 0;
    let mut quoted = false;
    let mut escaped = false;
    while index < bytes.len() {
        if quoted {
            if escaped {
                escaped = false;
            } else if bytes[index] == b'\\' {
                escaped = true;
            } else if bytes[index] == b'"' {
                quoted = false;
            }
            index += 1;
            continue;
        }
        if bytes[index] == b'"' {
            quoted = true;
            index += 1;
            continue;
        }
        if bytes[index] == b'/' && index + 1 < bytes.len() && bytes[index + 1] == b'/' {
            while index < bytes.len() && bytes[index] != b'\n' {
                bytes[index] = b' ';
                index += 1;
            }
            continue;
        }
        if bytes[index] == b'/' && index + 1 < bytes.len() && bytes[index + 1] == b'*' {
            let start = index;
            bytes[index] = b' ';
            bytes[index + 1] = b' ';
            index += 2;
            let mut closed = false;
            while index + 1 < bytes.len() {
                if bytes[index] == b'*' && bytes[index + 1] == b'/' {
                    bytes[index] = b' ';
                    bytes[index + 1] = b' ';
                    index += 2;
                    closed = true;
                    break;
                }
                if bytes[index] != b'\n' && bytes[index] != b'\r' {
                    bytes[index] = b' ';
                }
                index += 1;
            }
            if !closed {
                let (line, column) = position(input, start);
                return Err(ImportError::Syntax {
                    code: SyntaxCode::UnterminatedComment,
                    line,
                    column,
                });
            }
            continue;
        }
        index += 1;
    }
    if quoted {
        let (line, column) = position(input, bytes.len());
        return Err(ImportError::Syntax {
            code: SyntaxCode::UnterminatedString,
            line,
            column,
        });
    }
    quoted = false;
    escaped = false;
    for index in 0..bytes.len() {
        if quoted {
            if escaped {
                escaped = false;
            } else if bytes[index] == b'\\' {
                escaped = true;
            } else if bytes[index] == b'"' {
                quoted = false;
            }
            continue;
        }
        if bytes[index] == b'"' {
            quoted = true;
            continue;
        }
        if bytes[index] == b',' {
            let mut next = index + 1;
            while next < bytes.len() && bytes[next].is_ascii_whitespace() {
                next += 1;
            }
            if next < bytes.len() && matches!(bytes[next], b'}' | b']') {
                bytes[index] = b' ';
            }
        }
    }
    String::from_utf8(bytes).map_err(|_| ImportError::InvalidUtf8)
}

fn parse_entry(name: &str, value: &Value, source: Source) -> ParsedEntry {
    let mut diagnostics = validate_name(name);
    let Some(object) = value.as_object() else {
        diagnostics.push(Diagnostic::blocked(Code::InvalidType, "server"));
        return ParsedEntry {
            name: name.to_owned(),
            source,
            spec: None,
            diagnostics,
        };
    };
    let spec = match source {
        Source::ClaudeJson => parse_claude(name, object, &mut diagnostics),
        Source::CodexToml => parse_codex(name, object, &mut diagnostics),
        Source::OpenCodeJsonc => parse_opencode(name, object, &mut diagnostics),
        Source::DirectLocal | Source::DirectRemote => None,
    };
    if let Some(candidate) = &spec {
        validate_limits(candidate, &mut diagnostics);
    }
    ParsedEntry {
        name: name.to_owned(),
        source,
        spec,
        diagnostics,
    }
}

pub(crate) fn validate_name(name: &str) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        diagnostics.push(Diagnostic::blocked(Code::InvalidName, "name"));
    }
    if name.starts_with("linden_") || matches!(name, "__proto__" | "constructor" | "prototype") {
        diagnostics.push(Diagnostic::blocked(Code::ReservedName, "name"));
    }
    diagnostics
}

fn unsupported_fields(
    object: &Map<String, Value>,
    allowed: &[&str],
    diagnostics: &mut Vec<Diagnostic>,
) {
    if object.keys().any(|key| !allowed.contains(&key.as_str())) {
        diagnostics.push(Diagnostic::blocked(
            Code::UnsupportedField,
            "unsupported_field",
        ));
    }
}

fn reject_present(object: &Map<String, Value>, fields: &[&str], diagnostics: &mut Vec<Diagnostic>) {
    for field in fields {
        if object.contains_key(*field) {
            diagnostics.push(Diagnostic::blocked(Code::FieldConflict, field));
        }
    }
}

fn string(
    object: &Map<String, Value>,
    field: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<String> {
    match object.get(field) {
        Some(Value::String(value)) => Some(value.clone()),
        Some(_) => {
            diagnostics.push(Diagnostic::blocked(Code::InvalidType, field));
            None
        }
        None => None,
    }
}

fn required_string(
    object: &Map<String, Value>,
    field: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<String> {
    let value = string(object, field, diagnostics);
    if value.is_none() && !object.contains_key(field) {
        diagnostics.push(Diagnostic::blocked(Code::MissingRequired, field));
    }
    value
}

fn boolean(
    object: &Map<String, Value>,
    field: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<bool> {
    match object.get(field) {
        Some(Value::Bool(value)) => Some(*value),
        Some(_) => {
            diagnostics.push(Diagnostic::blocked(Code::InvalidType, field));
            None
        }
        None => None,
    }
}

fn string_array(
    object: &Map<String, Value>,
    field: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<Vec<String>> {
    match object.get(field) {
        Some(Value::Array(items)) => {
            let mut values = Vec::new();
            for item in items {
                if let Some(value) = item.as_str() {
                    values.push(value.to_owned());
                } else {
                    diagnostics.push(Diagnostic::blocked(Code::InvalidType, field));
                    return None;
                }
            }
            Some(values)
        }
        Some(_) => {
            diagnostics.push(Diagnostic::blocked(Code::InvalidType, field));
            None
        }
        None => None,
    }
}

fn string_map(
    object: &Map<String, Value>,
    field: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> BTreeMap<String, String> {
    match object.get(field) {
        Some(Value::Object(items)) => {
            let mut result = BTreeMap::new();
            for (key, value) in items {
                if let Some(value) = value.as_str() {
                    result.insert(key.clone(), value.to_owned());
                } else {
                    diagnostics.push(Diagnostic::blocked(Code::InvalidType, field));
                }
            }
            result
        }
        Some(_) => {
            diagnostics.push(Diagnostic::blocked(Code::InvalidType, field));
            BTreeMap::new()
        }
        None => BTreeMap::new(),
    }
}

fn positive_integer(
    object: &Map<String, Value>,
    field: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<u64> {
    match object.get(field) {
        Some(Value::Number(value)) => match value.as_u64() {
            Some(number) if number > 0 => Some(number),
            _ => {
                diagnostics.push(Diagnostic::blocked(Code::InvalidType, field));
                None
            }
        },
        Some(_) => {
            diagnostics.push(Diagnostic::blocked(Code::InvalidType, field));
            None
        }
        None => None,
    }
}

pub(crate) fn validate_url(value: &str, field: &str, diagnostics: &mut Vec<Diagnostic>) {
    if value.contains("${") || value.contains("{env:") {
        diagnostics.push(Diagnostic::blocked(Code::UnresolvedReference, field));
        return;
    }
    match Url::parse(value) {
        Ok(url)
            if matches!(url.scheme(), "http" | "https")
                && url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none() => {}
        _ => diagnostics.push(Diagnostic::blocked(Code::InvalidUrl, field)),
    }
}

fn parse_oauth(
    object: &Map<String, Value>,
    source: Source,
    diagnostics: &mut Vec<Diagnostic>,
) -> (Option<OAuthOptions>, bool) {
    match object.get("oauth") {
        None => (None, false),
        Some(Value::Bool(false)) if source == Source::OpenCodeJsonc => (None, true),
        Some(Value::Object(fields)) => {
            let mut oauth = OAuthOptions::default();
            match source {
                Source::ClaudeJson => {
                    unsupported_fields(
                        fields,
                        &[
                            "clientId",
                            "callbackPort",
                            "authServerMetadataUrl",
                            "scopes",
                        ],
                        diagnostics,
                    );
                    oauth.client_id = string(fields, "clientId", diagnostics);
                    oauth.callback_port = port(fields, "callbackPort", diagnostics);
                    oauth.auth_server_metadata_url =
                        string(fields, "authServerMetadataUrl", diagnostics);
                    oauth.scopes = string_array(fields, "scopes", diagnostics).unwrap_or_default();
                }
                Source::CodexToml => {
                    unsupported_fields(
                        fields,
                        &[
                            "client_id",
                            "client_secret",
                            "callback_port",
                            "callback_url",
                            "scopes",
                        ],
                        diagnostics,
                    );
                    oauth.client_id = string(fields, "client_id", diagnostics);
                    oauth.client_secret = string(fields, "client_secret", diagnostics);
                    oauth.callback_port = port(fields, "callback_port", diagnostics);
                    oauth.callback_url = string(fields, "callback_url", diagnostics);
                    oauth.scopes = string_array(fields, "scopes", diagnostics).unwrap_or_default();
                }
                Source::OpenCodeJsonc => {
                    unsupported_fields(
                        fields,
                        &[
                            "client_id",
                            "client_secret",
                            "scope",
                            "callback_port",
                            "redirect_uri",
                            "auth_server_metadata_url",
                        ],
                        diagnostics,
                    );
                    oauth.client_id = string(fields, "client_id", diagnostics);
                    oauth.client_secret = string(fields, "client_secret", diagnostics);
                    oauth.scope = string(fields, "scope", diagnostics);
                    oauth.callback_port = port(fields, "callback_port", diagnostics);
                    oauth.redirect_uri = string(fields, "redirect_uri", diagnostics);
                    oauth.auth_server_metadata_url =
                        string(fields, "auth_server_metadata_url", diagnostics);
                }
                Source::DirectLocal | Source::DirectRemote => unreachable!(),
            }
            for value in [
                &oauth.callback_url,
                &oauth.redirect_uri,
                &oauth.auth_server_metadata_url,
            ]
            .into_iter()
            .flatten()
            {
                validate_url(value, "oauth.url", diagnostics);
            }
            (Some(oauth), false)
        }
        Some(_) => {
            diagnostics.push(Diagnostic::blocked(Code::InvalidType, "oauth"));
            (None, false)
        }
    }
}

fn port(
    object: &Map<String, Value>,
    field: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<u16> {
    positive_integer(object, field, diagnostics).and_then(|value| {
        u16::try_from(value).ok().or_else(|| {
            diagnostics.push(Diagnostic::blocked(Code::InvalidType, field));
            None
        })
    })
}

fn local_spec(
    name: &str,
    source: Source,
    enabled: bool,
    local: LocalConfig,
    runtime: RuntimeOptions,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<ParsedServer> {
    if local.command.trim().is_empty() {
        diagnostics.push(Diagnostic::blocked(Code::MissingRequired, "command"));
    }
    Some(ParsedServer {
        id: name.to_owned(),
        source,
        enabled,
        transport: Transport::Stdio,
        local: Some(local),
        remote: None,
        runtime,
    })
}

fn remote_spec(
    name: &str,
    source: Source,
    enabled: bool,
    transport: Transport,
    remote: RemoteConfig,
    runtime: RuntimeOptions,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<ParsedServer> {
    validate_url(&remote.url, "url", diagnostics);
    Some(ParsedServer {
        id: name.to_owned(),
        source,
        enabled,
        transport,
        local: None,
        remote: Some(remote),
        runtime,
    })
}

fn parse_claude(
    name: &str,
    object: &Map<String, Value>,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<ParsedServer> {
    unsupported_fields(
        object,
        &["type", "command", "args", "env", "url", "headers", "oauth"],
        diagnostics,
    );
    let kind = string(object, "type", diagnostics);
    if object.contains_key("command") && object.contains_key("url") {
        diagnostics.push(Diagnostic::blocked(Code::FieldConflict, "command/url"));
    }
    match kind.as_deref() {
        None if object.contains_key("url") => {
            diagnostics.push(Diagnostic::blocked(Code::MissingRequired, "type"));
            None
        }
        None | Some("stdio") => {
            reject_present(object, &["headers", "oauth"], diagnostics);
            let command = required_string(object, "command", diagnostics)?;
            let args = string_array(object, "args", diagnostics).unwrap_or_default();
            let environment = string_map(object, "env", diagnostics);
            local_spec(
                name,
                Source::ClaudeJson,
                true,
                LocalConfig {
                    command,
                    args,
                    cwd: None,
                    environment,
                    inherit_environment: Vec::new(),
                },
                RuntimeOptions::default(),
                diagnostics,
            )
        }
        Some("http") | Some("streamable-http") | Some("sse") => {
            reject_present(object, &["args", "env"], diagnostics);
            let url = required_string(object, "url", diagnostics)?;
            let headers = string_map(object, "headers", diagnostics);
            let (oauth, oauth_disabled) = parse_oauth(object, Source::ClaudeJson, diagnostics);
            let transport = if kind.as_deref() == Some("sse") {
                Transport::LegacySse
            } else {
                Transport::StreamableHttp
            };
            remote_spec(
                name,
                Source::ClaudeJson,
                true,
                transport,
                RemoteConfig {
                    url,
                    headers,
                    environment_headers: BTreeMap::new(),
                    bearer_token_env_var: None,
                    oauth,
                    oauth_disabled,
                },
                RuntimeOptions::default(),
                diagnostics,
            )
        }
        Some(_) => {
            diagnostics.push(Diagnostic::blocked(Code::UnsupportedField, "type"));
            None
        }
    }
}

fn parse_codex(
    name: &str,
    object: &Map<String, Value>,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<ParsedServer> {
    unsupported_fields(
        object,
        &[
            "command",
            "args",
            "env",
            "env_vars",
            "cwd",
            "url",
            "http_headers",
            "env_http_headers",
            "bearer_token_env_var",
            "enabled",
            "startup_timeout_sec",
            "tool_timeout_sec",
            "oauth",
            "scopes",
        ],
        diagnostics,
    );
    let enabled = boolean(object, "enabled", diagnostics).unwrap_or(true);
    let runtime = RuntimeOptions {
        startup_timeout_ms: seconds_to_millis(object, "startup_timeout_sec", diagnostics),
        tool_timeout_ms: seconds_to_millis(object, "tool_timeout_sec", diagnostics),
        ..RuntimeOptions::default()
    };
    if object.contains_key("command") && object.contains_key("url") {
        diagnostics.push(Diagnostic::blocked(Code::FieldConflict, "command/url"));
    }
    if object.contains_key("command") {
        reject_present(
            object,
            &[
                "http_headers",
                "env_http_headers",
                "bearer_token_env_var",
                "oauth",
                "scopes",
            ],
            diagnostics,
        );
        let command = required_string(object, "command", diagnostics)?;
        let args = string_array(object, "args", diagnostics).unwrap_or_default();
        let environment = string_map(object, "env", diagnostics);
        let inherit_environment = string_array(object, "env_vars", diagnostics).unwrap_or_default();
        let cwd = string(object, "cwd", diagnostics);
        local_spec(
            name,
            Source::CodexToml,
            enabled,
            LocalConfig {
                command,
                args,
                cwd,
                environment,
                inherit_environment,
            },
            runtime,
            diagnostics,
        )
    } else if object.contains_key("url") {
        reject_present(object, &["args", "env", "env_vars", "cwd"], diagnostics);
        let url = required_string(object, "url", diagnostics)?;
        let headers = string_map(object, "http_headers", diagnostics);
        let environment_headers = string_map(object, "env_http_headers", diagnostics);
        let bearer_token_env_var = string(object, "bearer_token_env_var", diagnostics);
        let (mut oauth, oauth_disabled) = parse_oauth(object, Source::CodexToml, diagnostics);
        if object.contains_key("scopes") {
            let scopes = string_array(object, "scopes", diagnostics).unwrap_or_default();
            if oauth
                .as_ref()
                .is_some_and(|config| !config.scopes.is_empty())
            {
                diagnostics.push(Diagnostic::blocked(
                    Code::FieldConflict,
                    "scopes/oauth.scopes",
                ));
            } else {
                oauth.get_or_insert_with(OAuthOptions::default).scopes = scopes;
            }
        }
        remote_spec(
            name,
            Source::CodexToml,
            enabled,
            Transport::StreamableHttp,
            RemoteConfig {
                url,
                headers,
                environment_headers,
                bearer_token_env_var,
                oauth,
                oauth_disabled,
            },
            runtime,
            diagnostics,
        )
    } else {
        diagnostics.push(Diagnostic::blocked(Code::MissingRequired, "command/url"));
        None
    }
}

fn seconds_to_millis(
    object: &Map<String, Value>,
    field: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<u64> {
    positive_integer(object, field, diagnostics).and_then(|value| {
        value.checked_mul(1000).or_else(|| {
            diagnostics.push(Diagnostic::blocked(Code::InvalidType, field));
            None
        })
    })
}

fn parse_opencode(
    name: &str,
    object: &Map<String, Value>,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<ParsedServer> {
    unsupported_fields(
        object,
        &[
            "type",
            "command",
            "cwd",
            "environment",
            "url",
            "headers",
            "oauth",
            "disabled",
            "codemode",
            "timeout",
            "protocol",
        ],
        diagnostics,
    );
    let kind = required_string(object, "type", diagnostics)?;
    let enabled = !boolean(object, "disabled", diagnostics).unwrap_or(false);
    let runtime = legacy_runtime(object, diagnostics);
    match kind.as_str() {
        "local" => {
            reject_present(object, &["headers", "oauth"], diagnostics);
            if object.contains_key("url") {
                diagnostics.push(Diagnostic::blocked(Code::FieldConflict, "url"));
            }
            let mut command = string_array(object, "command", diagnostics).unwrap_or_default();
            if command.is_empty() {
                diagnostics.push(Diagnostic::blocked(Code::MissingRequired, "command"));
                return None;
            }
            let program = command.remove(0);
            let cwd = string(object, "cwd", diagnostics);
            let environment = string_map(object, "environment", diagnostics);
            local_spec(
                name,
                Source::OpenCodeJsonc,
                enabled,
                LocalConfig {
                    command: program,
                    args: command,
                    cwd,
                    environment,
                    inherit_environment: Vec::new(),
                },
                runtime,
                diagnostics,
            )
        }
        "remote" => {
            reject_present(object, &["cwd", "environment"], diagnostics);
            if object.contains_key("command") {
                diagnostics.push(Diagnostic::blocked(Code::FieldConflict, "command"));
            }
            let url = required_string(object, "url", diagnostics)?;
            let headers = string_map(object, "headers", diagnostics);
            let (oauth, oauth_disabled) = parse_oauth(object, Source::OpenCodeJsonc, diagnostics);
            remote_spec(
                name,
                Source::OpenCodeJsonc,
                enabled,
                Transport::StreamableHttp,
                RemoteConfig {
                    url,
                    headers,
                    environment_headers: BTreeMap::new(),
                    bearer_token_env_var: None,
                    oauth,
                    oauth_disabled,
                },
                runtime,
                diagnostics,
            )
        }
        _ => {
            diagnostics.push(Diagnostic::blocked(Code::UnsupportedField, "type"));
            None
        }
    }
}

fn legacy_runtime(
    object: &Map<String, Value>,
    diagnostics: &mut Vec<Diagnostic>,
) -> RuntimeOptions {
    let mut runtime = RuntimeOptions {
        codemode: boolean(object, "codemode", diagnostics),
        ..RuntimeOptions::default()
    };
    if let Some(protocol) = string(object, "protocol", diagnostics) {
        if matches!(protocol.as_str(), "legacy" | "auto" | "2026-07-28") {
            runtime.protocol = Some(protocol);
        } else {
            diagnostics.push(Diagnostic::blocked(Code::UnsupportedField, "protocol"));
        }
    }
    match object.get("timeout") {
        Some(Value::Object(timeout)) => {
            unsupported_fields(timeout, &["startup", "catalog", "execution"], diagnostics);
            runtime.startup_timeout_ms = positive_integer(timeout, "startup", diagnostics);
            runtime.catalog_timeout_ms = positive_integer(timeout, "catalog", diagnostics);
            runtime.tool_timeout_ms = positive_integer(timeout, "execution", diagnostics);
        }
        Some(_) => diagnostics.push(Diagnostic::blocked(Code::InvalidType, "timeout")),
        None => {}
    }
    runtime
}

/// Bounds shared by file import and direct-entry adapters. These mirror the
/// existing Linden UI's service-name, command, URL and key/value limits.
pub(crate) fn validate_limits(spec: &ParsedServer, diagnostics: &mut Vec<Diagnostic>) {
    let too_long = |value: &str, max: usize| value.encode_utf16().count() > max;
    if let Some(local) = &spec.local {
        if too_long(&local.command, 8192) || local.args.iter().any(|arg| too_long(arg, 8192)) {
            diagnostics.push(Diagnostic::blocked(Code::LimitExceeded, "command"));
        }
        if local.args.len() >= 100 {
            diagnostics.push(Diagnostic::blocked(Code::LimitExceeded, "args"));
        }
        if local.cwd.as_deref().is_some_and(|cwd| too_long(cwd, 4096)) {
            diagnostics.push(Diagnostic::blocked(Code::LimitExceeded, "cwd"));
        }
        if invalid_pairs(&local.environment) {
            diagnostics.push(Diagnostic::blocked(Code::LimitExceeded, "environment"));
        }
        if local
            .inherit_environment
            .iter()
            .any(|name| name.is_empty() || too_long(name, 128))
        {
            diagnostics.push(Diagnostic::blocked(Code::LimitExceeded, "env_vars"));
        }
    }
    if let Some(remote) = &spec.remote {
        if too_long(&remote.url, 4096) {
            diagnostics.push(Diagnostic::blocked(Code::LimitExceeded, "url"));
        }
        if invalid_pairs(&remote.headers) || invalid_pairs(&remote.environment_headers) {
            diagnostics.push(Diagnostic::blocked(Code::LimitExceeded, "headers"));
        }
        if remote
            .bearer_token_env_var
            .as_deref()
            .is_some_and(|name| name.is_empty() || too_long(name, 128))
        {
            diagnostics.push(Diagnostic::blocked(
                Code::LimitExceeded,
                "bearer_token_env_var",
            ));
        }
        if let Some(oauth) = &remote.oauth {
            if oauth
                .client_id
                .as_deref()
                .is_some_and(|value| too_long(value, 1024))
                || oauth
                    .client_secret
                    .as_deref()
                    .is_some_and(|value| too_long(value, 8192))
                || oauth
                    .scope
                    .as_deref()
                    .is_some_and(|value| too_long(value, 2048))
                || oauth.scopes.iter().any(|scope| too_long(scope, 2048))
            {
                diagnostics.push(Diagnostic::blocked(Code::LimitExceeded, "oauth"));
            }
        }
    }
}

fn invalid_pairs(pairs: &BTreeMap<String, String>) -> bool {
    pairs.iter().any(|(key, value)| {
        key.is_empty() || key.encode_utf16().count() > 128 || value.encode_utf16().count() > 8192
    })
}
