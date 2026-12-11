//! Store-bound approval identity. Only committed declarations use this path.
//! The random config reference salts the digest so no command, URL, header,
//! environment value, or OAuth write ID is exposed through a status payload.

use crate::store::{ConfigDestination, ConfigScope, ServiceReference};
use linden_mcp_runtime::{McpProtocolMode, ServerSpec, TransportSpec};
use sha2::{Digest, Sha256};

fn bytes(hash: &mut Sha256, value: &[u8]) {
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value);
}

fn field(hash: &mut Sha256, value: &str) {
    bytes(hash, value.as_bytes());
}

#[cfg(feature = "desktop-stdio")]
fn fields<I, S>(hash: &mut Sha256, values: I)
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    for value in values {
        field(hash, value.as_ref());
    }
}

/// The prefix is kept stable across process restart and reconnect, while the
/// runtime still appends an epoch and catalogue revision for one-time tickets.
/// Replacing or recreating a service rotates the store's random config ref.
pub(crate) fn registration_id(
    scope: &ConfigScope,
    reference: &ServiceReference,
    spec: &ServerSpec,
    oauth_write_id: Option<&str>,
) -> String {
    let mut hash = Sha256::new();
    field(&mut hash, "linden-mcp-persisted-approval-v1");
    field(&mut hash, &scope.profile_id);
    match &scope.destination {
        ConfigDestination::Account => field(&mut hash, "account"),
        ConfigDestination::Project { project_id } => {
            field(&mut hash, "project");
            field(&mut hash, project_id);
        }
    }
    field(&mut hash, &reference.config_ref);
    field(&mut hash, &reference.authorization_id);
    field(&mut hash, &spec.id);
    field(
        &mut hash,
        match spec.protocol_mode {
            McpProtocolMode::Auto => "auto",
            McpProtocolMode::Require2026July28 => "2026-07-28",
        },
    );
    match &spec.transport {
        #[cfg(feature = "desktop-stdio")]
        TransportSpec::Stdio {
            program,
            args,
            cwd,
            environment,
        } => {
            field(&mut hash, "stdio");
            field(&mut hash, program);
            field(&mut hash, &args.len().to_string());
            fields(&mut hash, args);
            match cwd {
                Some(path) => {
                    field(&mut hash, "cwd");
                    bytes(&mut hash, path.as_os_str().as_encoded_bytes());
                }
                None => field(&mut hash, "no-cwd"),
            }
            field(&mut hash, &environment.len().to_string());
            for (name, value) in environment {
                field(&mut hash, name);
                field(&mut hash, value);
            }
        }
        TransportSpec::StreamableHttp { url, headers }
        | TransportSpec::StreamableHttpOAuth { url, headers, .. }
        | TransportSpec::StreamableHttpOAuthPending { url, headers }
        | TransportSpec::LegacySse { url, headers } => {
            let transport = match &spec.transport {
                TransportSpec::LegacySse { .. } => "sse",
                TransportSpec::StreamableHttpOAuth { .. } => "http-oauth",
                TransportSpec::StreamableHttpOAuthPending { .. } => "http-oauth-pending",
                _ => "http",
            };
            field(&mut hash, transport);
            field(&mut hash, url);
            field(&mut hash, &headers.len().to_string());
            for (name, value) in headers {
                field(&mut hash, name);
                field(&mut hash, value);
            }
        }
    }
    match oauth_write_id {
        Some(id) => {
            field(&mut hash, "oauth-write");
            field(&mut hash, id);
        }
        None => field(&mut hash, "no-oauth-write"),
    }
    format!("p{:x}", hash.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn scope() -> ConfigScope {
        ConfigScope {
            profile_id: "account".into(),
            destination: ConfigDestination::Account,
        }
    }

    fn reference() -> ServiceReference {
        ServiceReference {
            config_ref: "fixture-random-configuration-ref".into(),
            authorization_id: "fixture-random-authorization-id".into(),
        }
    }

    #[test]
    fn authorization_generation_and_resolved_headers_rotate_digest() {
        let mut spec = ServerSpec::new(
            "demo",
            TransportSpec::StreamableHttp {
                url: "http://127.0.0.1:9/mcp".into(),
                headers: BTreeMap::from([("authorization".into(), "Bearer first".into())]),
            },
        );
        let first = registration_id(&scope(), &reference(), &spec, Some("credential-write-a"));
        assert_eq!(
            first,
            registration_id(&scope(), &reference(), &spec, Some("credential-write-a"))
        );
        assert_ne!(
            first,
            registration_id(&scope(), &reference(), &spec, Some("credential-write-b"))
        );
        assert_ne!(first, registration_id(&scope(), &reference(), &spec, None));
        if let TransportSpec::StreamableHttp { headers, .. } = &mut spec.transport {
            headers.insert("authorization".into(), "Bearer second".into());
        }
        assert_ne!(
            first,
            registration_id(&scope(), &reference(), &spec, Some("credential-write-a"))
        );
    }

    #[cfg(feature = "desktop-stdio")]
    #[test]
    fn resolved_command_arguments_and_environment_rotate_digest() {
        let mut spec = ServerSpec::new(
            "demo",
            TransportSpec::Stdio {
                program: "runner-a".into(),
                args: vec!["--safe".into()],
                cwd: None,
                environment: BTreeMap::from([("TOKEN".into(), "one".into())]),
            },
        );
        let first = registration_id(&scope(), &reference(), &spec, None);
        if let TransportSpec::Stdio { program, .. } = &mut spec.transport {
            *program = "runner-b".into();
        }
        assert_ne!(first, registration_id(&scope(), &reference(), &spec, None));
        if let TransportSpec::Stdio { program, args, .. } = &mut spec.transport {
            *program = "runner-a".into();
            args.push("--other".into());
        }
        assert_ne!(first, registration_id(&scope(), &reference(), &spec, None));
        if let TransportSpec::Stdio {
            args, environment, ..
        } = &mut spec.transport
        {
            args.pop();
            environment.insert("TOKEN".into(), "two".into());
        }
        assert_ne!(first, registration_id(&scope(), &reference(), &spec, None));
    }
}
