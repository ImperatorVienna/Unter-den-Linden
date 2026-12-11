//! Who may use a folder through the file, Git and terminal routes.
//!
//! The API trusts only the host's current lease on the folder or one of its
//! parents. The host grants it over the control channel and revokes it when
//! the conversation no longer works there.

use crate::{ApiError, ServerState};
use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Access {
    /// A current host lease is required.
    Lease,
}

impl<S: Send + Sync> FromRequestParts<S> for Access {
    type Rejection = Infallible;

    async fn from_request_parts(_parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(Access::Lease)
    }
}

/// The nearest leased folder at or above `directory`, with its lease ID.
pub(crate) fn leased_root(
    state: &ServerState,
    directory: &Path,
) -> Result<(PathBuf, Uuid), ApiError> {
    let grants = state
        .pre_session_work_grants
        .as_ref()
        .ok_or_else(|| ApiError::unavailable_reason("Folder access requires a host lease"))?;
    directory
        .ancestors()
        .find_map(|root| grants.current_grant(root).map(|id| (root.to_owned(), id)))
        .ok_or_else(|| ApiError::unavailable_reason("Folder has no host lease"))
}
