//! Working folders (the `coding` feature, apart from bounded file reads): folder access, file reads and search, project and Git endpoints, terminals, change snapshots and review.

#[cfg(feature = "coding")]
pub(crate) mod diff;
#[cfg(feature = "coding")]
pub(crate) mod folder_access;
#[cfg(feature = "coding")]
pub(crate) mod folder_tool;
pub(crate) mod fs;
#[cfg(feature = "coding")]
pub(crate) mod git;
#[cfg(feature = "coding")]
pub(crate) mod git_snapshot;
#[cfg(feature = "coding")]
pub(crate) mod project;
#[cfg(feature = "coding")]
pub(crate) mod terminal;
