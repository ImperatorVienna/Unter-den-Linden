//! One conversation's content: its files, Markdown export, references to other conversations, transfer (export and import), and title.

#[cfg(feature = "coding")]
pub(crate) mod files;
pub(crate) mod markdown;
pub(crate) mod reference;
pub(crate) mod title;
pub(crate) mod transfer;
