use std::collections::HashSet;

use crate::ContextError;

/// Receiver-owned policy for importing serialized context.
///
/// The default preserves legacy import. An allowlist rejects the entire payload
/// if any wire key is not permitted, before any value decoder or migration runs.
/// This policy does not authenticate a peer or make context an identity claim.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ContextImportPolicy {
    keys: Option<HashSet<String>>,
}

impl ContextImportPolicy {
    /// Explicitly allow all remotely serializable keys.
    ///
    /// Use only where every admitted sender is trusted to supply those values.
    pub fn allow_all() -> Self {
        Self::default()
    }

    /// Allow only these wire keys. An empty list denies all nonempty contexts.
    pub fn allow_keys(keys: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            keys: Some(keys.into_iter().map(Into::into).collect()),
        }
    }

    /// Whether a wire key is permitted.
    pub fn allows(&self, key: &str) -> bool {
        self.keys.as_ref().is_none_or(|keys| keys.contains(key))
    }

    /// Combine receiver policies without widening either one's permissions.
    pub fn intersection(&self, other: &Self) -> Self {
        match (&self.keys, &other.keys) {
            (None, _) => other.clone(),
            (_, None) => self.clone(),
            (Some(left), Some(right)) => Self {
                keys: Some(left.intersection(right).cloned().collect()),
            },
        }
    }
}

/// Import failure, keeping policy denial distinct from malformed context.
#[derive(Debug, thiserror::Error)]
pub enum ContextImportError {
    /// A receiver policy rejected a wire key; no values were decoded.
    #[error("remote context key '{key}' is not permitted")]
    Rejected {
        /// Rejected wire key.
        key: String,
    },
    /// Malformed or over-budget context.
    #[error(transparent)]
    Decode(#[from] ContextError),
}
