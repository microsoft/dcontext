use std::collections::HashSet;

use crate::ContextError;

/// Receiver-owned policy for importing serialized context.
///
/// The default preserves legacy import. An allowlist rejects the entire payload
/// unless explicitly configured to drop disallowed keys before value decoding.
/// This policy does not authenticate a peer or make context an identity claim.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ContextImportPolicy {
    keys: Option<HashSet<String>>,
    reject_unless: Option<HashSet<String>>,
}

/// What to do with wire keys outside a receiver's allowlist.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DisallowedKeyAction {
    /// Reject the entire context before any value decoding (the default).
    #[default]
    Reject,
    /// Omit disallowed keys without decoding their values.
    Drop,
}

impl ContextImportPolicy {
    /// Explicitly allow all remotely serializable keys.
    ///
    /// Use only where every admitted sender is trusted to supply those values.
    pub fn allow_all() -> Self {
        Self::default()
    }

    /// Allow only these wire keys. Unlisted keys reject the entire payload unless
    /// [`Self::on_disallowed`] selects [`DisallowedKeyAction::Drop`].
    pub fn allow_keys(keys: impl IntoIterator<Item = impl Into<String>>) -> Self {
        let keys: HashSet<String> = keys.into_iter().map(Into::into).collect();
        Self {
            reject_unless: Some(keys.clone()),
            keys: Some(keys),
        }
    }

    /// Choose strict rejection or availability-oriented filtering.
    ///
    /// Set this on each policy before combining policies. Intersection preserves
    /// every constituent policy's rejections as well as its key restrictions.
    pub fn on_disallowed(mut self, action: DisallowedKeyAction) -> Self {
        self.reject_unless = match action {
            DisallowedKeyAction::Reject => self.keys.clone(),
            DisallowedKeyAction::Drop => None,
        };
        self
    }

    /// Whether a wire key is permitted.
    pub fn allows(&self, key: &str) -> bool {
        self.keys.as_ref().is_none_or(|keys| keys.contains(key))
    }

    /// Combine receiver policies without widening either one's permissions.
    pub fn intersection(&self, other: &Self) -> Self {
        fn intersect(
            left: &Option<HashSet<String>>,
            right: &Option<HashSet<String>>,
        ) -> Option<HashSet<String>> {
            match (left, right) {
                (None, _) => right.clone(),
                (_, None) => left.clone(),
                (Some(left), Some(right)) => Some(left.intersection(right).cloned().collect()),
            }
        }
        Self {
            keys: intersect(&self.keys, &other.keys),
            reject_unless: intersect(&self.reject_unless, &other.reject_unless),
        }
    }

    pub(crate) fn rejects(&self, key: &str) -> bool {
        self.reject_unless
            .as_ref()
            .is_some_and(|keys| !keys.contains(key))
    }
}

/// Import failure, keeping policy denial distinct from malformed context.
#[derive(Clone, Debug, thiserror::Error)]
pub enum ContextImportError {
    /// A receiver policy rejected a wire key; no values were decoded.
    #[error("remote context import rejected by receiver policy")]
    Rejected {
        /// Untrusted rejected wire key. Escape and bound it before logging.
        key: String,
    },
    /// Malformed or over-budget context.
    #[error(transparent)]
    Decode(#[from] ContextError),
}
