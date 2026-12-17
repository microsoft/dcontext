use std::collections::HashMap;
use std::sync::Arc;

use crate::value::ContextValue;

/// An immutable snapshot of the current context. Clone + Send + Sync.
#[derive(Clone)]
pub struct ContextSnapshot {
    pub(crate) values: Arc<HashMap<&'static str, Arc<dyn ContextValue>>>,
    /// The scope chain at the time the snapshot was taken.
    pub(crate) scope_chain: Vec<String>,
    // Keep original key names for later rejection checks, but never wire values.
    pub(crate) import_keys: Option<Arc<[String]>>,
}

impl ContextSnapshot {
    /// Create an empty snapshot.
    pub fn empty() -> Self {
        Self {
            values: Arc::new(HashMap::new()),
            scope_chain: Vec::new(),
            import_keys: None,
        }
    }

    /// Return the scope chain captured in this snapshot.
    pub fn scope_chain(&self) -> &[String] {
        &self.scope_chain
    }

    /// Serialize this snapshot to wire-format bytes.
    pub fn serialize(&self) -> Result<Vec<u8>, crate::error::ContextError> {
        crate::registry::with_global_registry(|registry| {
            crate::wire::serialize_from(
                registry,
                self.values
                    .iter()
                    .map(|(k, v)| (*k, Arc::clone(v)))
                    .collect(),
                self.scope_chain.clone(),
            )
        })
    }

    /// Deserialize wire-format bytes into a snapshot.
    ///
    /// Input must fit [`crate::max_context_decode_size`]. Bincode decoding also
    /// applies a finite accounting budget, independent of serialization limits.
    pub fn deserialize(bytes: &[u8]) -> Result<Self, crate::error::ContextError> {
        crate::registry::with_global_registry(|registry| {
            crate::wire::deserialize_to_snapshot(registry, bytes)
        })
    }

    /// Import remote context under a receiver-owned key policy.
    ///
    /// Strict keys are checked and dropped keys removed before any value decoder
    /// or migration runs. Rejection never returns a partial snapshot. Decode budgets,
    /// local-only exclusion, and wire encoding are unchanged.
    pub fn deserialize_with_policy(
        bytes: &[u8],
        policy: &crate::ContextImportPolicy,
    ) -> Result<Self, crate::ContextImportError> {
        crate::registry::with_global_registry(|registry| {
            crate::wire::deserialize_to_snapshot_with_policy(registry, bytes, policy)
        })
    }

    /// Further restrict an imported snapshot without retaining or decoding wire
    /// values again. Dropped keys cannot be recovered by a later wider policy.
    ///
    /// Original unknown/dropped wire keys still participate in strict checks.
    /// For local snapshots, checks apply to their captured keys.
    pub fn apply_import_policy(
        &self,
        policy: &crate::ContextImportPolicy,
    ) -> Result<Self, crate::ContextImportError> {
        let keys: Vec<&str> = match &self.import_keys {
            Some(keys) => keys.iter().map(String::as_str).collect(),
            None => self.values.keys().copied().collect(),
        };
        for key in &keys {
            if policy.rejects(key) {
                return Err(crate::ContextImportError::Rejected {
                    key: (*key).to_owned(),
                });
            }
        }
        if keys.iter().all(|key| policy.allows(key)) {
            return Ok(self.clone());
        }
        Ok(Self {
            values: Arc::new(
                self.values
                    .iter()
                    .filter(|(key, _)| policy.allows(key))
                    .map(|(key, value)| (*key, Arc::clone(value)))
                    .collect(),
            ),
            scope_chain: self.scope_chain.clone(),
            import_keys: self.import_keys.clone(),
        })
    }
}

impl Default for ContextSnapshot {
    fn default() -> Self {
        Self::empty()
    }
}
