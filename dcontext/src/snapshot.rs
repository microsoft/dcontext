use std::collections::HashMap;
use std::sync::Arc;

use crate::value::ContextValue;

/// An immutable snapshot of the current context. Clone + Send + Sync.
#[derive(Clone)]
pub struct ContextSnapshot {
    pub(crate) values: Arc<HashMap<&'static str, Arc<dyn ContextValue>>>,
    /// The scope chain at the time the snapshot was taken.
    pub(crate) scope_chain: Vec<String>,
}

impl ContextSnapshot {
    /// Create an empty snapshot.
    pub fn empty() -> Self {
        Self {
            values: Arc::new(HashMap::new()),
            scope_chain: Vec::new(),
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
    /// All wire keys are authorized before any value decoder or migration runs.
    /// Rejection never returns a partially populated snapshot. Decode budgets,
    /// local-only exclusion, and wire encoding are unchanged.
    pub fn deserialize_with_policy(
        bytes: &[u8],
        policy: &crate::ContextImportPolicy,
    ) -> Result<Self, crate::ContextImportError> {
        crate::registry::with_global_registry(|registry| {
            crate::wire::deserialize_to_snapshot_with_policy(registry, bytes, policy)
        })
    }
}

impl Default for ContextSnapshot {
    fn default() -> Self {
        Self::empty()
    }
}
