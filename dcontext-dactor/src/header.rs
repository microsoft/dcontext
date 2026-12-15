use std::any::Any;

use dactor::HeaderValue;
use dcontext::{ContextImportError, ContextImportPolicy, ContextSnapshot};

/// Header carrying serialized context bytes for wire transport.
///
/// Attached by [`ContextOutboundInterceptor`](crate::ContextOutboundInterceptor)
/// on the sender side. Deserialized on the receiver side by
/// [`ContextInboundInterceptor`](crate::ContextInboundInterceptor) or
/// the handler via [`extract_context`](crate::extract_context).
///
/// For remote transport, register the deserializer with
/// [`register_context_headers`](crate::register_context_headers) at startup.
#[derive(Clone)]
pub struct ContextHeader {
    /// Serialized dcontext bytes (bincode wire format).
    pub(crate) bytes: Vec<u8>,
    pub(crate) policy: ContextImportPolicy,
}

impl ContextHeader {
    /// Create a `ContextHeader` from raw wire bytes.
    ///
    /// Used by the `HeaderRegistry` deserializer to reconstruct this header
    /// from bytes received over the wire.
    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self::from_bytes_with_policy(bytes, ContextImportPolicy::default())
    }

    /// Bind receiver-owned policy before manual extraction or interceptor use.
    /// Do not select this policy from sender-controlled headers.
    pub fn from_bytes_with_policy(bytes: Vec<u8>, policy: ContextImportPolicy) -> Self {
        Self { bytes, policy }
    }
}

impl HeaderValue for ContextHeader {
    fn header_name(&self) -> &'static str {
        "dcontext.wire"
    }

    /// Returns the serialized bytes for remote transport.
    fn to_bytes(&self) -> Option<Vec<u8>> {
        Some(self.bytes.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Header carrying a `ContextSnapshot` for in-process (local) propagation.
///
/// Avoids serialization for same-process actors. Core snapshot capture still
/// excludes `local_only` registrations.
pub struct ContextSnapshotHeader {
    pub(crate) snapshot: ContextSnapshot,
    // Imported snapshots retain policy and original key names, not wire values.
    pub(crate) source: Option<ContextImportPolicy>,
}

pub(crate) struct ContextImportFailureHeader {
    pub(crate) error: ContextImportError,
}

impl HeaderValue for ContextImportFailureHeader {
    fn header_name(&self) -> &'static str {
        "dcontext.import_failure"
    }

    fn to_bytes(&self) -> Option<Vec<u8>> {
        None
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl HeaderValue for ContextSnapshotHeader {
    fn header_name(&self) -> &'static str {
        "dcontext.snapshot"
    }

    /// Returns `None` — snapshots are local-only and not sent over the wire.
    fn to_bytes(&self) -> Option<Vec<u8>> {
        None
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}
