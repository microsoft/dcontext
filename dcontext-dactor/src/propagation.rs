use dactor::ActorContext;
use dcontext::ContextFutureExt;
use dcontext::ContextSnapshot;

use crate::header::{ContextHeader, ContextSnapshotHeader};

/// Extract the propagated context snapshot from actor message headers.
///
/// Raw [`ContextHeader`] bytes take precedence over a snapshot and must satisfy
/// their receiver-bound policy. Otherwise returns the prepared snapshot or a
/// same-process [`ContextSnapshotHeader`]. Policy or decode failures return
/// `None`; use [`try_extract_context`] to distinguish rejection from absence.
///
/// Useful for advanced scenarios such as spawning sub-tasks that need the
/// propagated context, or inspecting context values without relying on
/// the task-local scope.
pub fn extract_context(ctx: &ActorContext) -> Option<ContextSnapshot> {
    try_extract_context(ctx).ok().flatten()
}

/// Extract context without hiding policy rejection or malformed input.
pub fn try_extract_context(
    ctx: &ActorContext,
) -> Result<Option<ContextSnapshot>, crate::ContextImportError> {
    snapshot_from_headers(&ctx.headers)
}

/// Apply an additional receiver policy during manual extraction.
/// Local in-process snapshots are preserved; wire-origin snapshots retain their
/// original bytes and must pass both the bound and additional policies.
pub fn try_extract_context_with_policy(
    ctx: &ActorContext,
    policy: &crate::ContextImportPolicy,
) -> Result<Option<ContextSnapshot>, crate::ContextImportError> {
    snapshot_from_headers_with_policy(&ctx.headers, policy)
}

pub(crate) fn wire_source(headers: &dactor::Headers) -> Option<&ContextHeader> {
    headers.get::<ContextHeader>().or_else(|| {
        headers
            .get::<ContextSnapshotHeader>()
            .and_then(|h| h.source.as_ref())
    })
}

pub(crate) fn snapshot_from_headers(
    headers: &dactor::Headers,
) -> Result<Option<ContextSnapshot>, crate::ContextImportError> {
    // Raw wire input takes precedence over any accompanying snapshot. Once
    // accepted, the interceptor replaces it with a provenance-bearing snapshot.
    if let Some(h) = headers.get::<ContextHeader>() {
        return ContextSnapshot::deserialize_with_policy(&h.bytes, &h.policy).map(Some);
    }
    Ok(headers
        .get::<ContextSnapshotHeader>()
        .map(|h| h.snapshot.clone()))
}

pub(crate) fn snapshot_from_headers_with_policy(
    headers: &dactor::Headers,
    policy: &crate::ContextImportPolicy,
) -> Result<Option<ContextSnapshot>, crate::ContextImportError> {
    if let Some(source) = wire_source(headers) {
        let effective = source.policy.intersection(policy);
        if headers.get::<ContextHeader>().is_none() && effective == source.policy {
            return snapshot_from_headers(headers);
        }
        return ContextSnapshot::deserialize_with_policy(&source.bytes, &effective).map(Some);
    }
    snapshot_from_headers(headers)
}

/// Run an async handler body with the propagated dcontext from actor headers.
///
/// **Deprecated since dactor 0.3**: The [`ContextInboundInterceptor`](crate::ContextInboundInterceptor)
/// now implements `wrap_handler` which automatically restores context into the
/// handler's async task-local scope. This function is no longer needed when
/// using the interceptor pipeline.
///
/// Retained for backward compatibility and for use cases outside the
/// interceptor pipeline (e.g., manual context restoration in tests or
/// one-off async blocks).
///
/// If no propagated context is found in the headers, the future runs without
/// any dcontext scope (a no-op passthrough).
#[deprecated(
    since = "0.2.0",
    note = "ContextInboundInterceptor now restores context automatically via wrap_handler. \
            Use this only for manual context restoration outside the interceptor pipeline."
)]
pub async fn with_propagated_context<F, R>(ctx: &ActorContext, f: F) -> R
where
    F: std::future::Future<Output = R>,
{
    match extract_context(ctx) {
        Some(snap) => f.attach(snap).await,
        None => f.await,
    }
}

/// Convert serialized wire bytes into a `ContextSnapshot`.
///
/// Does not alter sync or task-local context.
#[cfg(test)]
pub(crate) fn bytes_to_snapshot(bytes: &[u8]) -> Option<ContextSnapshot> {
    dcontext::ContextSnapshot::deserialize(bytes).ok()
}
