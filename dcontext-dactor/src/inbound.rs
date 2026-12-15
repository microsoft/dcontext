use std::any::Any;

use dactor::{
    Disposition, HandlerWrapper, Headers, InboundContext, InboundInterceptor, Outcome,
    RuntimeHeaders,
};
use dcontext::ContextFutureExt;

use crate::header::{ContextHeader, ContextSnapshotHeader};
use crate::propagation::{snapshot_from_headers_with_policy, wire_source};
use crate::ErrorPolicy;

/// Inbound interceptor that propagates dcontext automatically through actor
/// message handlers.
///
/// This interceptor performs two complementary actions:
///
/// 1. **`on_receive`** — Normalizes context headers: if only wire bytes
///    ([`ContextHeader`]) are present (remote hop), deserializes them into a
///    [`ContextSnapshotHeader`]. Local snapshots are left as-is.
///
/// 2. **`wrap_handler`** — Wraps the handler future with
///    [`dcontext::ContextFutureExt::attach`], restoring the propagated context
///    into the async task-local scope. This makes
///    `dcontext::get_context_variable` / `dcontext::set_context_variable`
///    work automatically inside the handler — **no
///    manual `with_propagated_context()` call needed**.
///
/// ## Error Handling
///
/// Controlled by [`ErrorPolicy`]:
/// - [`LogAndContinue`](ErrorPolicy::LogAndContinue) (default) — log and
///   deliver the message without context.
/// - [`Reject`](ErrorPolicy::Reject) — reject the message.
///
/// Import-policy rejection always rejects, even with `LogAndContinue`. Configure
/// the same policy with [`crate::register_context_headers_with_policy`] so manual
/// extraction before interceptor execution cannot bypass it.
///
/// # Usage
///
/// ```ignore
/// use dcontext_dactor::{ContextOutboundInterceptor, ContextInboundInterceptor};
///
/// // Register interceptors — context propagation is fully automatic
/// runtime.add_outbound_interceptor(Box::new(ContextOutboundInterceptor::default()));
/// runtime.add_inbound_interceptor(Box::new(ContextInboundInterceptor::default()));
///
/// // In the handler, dcontext is available without any boilerplate:
/// #[async_trait]
/// impl Handler<MyMessage> for MyActor {
///     async fn handle(&mut self, msg: MyMessage, ctx: &mut ActorContext) -> () {
///         let rid: RequestId = dcontext::get_context_variable("request_id").unwrap();
///         // ... context is automatically restored by the interceptor
///     }
/// }
/// ```
#[derive(Default)]
pub struct ContextInboundInterceptor {
    error_policy: ErrorPolicy,
    import_policy: crate::ContextImportPolicy,
}

impl ContextInboundInterceptor {
    /// Create with a specific error policy.
    pub fn new(error_policy: ErrorPolicy) -> Self {
        Self {
            error_policy,
            import_policy: crate::ContextImportPolicy::default(),
        }
    }

    /// Restrict wire imports without changing same-process snapshot propagation.
    /// This intersects with the policy bound during header reconstruction.
    pub fn with_import_policy(mut self, policy: crate::ContextImportPolicy) -> Self {
        self.import_policy = policy;
        self
    }
}

impl InboundInterceptor for ContextInboundInterceptor {
    fn name(&self) -> &'static str {
        "dcontext-inbound"
    }

    fn on_receive(
        &self,
        _ctx: &InboundContext<'_>,
        _runtime_headers: &RuntimeHeaders,
        headers: &mut Headers,
        _message: &dyn Any,
    ) -> Disposition {
        let Some(mut source) = wire_source(headers).cloned() else {
            return Disposition::Continue;
        };
        source.policy = source.policy.intersection(&self.import_policy);
        headers.remove::<ContextSnapshotHeader>();
        headers.insert(source);
        if let Some(wire_header) = headers.get::<ContextHeader>() {
            match dcontext::ContextSnapshot::deserialize_with_policy(
                &wire_header.bytes,
                &wire_header.policy,
            ) {
                Ok(snap) => {
                    let source = wire_header.clone();
                    headers.remove::<ContextHeader>();
                    headers.insert(ContextSnapshotHeader {
                        snapshot: snap,
                        source: Some(source),
                    });
                }
                Err(crate::ContextImportError::Rejected { key }) => {
                    return Disposition::Reject(format!(
                        "remote context key '{key}' is not permitted"
                    ));
                }
                Err(crate::ContextImportError::Decode(_)) => {
                    tracing::warn!(
                        target: "dcontext_dactor",
                        "failed to deserialize dcontext from inbound wire bytes"
                    );
                    if self.error_policy == ErrorPolicy::Reject {
                        return Disposition::Reject(
                            "dcontext deserialization failed: corrupt wire bytes".into(),
                        );
                    }
                }
            }
        }

        Disposition::Continue
    }

    fn wrap_handler<'a>(
        &'a self,
        ctx: &InboundContext<'_>,
        headers: &Headers,
    ) -> Option<HandlerWrapper<'a>> {
        // Extract the snapshot prepared by on_receive (or outbound for local hops).
        let snapshot = snapshot_from_headers_with_policy(headers, &self.import_policy)
            .ok()
            .flatten()?;
        // Create a named scope for the remote call boundary, e.g. "remote:MyActor".
        let scope_name = format!("remote:{}", ctx.actor_name);
        Some(Box::new(move |next| {
            Box::pin(async move {
                let scoped_snapshot = async move {
                    let _scope = dcontext::push_scope(&scope_name);
                    dcontext::capture()
                }
                .attach(snapshot)
                .await;
                next.attach(scoped_snapshot).await
            })
        }))
    }

    fn on_complete(
        &self,
        _ctx: &InboundContext<'_>,
        _runtime_headers: &RuntimeHeaders,
        _headers: &Headers,
        _outcome: &Outcome<'_>,
    ) {
        // No cleanup needed — context scope ends when the wrapped future completes.
    }
}
