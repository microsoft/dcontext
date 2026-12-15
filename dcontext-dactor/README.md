# dcontext-dactor

Automatic [dcontext](https://crates.io/crates/dcontext) propagation through
[dactor](https://crates.io/crates/dactor) actor messages.

[![Crates.io](https://img.shields.io/crates/v/dcontext-dactor.svg)](https://crates.io/crates/dcontext-dactor)
[![Docs.rs](https://docs.rs/dcontext-dactor/badge.svg)](https://docs.rs/dcontext-dactor)

When actors send messages to each other — locally or across the network —
distributed context (request IDs, tenant info, feature flags, etc.) needs to
travel with those messages. `dcontext-dactor` makes this transparent by
providing inbound and outbound interceptors that handle serialization,
deserialization, and scope restoration automatically.

## Quick Start

```toml
[dependencies]
dcontext = "0.8"
dcontext-dactor = "0.8"
dactor = "0.3.1"
```

```rust
use dcontext::async_ctx;
use dcontext_dactor::{ContextInboundInterceptor, ContextOutboundInterceptor};

// Register interceptors with your dactor runtime
runtime.add_outbound_interceptor(Box::new(ContextOutboundInterceptor::default()));
runtime.add_inbound_interceptor(Box::new(ContextInboundInterceptor::default()));

// That's it! Context now flows automatically between actors.
// Inside any async actor handler:
let rid = async_ctx::get_context::<RequestId>("request_id").unwrap();
```

## How It Works

### Two-Stage Pipeline

The crate uses a **two-stage pipeline** that separates header normalization
from context restoration:

```text
Sender                              Receiver
──────                              ────────
OutboundInterceptor                 InboundInterceptor
  ├─ local target?                    Stage 1: on_receive()
  │   └─ attach ContextSnapshot         ├─ wire header? deserialize → snapshot
  └─ remote target?                     └─ normalize to ContextSnapshotHeader
      └─ serialize → ContextHeader    Stage 2: wrap_handler()
         (includes scope chain)          ├─ enter named scope "remote:<actor_name>"
                                         └─ wrap future with dcontext::async_ctx::with_context()
```

**Outbound** — The `ContextOutboundInterceptor` captures the current context
and attaches it to the message headers. For **local** targets, it uses a
snapshot without serialization. For **remote** targets, it
serializes to wire bytes.

**Inbound** — The `ContextInboundInterceptor` works in two stages:
1. `on_receive` normalizes incoming headers (deserializes wire bytes into a snapshot)
2. `wrap_handler` runs the handler future inside `dcontext::async_ctx::with_context()`,
   so context is automatically available inside the handler — no manual restoration needed.

### Local vs Remote Propagation

| Scenario | Header Type | Serialization | Local-only values |
|----------|-------------|---------------|-------------------|
| Same process | `ContextSnapshotHeader` | None | ❌ Excluded by core snapshot capture |
| Cross-network | `ContextHeader` | Bincode bytes | ❌ Excluded |

## Error Handling

### Receiver-owned context import policy

The default preserves legacy import and does **not** make remote values trusted
identity or authorization claims. Restrict wire keys explicitly when a remote
sender must not supply tenant IDs, roles, or other security-sensitive state:

```rust
use dcontext_dactor::{
    ContextImportPolicy, ContextInboundInterceptor, register_context_headers_with_policy,
};

let policy = ContextImportPolicy::allow_keys(["request_id", "trace_id"]);
let inbound = ContextInboundInterceptor::default().with_import_policy(policy.clone());
let mut registry = dactor::HeaderRegistry::new();
register_context_headers_with_policy(&mut registry, policy);
// Install inbound in the actor runtime and registry in its transport integration.
```

Configure both boundaries: header registration binds receiver policy before
manual extraction, while the interceptor also protects directly constructed
headers. Their policies intersect; a permissive interceptor cannot widen a
registration policy, and repeated `with_import_policy` calls only narrow it.
Never select policy from sender-controlled headers.

By default, the entire wire payload is rejected if any key is disallowed,
**before any value decoder, custom codec, or migration runs**. This includes
unknown and local-only wire keys. For correlation/baggage data during rolling
upgrades, opt into dropping disallowed keys without decoding their values:

```rust
use dcontext_dactor::{ContextImportPolicy, DisallowedKeyAction};

let policy = ContextImportPolicy::allow_keys(["request_id", "trace_id"])
    .on_disallowed(DisallowedKeyAction::Drop);
```

Set the action before combining policies. Intersections retain every policy's
strict rejections and only import keys allowed by all policies: a drop policy
cannot downgrade another boundary's rejection. Dropped keys are never restored
by later wider policies. Configure Drop at both boundaries when needed.
`LogAndContinue` applies only to malformed optional context, not strict policy
denial. Rejection text is fixed and never includes sender-controlled key text;
the structured error's `key` remains untrusted and must be escaped/bounded if
an application chooses to log it.
Denied wire input cannot hide behind an accompanying local snapshot, and
normalized wire snapshots retain original key names (including unknown/dropped keys)
and receiver policy for later checks, **not the original wire values**.
Normalization borrows the wire payload and releases it after success or failure.
Later policy narrowing filters/rejects the decoded snapshot without rerunning
value callbacks. A cached import failure prevents handler wrapping or manual
extraction from repeating a failed decode under `LogAndContinue`.
Original names allow a later strict policy to reject the same wire keys even
when an earlier Drop policy already removed their values.
Real same-process snapshots remain unaffected by the wire policy. Core
`capture()` already excludes `local_only` registrations; this PR preserves that
behavior rather than adding them to snapshots.

`extract_context` and the deprecated `with_propagated_context` obey header-bound
policy; they never attach rejected context. For explicit error handling use
`try_extract_context`. `try_extract_context_with_policy` applies an additional
policy without widening an existing one, including after normalization.
Legacy optional helpers return no snapshot on failure; applications requiring
denial to fail the operation must use the fallible helper or inbound interceptor.

For consumers outside dactor:

```rust,ignore
let snapshot = dcontext::ContextSnapshot::deserialize_with_policy(&bytes, &policy)?;
```

`ContextImportError::Rejected` is distinct from `ContextImportError::Decode`.
The existing `ContextError` enum and `ContextSnapshot::deserialize` API are
unchanged. All inbound paths retain finite decoding limits and identical legacy
wire encoding; rejected keys never appear in handler context. Scope-chain names
remain untrusted descriptive labels, not authenticated provenance.

`ContextImportPolicy::allow_all()` explicitly permits all remotely serializable
registered keys. Use it only when every admitted sender is authorized to supply
them. This release adds **no authentication mechanism**: neither `remote`,
`origin_node`, nor wire headers prove identity. Authenticate and authorize peers
in the actual transport before selecting any identity-dependent policy or
decoding headers. dactor's pending authentication APIs are not required:
the bridge continues to use published dactor 0.3.3 without a git/path patch.
Default import remains permissive and does not remediate remote-context forgery
unless a suitable receiver policy is configured.

Both interceptors accept an `ErrorPolicy`:

```rust
use dcontext_dactor::{ContextOutboundInterceptor, ContextInboundInterceptor, ErrorPolicy};

// Log warnings and continue (default) — messages are delivered even if
// context serialization/deserialization fails
let outbound = ContextOutboundInterceptor::default();
let inbound = ContextInboundInterceptor::default();

// Reject — message is dropped if context cannot be propagated
let outbound = ContextOutboundInterceptor::new(ErrorPolicy::Reject);
let inbound = ContextInboundInterceptor::new(ErrorPolicy::Reject);
```

## Wire Transport Registration

If your actors communicate over the network, register the context header
deserializer with dactor's `HeaderRegistry`:

```rust
use dcontext_dactor::register_context_headers;

let mut header_registry = dactor::HeaderRegistry::new();
register_context_headers(&mut header_registry);
// Pass header_registry to your dactor transport configuration
```

## Manually Extracting Context

If you need the propagated context snapshot for spawning sub-tasks or other
manual use, use `extract_context`:

```rust
use dcontext::async_ctx;
use dcontext_dactor::extract_context;

async fn my_handler(ctx: &ActorContext, msg: MyMessage) {
    if let Some(snapshot) = extract_context(ctx) {
        tokio::spawn(async move {
            async_ctx::with_context(snapshot, async {
                // sub-task has the same context
            }).await;
        });
    }
}
```

## Full Example

See [`samples/src/bin/dactor_propagation.rs`](../samples/src/bin/dactor_propagation.rs)
for a complete working example.

## Scope Chain Integration

The inbound interceptor's `wrap_handler` automatically creates a named scope
`remote:<actor_name>` for each inbound message. This makes distributed call
boundaries visible in the scope chain:

```rust
// Caller (sync code shown here) sets up context and sends a message:
let _guard = dcontext::sync_ctx::enter_named_scope("api-gateway");
actor_ref.send(MyMessage { ... }).await;

// Inside the receiving actor handler (async):
let chain = dcontext::async_ctx::scope_chain();
// chain == ["api-gateway", "remote:OrderActor"]
```

This gives you a full distributed call path without manual instrumentation.
The scope chain propagates through serialization (wire format v2), so the
chain accumulates as requests traverse multiple services and actors.

## API Reference

| Type | Purpose |
|------|---------|
| `ContextOutboundInterceptor` | Captures context on message send |
| `ContextInboundInterceptor` | Restores context on message receive (two-stage) |
| `ContextHeader` | Serialized wire header (`"dcontext.wire"`) |
| `ContextSnapshotHeader` | Local snapshot header (`"dcontext.snapshot"`) |
| `ErrorPolicy` | `LogAndContinue` (default) or `Reject` |
| `extract_context()` | Manually extract propagated context |
| `register_context_headers()` | Register wire deserializer with `HeaderRegistry` |

## Related

- [dcontext](https://crates.io/crates/dcontext) — Core context propagation library
- [dcontext-tracing](https://crates.io/crates/dcontext-tracing) — Tracing span integration
- [Usage Guide](https://github.com/microsoft/dcontext/blob/main/docs/usage-guide.md)

## License

MIT
