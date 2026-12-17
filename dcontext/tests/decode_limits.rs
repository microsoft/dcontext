use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use dcontext::{
    initialize, make_wire_bytes, max_context_decode_size, set_max_context_decode_size,
    ContextError, ContextImportError, ContextImportPolicy, ContextSnapshot, DisallowedKeyAction,
    RegistryBuilder, MAX_CONTEXT_DECODE_SIZE,
};

#[test]
fn configured_inbound_limit_precedes_custom_codecs_and_preserves_outbound_behavior() {
    let calls = Arc::new(AtomicUsize::new(0));
    let decoded = Arc::clone(&calls);
    let mut builder = RegistryBuilder::new();
    builder.register_with::<String>("custom", |opts| {
        opts.codec(
            |value| Ok(value.as_bytes().to_vec()),
            move |bytes| {
                decoded.fetch_add(1, Ordering::Relaxed);
                String::from_utf8(bytes.to_vec()).map_err(|e| e.to_string())
            },
        )
    });
    initialize(builder);
    let bytes = make_wire_bytes("custom", 1, &[b'x'; 64]);
    set_max_context_decode_size(bytes.len() - 1).unwrap();
    assert!(matches!(
        ContextSnapshot::deserialize(&bytes),
        Err(ContextError::ContextTooLarge { size, limit })
            if size == bytes.len() && limit == bytes.len() - 1
    ));
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    for policy in [
        ContextImportPolicy::allow_all(),
        ContextImportPolicy::allow_keys(["custom"]),
        ContextImportPolicy::allow_keys(["other"]).on_disallowed(DisallowedKeyAction::Drop),
    ] {
        assert!(matches!(
            ContextSnapshot::deserialize_with_policy(&bytes, &policy),
            Err(ContextImportError::Decode(
                ContextError::ContextTooLarge { .. }
            ))
        ));
    }
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    set_max_context_decode_size(bytes.len()).unwrap();
    let snapshot = ContextSnapshot::deserialize(&bytes).unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(matches!(
        ContextSnapshot::deserialize_with_policy(
            &bytes,
            &ContextImportPolicy::allow_keys(["other"])
        ),
        Err(ContextImportError::Rejected { .. })
    ));
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    set_max_context_decode_size(1).unwrap();
    assert_eq!(snapshot.serialize().unwrap(), bytes);
    assert!(set_max_context_decode_size(MAX_CONTEXT_DECODE_SIZE + 1).is_err());
    assert_eq!(max_context_decode_size(), 1);

    set_max_context_decode_size(0).unwrap();
    assert_eq!(max_context_decode_size(), MAX_CONTEXT_DECODE_SIZE);
    assert!(ContextSnapshot::deserialize(&bytes).is_ok());
}
