use std::collections::HashMap;
use std::sync::Arc;

use bincode::de::Decoder;
use bincode::error::DecodeError;
use bincode::Decode;
use serde::Serialize;

use crate::config::MAX_CONTEXT_DECODE_SIZE;
use crate::error::ContextError;
use crate::registry::Registry;
use crate::snapshot::ContextSnapshot;
use crate::value::ContextValue;

const WIRE_VERSION: u32 = 2;

#[derive(Serialize)]
struct WireContext {
    version: u32,
    entries: Vec<WireEntry>,
    scope_chain: Vec<String>,
}

#[derive(Serialize)]
struct WireEntry {
    key: String,
    key_version: u32,
    value: Vec<u8>,
}

// Native Vec decoding claims container storage before allocation, unlike the
// Serde sequence adapter. These fields retain the legacy Serde wire layout.
impl<C> Decode<C> for WireContext {
    fn decode<D: Decoder<Context = C>>(decoder: &mut D) -> Result<Self, DecodeError> {
        Ok(Self {
            version: Decode::decode(decoder)?,
            entries: Decode::decode(decoder)?,
            scope_chain: Decode::decode(decoder)?,
        })
    }
}

impl<C> Decode<C> for WireEntry {
    fn decode<D: Decoder<Context = C>>(decoder: &mut D) -> Result<Self, DecodeError> {
        Ok(Self {
            key: Decode::decode(decoder)?,
            key_version: Decode::decode(decoder)?,
            value: Decode::decode(decoder)?,
        })
    }
}

pub(crate) fn decode_value<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
) -> Result<T, ContextError> {
    crate::config::check_decode_size(bytes.len())?;
    bincode::serde::decode_from_slice(
        bytes,
        bincode::config::legacy().with_limit::<MAX_CONTEXT_DECODE_SIZE>(),
    )
    .map(|(value, _)| value)
    .map_err(|e| ContextError::DeserializationFailed(e.to_string()))
}

/// Type alias for deserialized entry result.
type DeserializedEntry = (&'static str, Box<dyn ContextValue>);

/// Serialize a snapshot into wire-format bytes.
pub(crate) fn serialize_from(
    registry: &Registry<'_>,
    values: HashMap<&'static str, Arc<dyn ContextValue>>,
    scope_chain_val: Vec<String>,
) -> Result<Vec<u8>, ContextError> {
    let mut entries = Vec::new();

    for (key, val) in &values {
        let info = registry.get_serialization_info(key);

        let value_bytes = match info.as_ref().and_then(|i| i.serialize_fn.as_ref()) {
            Some(custom_ser) => custom_ser(val.as_ref())
                .map_err(|e| ContextError::SerializationFailed(format!("key '{}': {}", key, e)))?,
            None => val
                .serialize_value()
                .map_err(|e| ContextError::SerializationFailed(format!("key '{}': {}", key, e)))?,
        };
        let key_version = info.as_ref().map_or(1, |i| i.key_version);
        entries.push(WireEntry {
            key: key.to_string(),
            key_version,
            value: value_bytes,
        });
    }

    let wire = WireContext {
        version: WIRE_VERSION,
        entries,
        scope_chain: scope_chain_val,
    };

    let bytes = bincode::serde::encode_to_vec(&wire, bincode::config::legacy())
        .map_err(|e| ContextError::SerializationFailed(e.to_string()))?;

    crate::config::check_size(bytes.len())?;

    Ok(bytes)
}

/// Deserialize bytes into a standalone snapshot.
pub(crate) fn deserialize_to_snapshot(
    registry: &Registry<'_>,
    bytes: &[u8],
) -> Result<ContextSnapshot, ContextError> {
    let (entries, scope_chain) = deserialize_wire(bytes)?;
    decode_entries(registry, &entries, scope_chain)
}

pub(crate) fn deserialize_to_snapshot_with_policy(
    registry: &Registry<'_>,
    bytes: &[u8],
    policy: &crate::ContextImportPolicy,
) -> Result<ContextSnapshot, crate::ContextImportError> {
    let (entries, scope_chain) = deserialize_wire(bytes)?;
    for entry in &entries {
        if policy.rejects(&entry.key) {
            return Err(crate::ContextImportError::Rejected {
                key: entry.key.clone(),
            });
        }
    }
    let mut snapshot = decode_entries(
        registry,
        entries.iter().filter(|entry| policy.allows(&entry.key)),
        scope_chain,
    )?;
    snapshot.import_keys = Some(entries.into_iter().map(|entry| entry.key).collect());
    Ok(snapshot)
}

fn decode_entries<'a>(
    registry: &Registry<'_>,
    entries: impl IntoIterator<Item = &'a WireEntry>,
    scope_chain: Vec<String>,
) -> Result<ContextSnapshot, ContextError> {
    let mut values = HashMap::new();

    for entry in entries {
        if let Some((static_key, val)) = deserialize_entry(registry, entry)? {
            values.insert(static_key, Arc::from(val));
        }
    }

    Ok(ContextSnapshot {
        values: Arc::new(values),
        scope_chain,
        import_keys: None,
    })
}

fn deserialize_entry(
    registry: &Registry<'_>,
    entry: &WireEntry,
) -> Result<Option<DeserializedEntry>, ContextError> {
    let key_str = entry.key.as_str();
    let restored = registry.with_registration(key_str, |reg| {
        if reg.deserializers.is_empty() {
            return None;
        }
        match reg.deserializers.get(&entry.key_version) {
            Some(deser_fn) => {
                let val = deser_fn(&entry.value);
                Some((reg.key, val))
            }
            None => Some((
                reg.key,
                Err(ContextError::DeserializationFailed(format!(
                    "no deserializer for key '{}' wire version {} (registered versions: {:?})",
                    key_str,
                    entry.key_version,
                    reg.deserializers.keys().collect::<Vec<_>>()
                ))),
            )),
        }
    });

    match restored {
        Some(Some((static_key, Ok(val)))) => Ok(Some((static_key, val))),
        Some(Some((_, Err(e)))) => Err(e),
        Some(None) | None => Ok(None),
    }
}

fn deserialize_wire(bytes: &[u8]) -> Result<(Vec<WireEntry>, Vec<String>), ContextError> {
    crate::config::check_decode_size(bytes.len())?;
    decode_wire_with_limit::<MAX_CONTEXT_DECODE_SIZE>(bytes)
}

fn decode_wire_with_limit<const LIMIT: usize>(
    bytes: &[u8],
) -> Result<(Vec<WireEntry>, Vec<String>), ContextError> {
    let wire: WireContext =
        bincode::decode_from_slice(bytes, bincode::config::legacy().with_limit::<LIMIT>())
            .map(|(value, _)| value)
            .map_err(|e| ContextError::DeserializationFailed(e.to_string()))?;

    match wire.version {
        1 | 2 => Ok((wire.entries, wire.scope_chain)),
        v => Err(ContextError::DeserializationFailed(format!(
            "unsupported wire version: {} (this library supports versions 1 and 2)",
            v
        ))),
    }
}

/// Construct wire-format bytes with a single entry.
pub fn make_wire_bytes(key: &str, key_version: u32, value_bytes: &[u8]) -> Vec<u8> {
    make_wire_bytes_v(2, key, key_version, value_bytes)
}

/// Like [`make_wire_bytes`] but allows specifying the wire format version.
pub fn make_wire_bytes_v(
    wire_version: u32,
    key: &str,
    key_version: u32,
    value_bytes: &[u8],
) -> Vec<u8> {
    let wire = WireContext {
        version: wire_version,
        entries: vec![WireEntry {
            key: key.to_string(),
            key_version,
            value: value_bytes.to_vec(),
        }],
        scope_chain: Vec::new(),
    };
    bincode::serde::encode_to_vec(&wire, bincode::config::legacy()).unwrap_or_default()
}

#[cfg(test)]
pub(crate) mod test_helpers {
    pub use super::{make_wire_bytes, make_wire_bytes_v};
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ContextImportError, ContextImportPolicy, DisallowedKeyAction, RegistryBuilder};

    #[test]
    fn preserves_bincode_one_wire_bytes() {
        let legacy_bytes = [
            2, 0, 0, 0, // wire version
            1, 0, 0, 0, 0, 0, 0, 0, // entry count
            1, 0, 0, 0, 0, 0, 0, 0, b'k', // key
            1, 0, 0, 0, // key version
            2, 0, 0, 0, 0, 0, 0, 0, 42, 43, // value bytes
            0, 0, 0, 0, 0, 0, 0, 0, // scope count
        ];
        assert_eq!(make_wire_bytes("k", 1, &[42, 43]), legacy_bytes);
        let (entries, scopes) = deserialize_wire(&legacy_bytes).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key, "k");
        assert_eq!(entries[0].key_version, 1);
        assert_eq!(entries[0].value, [42, 43]);
        assert!(scopes.is_empty());
    }

    #[test]
    fn preserves_bincode_one_context_values() {
        let legacy_bytes = [42, 0, 0, 0, 0, 0, 0, 0];
        assert_eq!(42_u64.serialize_value().unwrap(), legacy_bytes);
    }

    #[test]
    fn rejects_excessive_outer_lengths_before_allocation() {
        // Entry count, key length, value length, and scope count.
        for offset in [4, 12, 25, 33] {
            let mut bytes = make_wire_bytes("k", 1, &[]);
            bytes[offset..offset + 8].copy_from_slice(&u64::MAX.to_le_bytes());
            let result = decode_wire_with_limit::<256>(&bytes);
            assert!(
                matches!(result, Err(ContextError::DeserializationFailed(ref e))
                    if e.contains("LimitExceeded")),
                "length at offset {offset} was not rejected by the decode budget"
            );
        }

        let wire = WireContext {
            version: WIRE_VERSION,
            entries: Vec::new(),
            scope_chain: vec!["scope".into()],
        };
        let mut bytes = bincode::serde::encode_to_vec(&wire, bincode::config::legacy()).unwrap();
        bytes[20..28].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(matches!(
            decode_wire_with_limit::<256>(&bytes),
            Err(ContextError::DeserializationFailed(e)) if e.contains("LimitExceeded")
        ));
    }

    #[test]
    fn decodes_legacy_scopes_versions_and_trailing_bytes() {
        for version in [1, 2] {
            let wire = WireContext {
                version,
                entries: vec![WireEntry {
                    key: "key".into(),
                    key_version: 7,
                    value: vec![0, 1, 255],
                }],
                scope_chain: vec!["remote".into(), "local".into()],
            };
            let mut bytes =
                bincode::serde::encode_to_vec(&wire, bincode::config::legacy()).unwrap();
            bytes.extend_from_slice(&[42, 43]);
            let (entries, scopes) = deserialize_wire(&bytes).unwrap();
            assert_eq!(entries[0].key, "key");
            assert_eq!(entries[0].key_version, 7);
            assert_eq!(entries[0].value, [0, 1, 255]);
            assert_eq!(scopes, ["remote", "local"]);
        }
    }

    #[test]
    fn rejects_truncated_contexts_and_invalid_utf8() {
        let bytes = make_wire_bytes("k", 1, &[42]);
        for end in 0..bytes.len() {
            assert!(deserialize_wire(&bytes[..end]).is_err());
        }

        let mut bytes = bytes;
        bytes[20] = 255;
        assert!(deserialize_wire(&bytes).is_err());
    }

    #[test]
    fn import_preflights_every_key_before_codecs_or_migrations() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let mut builder = RegistryBuilder::new();
        let decoded = calls.clone();
        builder.register_with::<u64>("allowed", |opts| {
            opts.version(2).codec(
                |value| Ok(value.to_le_bytes().to_vec()),
                move |_| {
                    decoded.fetch_add(1, Ordering::Relaxed);
                    Ok(42)
                },
            )
        });
        let migrated = calls.clone();
        builder.register_migration::<u64, u64>("allowed", 1, move |value| {
            migrated.fetch_add(1, Ordering::Relaxed);
            value
        });
        builder.register::<u64>("denied");
        builder.register_with::<u64>("local", |opts| opts.local_only());
        let map = builder.into_map();
        let registry = Registry::new(&map);
        let policy = ContextImportPolicy::allow_keys(["allowed"]);
        for version in [1, 2] {
            let wire = WireContext {
                version: WIRE_VERSION,
                entries: vec![
                    WireEntry {
                        key: "allowed".into(),
                        key_version: version,
                        value: 42_u64.to_le_bytes().to_vec(),
                    },
                    WireEntry {
                        key: "denied".into(),
                        key_version: 1,
                        value: vec![255],
                    },
                ],
                scope_chain: vec!["untrusted-label".into()],
            };
            let bytes = bincode::serde::encode_to_vec(&wire, bincode::config::legacy()).unwrap();
            assert!(matches!(
                deserialize_to_snapshot_with_policy(&registry, &bytes, &policy),
                Err(ContextImportError::Rejected { key }) if key == "denied"
            ));
        }
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        for version in [1, 2] {
            let bytes = make_wire_bytes("allowed", version, &42_u64.to_le_bytes());
            let snap = deserialize_to_snapshot_with_policy(&registry, &bytes, &policy).unwrap();
            assert_eq!(snap.values.len(), 1);
        }
        assert_eq!(calls.load(Ordering::Relaxed), 2);

        for key in ["unknown", "local"] {
            let bytes = make_wire_bytes(key, 1, &[]);
            assert!(matches!(
                deserialize_to_snapshot_with_policy(&registry, &bytes, &policy),
                Err(ContextImportError::Rejected { .. })
            ));
            assert!(deserialize_to_snapshot_with_policy(
                &registry,
                &bytes,
                &ContextImportPolicy::allow_all(),
            )
            .unwrap()
            .values
            .is_empty());
        }
    }

    #[test]
    fn policy_intersection_and_decode_errors_remain_distinct() {
        let left = ContextImportPolicy::allow_keys(["a", "b"]);
        let right = ContextImportPolicy::allow_keys(["b", "c"]);
        let combined = left.intersection(&right);
        let registry = Registry::empty();
        for key in ["a", "c"] {
            assert!(matches!(
                deserialize_to_snapshot_with_policy(
                    &registry,
                    &make_wire_bytes(key, 1, &[]),
                    &combined,
                ),
                Err(ContextImportError::Rejected { .. })
            ));
        }
        assert!(deserialize_to_snapshot_with_policy(
            &registry,
            &make_wire_bytes("b", 1, &[]),
            &combined,
        )
        .is_ok());
        assert!(matches!(
            deserialize_to_snapshot_with_policy(&registry, &[255], &combined),
            Err(ContextImportError::Decode(_))
        ));
    }

    #[test]
    fn drop_mode_skips_disallowed_values_and_preserves_strict_intersection() {
        let mut builder = RegistryBuilder::new();
        builder.register::<u64>("allowed");
        builder.register_with::<u64>("denied", |opts| {
            opts.codec(
                |value| Ok(value.to_le_bytes().to_vec()),
                |_| panic!("dropped values must not invoke a codec"),
            )
        });
        let map = builder.into_map();
        let registry = Registry::new(&map);
        let bytes = bincode::serde::encode_to_vec(
            WireContext {
                version: WIRE_VERSION,
                entries: vec![
                    WireEntry {
                        key: "allowed".into(),
                        key_version: 1,
                        value: 42_u64.to_le_bytes().to_vec(),
                    },
                    WireEntry {
                        key: "denied".into(),
                        key_version: 1,
                        value: vec![255],
                    },
                    WireEntry {
                        key: "future-key".into(),
                        key_version: 99,
                        value: vec![255],
                    },
                ],
                scope_chain: vec![],
            },
            bincode::config::legacy(),
        )
        .unwrap();
        let drop =
            ContextImportPolicy::allow_keys(["allowed"]).on_disallowed(DisallowedKeyAction::Drop);
        let strict = ContextImportPolicy::allow_keys(["allowed", "denied", "future-key"]);
        for policy in [
            drop.clone(),
            drop.intersection(&strict),
            strict.intersection(&drop),
        ] {
            let snapshot = deserialize_to_snapshot_with_policy(&registry, &bytes, &policy).unwrap();
            assert_eq!(snapshot.values.len(), 1);
            assert_eq!(
                snapshot.import_keys.as_deref().unwrap(),
                &["allowed", "denied", "future-key"]
            );
            let wider = snapshot
                .apply_import_policy(&ContextImportPolicy::allow_all())
                .unwrap();
            assert_eq!(wider.values.len(), 1);
            assert!(matches!(
                snapshot.apply_import_policy(&ContextImportPolicy::allow_keys(["allowed"])),
                Err(ContextImportError::Rejected { .. })
            ));
        }
        let rejecting = drop.intersection(&ContextImportPolicy::allow_keys(["allowed", "denied"]));
        assert!(matches!(
            deserialize_to_snapshot_with_policy(&registry, &bytes, &rejecting),
            Err(ContextImportError::Rejected { key }) if key == "future-key"
        ));
    }

    #[test]
    fn normalized_import_retains_unknown_keys_without_retaining_values_or_redecoding() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let decoded = calls.clone();
        let mut builder = RegistryBuilder::new();
        builder.register_with::<u64>("known", |opts| {
            opts.codec(
                |_| Ok(vec![]),
                move |_| {
                    decoded.fetch_add(1, Ordering::Relaxed);
                    Ok(42)
                },
            )
        });
        let map = builder.into_map();
        let registry = Registry::new(&map);
        for key in ["known", "future-key"] {
            let snapshot = deserialize_to_snapshot_with_policy(
                &registry,
                &make_wire_bytes(key, 1, &vec![0; 4096]),
                &ContextImportPolicy::allow_all(),
            )
            .unwrap();
            assert_eq!(snapshot.import_keys.as_deref().unwrap(), &[key]);
            assert!(matches!(
                snapshot.apply_import_policy(&ContextImportPolicy::allow_keys(["other"])),
                Err(ContextImportError::Rejected { .. })
            ));
            let filtered = snapshot
                .apply_import_policy(
                    &ContextImportPolicy::allow_keys(["other"])
                        .on_disallowed(DisallowedKeyAction::Drop),
                )
                .unwrap();
            assert!(filtered.values.is_empty());
            assert_eq!(filtered.import_keys.as_deref().unwrap(), &[key]);
        }
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn rejection_text_does_not_reflect_untrusted_wire_keys() {
        let key = "\u{1b}[31mforged\nlog-line".repeat(4096);
        let error = deserialize_to_snapshot_with_policy(
            &Registry::empty(),
            &make_wire_bytes(&key, 1, &[]),
            &ContextImportPolicy::allow_keys(["allowed"]),
        )
        .err()
        .unwrap();
        assert_eq!(
            error.to_string(),
            "remote context import rejected by receiver policy"
        );
        assert!(matches!(error, ContextImportError::Rejected { key: actual } if actual == key));
    }
}
