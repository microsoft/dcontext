use std::sync::atomic::{AtomicUsize, Ordering};

/// 0 means no limit.
static MAX_CONTEXT_SIZE: AtomicUsize = AtomicUsize::new(0);

/// Hard ceiling for inbound context bytes and bincode's decode accounting.
///
/// This is 64 MiB. It is independent of the outbound serialization limit.
pub const MAX_CONTEXT_DECODE_SIZE: usize = 64 * 1024 * 1024;

static MAX_CONTEXT_INPUT_SIZE: AtomicUsize = AtomicUsize::new(MAX_CONTEXT_DECODE_SIZE);

/// Default scope chain length limit.
const DEFAULT_MAX_SCOPE_CHAIN_LEN: usize = 64;

/// 0 means no limit; non-zero caps the scope chain to that many entries.
static MAX_SCOPE_CHAIN_LEN: AtomicUsize = AtomicUsize::new(DEFAULT_MAX_SCOPE_CHAIN_LEN);

/// Set the maximum serialized context size in bytes.
/// Serialization functions will return `ContextTooLarge` if exceeded.
/// Set to 0 to disable (default).
pub fn set_max_context_size(limit: usize) {
    MAX_CONTEXT_SIZE.store(limit, Ordering::Relaxed);
}

/// Get the current max context size limit. 0 means no limit.
pub fn max_context_size() -> usize {
    MAX_CONTEXT_SIZE.load(Ordering::Relaxed)
}

/// Set the maximum inbound context size in bytes.
///
/// Limits above [`MAX_CONTEXT_DECODE_SIZE`] return `ContextTooLarge` without
/// changing the configuration. Zero restores the finite 64 MiB default;
/// it does not disable decode limits. Configure this during startup.
///
/// This caps input bytes, not arbitrary allocations or work in application
/// deserializers, custom codecs, or migrations.
pub fn set_max_context_decode_size(limit: usize) -> Result<(), crate::error::ContextError> {
    if limit > MAX_CONTEXT_DECODE_SIZE {
        return Err(crate::error::ContextError::ContextTooLarge {
            size: limit,
            limit: MAX_CONTEXT_DECODE_SIZE,
        });
    }
    let limit = if limit == 0 {
        MAX_CONTEXT_DECODE_SIZE
    } else {
        limit
    };
    MAX_CONTEXT_INPUT_SIZE.store(limit, Ordering::Relaxed);
    Ok(())
}

/// Get the finite inbound context size limit. Defaults to 64 MiB.
pub fn max_context_decode_size() -> usize {
    MAX_CONTEXT_INPUT_SIZE.load(Ordering::Relaxed)
}

pub(crate) fn check_decode_size(size: usize) -> Result<(), crate::error::ContextError> {
    let limit = max_context_decode_size();
    if size > limit {
        Err(crate::error::ContextError::ContextTooLarge { size, limit })
    } else {
        Ok(())
    }
}

/// Check if a serialized size exceeds the configured limit.
/// Returns Ok(()) if within limit or no limit set.
pub(crate) fn check_size(size: usize) -> Result<(), crate::error::ContextError> {
    let limit = max_context_size();
    if limit > 0 && size > limit {
        Err(crate::error::ContextError::ContextTooLarge { size, limit })
    } else {
        Ok(())
    }
}

/// Set the maximum number of entries in the scope chain.
///
/// When the chain exceeds this limit, the oldest entries (from the remote
/// prefix) are dropped to keep the most recent scopes visible.
/// Set to 0 to disable the limit. Default is 64.
pub fn set_max_scope_chain_len(limit: usize) {
    MAX_SCOPE_CHAIN_LEN.store(limit, Ordering::Relaxed);
}

/// Get the current max scope chain length. 0 means no limit. Default is 64.
pub fn max_scope_chain_len() -> usize {
    MAX_SCOPE_CHAIN_LEN.load(Ordering::Relaxed)
}
