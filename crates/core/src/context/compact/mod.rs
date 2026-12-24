//! Model-backed context checkpoints and provider-neutral window accounting.

pub mod auto;
pub mod engine;
pub mod full_compact;
pub mod outcome;
pub mod policy;
pub(crate) mod retry;
pub mod window;

pub use engine::{create_compactor, CompactorOptions};
pub use full_compact::{
    create_full_compactor, FullCompactorOptions, AUTO_COMPACT_CIRCUIT_BREAKER_THRESHOLD,
    MAX_PROMPT_TOO_LONG_TRIM_ROUNDS,
};
pub use outcome::{
    CompactionDiagnostic, CompactionDiagnosticKind, CompactionDiagnosticStage, CompactionNoopReason,
};
