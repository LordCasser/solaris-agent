//! Layer 2 execution engine: lean 11-phase `ConversationTurnDriver` decomposed into
//! BoundaryCommit, Sampling, Tool Dispatch, CompletionGate, 2-phase Recovery, Quotas,
//! Compaction, and Context Recall.

pub(crate) mod boundary;
pub(crate) mod compaction;
pub(crate) mod dispatch;
pub(crate) mod quotas;
pub(crate) mod recall;
pub(crate) mod recovery;
pub(crate) mod sampling;
pub(crate) mod settle;
pub(crate) mod turn_driver;
