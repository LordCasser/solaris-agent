//! Non-intrusive sideband sampling engine with 100% Prefix KV Cache parity and sealed CAS commit.

pub(crate) mod commit;
pub(crate) mod sideband;

pub use commit::SidebandCommit;
pub use sideband::{SidebandCompleteFn, SidebandOptions};
pub(crate) use sideband::run_sideband;
