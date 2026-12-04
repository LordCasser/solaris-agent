//! Layer 3 cross-conversation collaboration: durable inbox, cycle-detecting `DependencyWaitGraph`,
//! and `conversation_{spawn, observe, ask, delegate, send, cancel}` protocol helpers.

pub(crate) mod ask;
pub(crate) mod cancel;
pub(crate) mod delegate;
pub(crate) mod inbox;
pub(crate) mod observe;
pub(crate) mod send;
pub(crate) mod spawn;
pub(crate) mod wait_graph;
