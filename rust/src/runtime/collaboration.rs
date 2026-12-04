//! Layer 4 cross-conversation collaboration: durable inbox, cycle-detecting `DependencyWaitGraph`,
//! multi-record delegation settlement orchestration, and `conversation_{spawn, configure, observe,
//! ask, delegate, send, cancel, terminate}` protocol helpers.

pub(crate) mod ask;
pub(crate) mod cancel;
pub(crate) mod configure;
pub(crate) mod delegate;
pub(crate) mod inbox;
pub(crate) mod observe;
pub(crate) mod send;
pub(crate) mod settlement;
pub(crate) mod spawn;
pub(crate) mod wait_graph;
