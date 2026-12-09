//! Layer 5: Session orchestration facade — Directives, Conversations, Overrides, Timeline/Rewind,
//! Events, and re-exports of HITL InteractionChannel & WatchStream for backwards-compatible paths.

pub(crate) mod conversation;
pub mod directive;
pub(crate) mod events;
pub(crate) mod inspector;
pub(crate) mod overrides;
pub mod registry;
pub mod session;
pub(crate) mod timeline;

/// Backwards-compatible public re-export of HITL [`InteractionChannel`] moved to `crate::runtime::interaction`.
pub mod interactions {
    pub use crate::runtime::interaction::{
        InteractionCallbackFn, InteractionChannel, InteractionSubscription,
    };
}

/// Backwards-compatible public re-export of [`WatchStream`] and watch configuration moved to `crate::observation::watch`.
pub mod watch {
    pub use crate::observation::watch::{
        DEFAULT_WATCH_QUEUE_BYTES, DEFAULT_WATCH_QUEUE_ITEMS, MAX_CONFIGURED_WATCH_QUEUE_BYTES,
        MAX_CONFIGURED_WATCH_QUEUE_ITEMS, MAX_WATCH_QUEUE_BYTES, MAX_WATCH_QUEUE_ITEMS,
        MIN_WATCH_QUEUE_BYTES, MIN_WATCH_QUEUE_ITEMS, WATCH_EVENT_TYPES, WatchOptions,
        WatchServerOptions, WatchStream,
    };
}

pub use crate::observation::indexed::{
    ArtifactKind, ArtifactSlice, ArtifactSource, ArtifactSourceKind, BranchSummary,
    DEFAULT_READ_ARTIFACT_BYTES, InspectorSessionView, MAX_READ_ARTIFACT_BYTES,
    MessageSummariesOptions, MessageSummary, MessageSummaryPage, MessagesPage,
    MessagesPageOptions, MessagesPageQuery, ReadArtifactOptions, SessionSummary,
    SessionSummaryStatus, ToolFactsByRefsOptions, ToolFactsByRefsResult, ToolFactsOptions,
};
pub use crate::records::attempt::UsageQuery;
pub use conversation::{ConversationHandle, CreateConversationOptions, ProbeOptions};
pub use directive::{DirectiveBehavior, DirectiveOptions};
pub use events::PostToInboxOptions;
pub use inspector::SessionInspector;
pub use interactions::{InteractionCallbackFn, InteractionChannel, InteractionSubscription};
pub use overrides::UpdateMetadataOptions;
pub use registry::ConversationRegistry;
pub use session::{CredentialResolverFn, Session};
pub use watch::{
    DEFAULT_WATCH_QUEUE_BYTES, DEFAULT_WATCH_QUEUE_ITEMS, MAX_CONFIGURED_WATCH_QUEUE_BYTES,
    MAX_CONFIGURED_WATCH_QUEUE_ITEMS, MAX_WATCH_QUEUE_BYTES, MAX_WATCH_QUEUE_ITEMS,
    MIN_WATCH_QUEUE_BYTES, MIN_WATCH_QUEUE_ITEMS, WATCH_EVENT_TYPES, WatchOptions,
    WatchServerOptions, WatchStream,
};
