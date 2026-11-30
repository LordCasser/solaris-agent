//! Session orchestration layer: Directives, Conversations, HITL InteractionChannel, Watch, Timeline/Rewind, and Session.

pub mod directive;
pub mod interactions;
pub mod registry;
pub mod session;
pub(crate) mod timeline_commit;
pub mod watch;

pub use directive::{DirectiveBehavior, DirectiveOptions};
pub use interactions::{InteractionCallbackFn, InteractionChannel, InteractionSubscription};
pub use registry::{
    ConversationHandle, ConversationRegistry, CreateConversationOptions, ProbeOptions,
};
pub use session::{CredentialResolverFn, PostEventOptions, Session};
pub use watch::{MAX_WATCH_QUEUE_BYTES, MAX_WATCH_QUEUE_ITEMS, WatchStream};
