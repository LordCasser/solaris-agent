//! Pure tool infrastructure: registry assembly, built-in tool catalog, argument & evidence
//! storage, multimodal image artifacts, schema validation, projection, records, submit_turn_output,
//! and optional stdio MCP client.

pub(crate) mod arguments;
pub(crate) mod builtin_catalog;
pub(crate) mod evidence;
pub(crate) mod image_artifact;
#[cfg(feature = "mcp")]
pub(crate) mod mcp;
pub(crate) mod projection;
pub(crate) mod records;
pub(crate) mod registry;
pub(crate) mod schema;
pub(crate) mod submit_turn_output;
