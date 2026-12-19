//! Cross-cutting building blocks shared by every Prill service:
//! logging/tracing setup, graceful shutdown, ID generation and opaque
//! pagination cursors.

pub mod cursor;
pub mod flags;
pub mod id;
pub mod progress;
pub mod shutdown;
pub mod telemetry;
