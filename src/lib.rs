//! Unix process execution over `spar-command`'s neutral plan types, with
//! foreground/blocking and bounded byte-streaming APIs. See the design doc:
//! docs/superpowers/specs/2026-09-15-spar-process-crate-design.md

pub mod direct;
pub mod exec;
pub mod job;
pub mod stream;
pub mod system;
pub mod terminal;

pub use direct::*;
pub use exec::*;
pub use job::*;
pub use stream::*;
pub use system::*;
pub use terminal::*;
