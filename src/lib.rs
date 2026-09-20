//! Foreground, blocking Unix process execution over `spar-command`'s
//! plan types. See the design doc:
//! docs/superpowers/specs/2026-09-15-spar-process-crate-design.md

pub mod exec;
pub mod job;
pub mod terminal;
pub mod system;

pub use exec::*;
pub use job::*;
pub use terminal::*;
pub use system::*;
