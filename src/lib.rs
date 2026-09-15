//! Foreground, blocking Unix process execution over `spar-command`'s
//! plan types. See the design doc:
//! docs/superpowers/specs/2026-09-15-spar-process-crate-design.md

pub mod exec;

pub use exec::*;
