# spar-process

Unix process execution over `spar-command`'s neutral command/pipeline plans.

The crate provides both the existing foreground/blocking execution APIs and a
bounded byte-streaming API (`stream_command` / `stream_pipeline`). Streaming
keeps stdout and stderr tagged separately, uses process groups for
cancellation, preserves per-process exit status, and deliberately contains no
Spar runtime `Value`, `Table`, `Stream`, parser, or Sparsh dependency.

See the original process-crate design history at
`docs/superpowers/specs/2026-09-15-spar-process-crate-design.md` in the
workspace-level planning history.
