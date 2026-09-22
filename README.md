# spar-process

Unix process execution for `spar-command`'s plan types: turns a command or pipeline plan into a running process (or several, piped together) and reports back what happened.

## What's here

- `exec` — foreground/blocking execution
- `stream` — bounded byte-streaming (`stream_command`, `stream_pipeline`), stdout and stderr kept separately tagged
- `job` — job control
- `terminal`, `system` — terminal and system process helpers

Uses process groups for cancellation and preserves per-process exit status. No Spar runtime `Value`/`Table`/`Stream`, no parser, no Sparsh dependency — just plans in, processes out.

Part of the [Spar](https://github.com/oraclevs/spar) toolchain.
License: MIT
