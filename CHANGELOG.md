# Changelog

## 0.2.1

- Add a local compact failure summary with default ASCII text and optional JSON.
- Include a portable agent skill for setup and targeted local debugging.
- Preserve 0.2.0 privacy hardening for exception details and trace files.

## 0.2.0
- Added versioned JSON event envelopes and explicit run scopes.
- Added bounded JSON runs/tree/call/path/errors/payload inspection with structured errors and snapshot cursors.
- Added optional OpenAI Chat Completions/Responses, Anthropic Messages, and LangChain adapters with local content capture, redaction, usage, and streaming lifecycle tracking.
- Added run/LLM details to the viewer and hardened HTML rendering and local HTTP access.
- Kept provider exception details out of enclosing trace logs and OpenTelemetry spans. New local log files default to owner-only access on POSIX.
- Preserved both LLM input and output in the viewer and bounded reads of oversized or malformed trace sources.
- Kept required core dependencies empty; SDKs install only through optional extras.

## v0.1.6
- Removed reverse-DNS lookup from viewer startup to avoid blocking on local hostname resolution.
- Exported lazy `get_otel_status()` diagnostics and reported existing OTEL provider conflicts without replacing the host provider.
- Added scoped Ruff checks, CI coverage summaries, a security policy, and a complete environment-variable reference.
- Added a real-Collector OTLP smoke script verifying async span relationships, errors, and shutdown export.
- Added guides for choosing standard logging, PyEzTrace, and the optional OpenTelemetry bridge.
- Added structured bug-report and feature-request forms.
- Set the GitHub homepage to the documentation site and added logging, tracing, OpenTelemetry, and observability topics.
- Linked the decision guides from the README, documentation navigation, and LLM documentation index.
- Corrected storage-exporter installation examples to include the required OTEL extra.

## v0.1.5
- Made async setup accept the same options and use the same transactional initialization as synchronous setup.
- Raised `SetupNotDoneError` consistently from uninitialized logging calls while preserving existing error messages.
- Fixed logging-context token cleanup when one context instance is nested or shared across tasks and threads.
- Made buffered-handler flushes reach the target handler, including targets with their own buffers.
- Added cancellation, context-reuse, and real-process shutdown regressions.

## v0.1.4
- Added optional browser opening, guided startup states, connection status, explicit retry, and separate read/trace timestamps to the live viewer.
- Added running-call badges and elapsed timers; excluded unfinished calls from outcome rates and displayed unavailable resource metrics explicitly.
- Made pause preserve the displayed snapshot while monitoring new calls and detecting log replacement.
- Identified the log by content rather than by viewer process, so restarting the viewer no longer looks like log replacement and discards the selected call.
- Detected same-size in-place log rewrites, which previously changed neither inode nor size and left reading offset by a partial record.
- Froze running-call timers on the first failed read instead of after the staleness delay, so elapsed time no longer counts past the last successful read and then jumps backwards.
- Hardened incremental log reading for partial UTF-8 writes, malformed records, unreadable sources, deep trees, and rotation-safe payload lookup.
- Applied CLI filters consistently to printing, performance analysis, and error searches.
- Added actionable stderr errors, reliable exit codes, validated arguments, and configurable terminal colors for scripted CLI use.
- Corrected runnable startup examples and documented CLI automation conventions and future improvements.
- Resolved the package version from installed metadata in one shared helper, fixing OpenTelemetry instrumentation and resource attributes that reported a hardcoded `0.1.3`, and making the source-checkout fallback independent of the working directory.
- Expanded CLI, HTTP, and live-viewer regression and smoke coverage, including a guard against re-hardcoding the version.

## v0.1.3
- Added native sync and async generator tracing while preserving generator protocol, lazy execution, context cleanup, and disabled-resource-metric behavior.
- Hardened concurrent child tracing with descriptor preservation, transactional patch rollback, and double-tracing protection.
- Added periodic and shutdown flushing for buffered logging, plus bounded metrics and viewer caches for long-running processes.
- Improved the viewer's large-log caching and corrupted-cycle handling.
- Preserved complete OpenTelemetry span payloads for S3 and Azure JSONL exporters and improved GCP credential refresh behavior.
- Made OpenTelemetry initialization thread-safe and remote-exporter fallback explicit rather than silently writing spans to stdout.
- Made structured logging tolerate non-JSON-native values, circular references, and malformed environment configuration.
- Corrected the supported Python range to 3.9+, expanded CI to Python 3.9–3.13, and enforced branch coverage.
- Corrected the canonical documentation URL, added package project links, updated the license year, and made `pyproject.toml` the single source of package metadata.

## v0.1.2
- Implemented trace sampling options

## v0.1.1
- Added Google Cloud OTLP support with ADC-based authentication for App Engine/GCP runtimes.
- Added `gcp` optional extra (`google-auth`) and updated OTEL documentation/examples for Cloud Trace endpoint usage.
- Updated package and OTEL resource version metadata to `0.1.1`.

## v0.1.0
- **Breaking (behavior):** trace() now initializes lazily on first use instead of automatically during module import.
- Improved viewer with more useful data.

## v0.0.14
- Added a convenience function `print()` for printing to the console with default EzTrace logger.
- New logging sinks for file and console
- Improvements to redaction

## v0.0.13
- **Breaking (behavior):** When file logging is enabled, the default file format is now JSON while the console remains colored output.
- Added `EZTRACE_CONSOLE_LOG_FORMAT` and `EZTRACE_FILE_LOG_FORMAT` to configure formats independently (legacy `EZTRACE_LOG_FORMAT` still sets both).
- Updated viewer/CLI messaging to require JSON **file** logs (not necessarily JSON console logs).
- **Breaking (behavior):** Periodic `metrics_summary` snapshots are no longer emitted into the main trace log stream; they are persisted to a sidecar file `"<logfile>.metrics"` for the viewer/UI.
- Viewer now prefers reading performance metrics snapshots from `"<logfile>.metrics"`, with fallback support for legacy in-log `metrics_summary` entries.
- Metrics scheduler runs only when metrics are enabled and file logging is enabled; console output shows only the final summary at process exit.

## v0.0.12
- Added CLI log analysis utilities (filtering, hierarchy formatting, performance summaries).
- Added memory tracking (RSS/peak/delta) to trace events and viewer display.
- Viewer improvements for JSON logs (metrics handling and richer node details).

## v0.0.11
- Enhanced trace viewer and CLI integration.
- Added redaction for argument/result previews (env-configurable and via API helpers).
- Expanded tracer previews/metadata to be safer and more informative.

## v0.0.10
- Added more logging configuration knobs (buffering, flush interval, disable file logging).
- Added CI/release GitHub workflows and expanded test coverage (including optional OpenTelemetry tests).
- Updated packaging metadata (dependency-free default install, newer Python classifiers, pytest config).

## v0.0.9
- Fixed class tracing to preserve descriptor semantics.

## v0.0.8
- Added optional OpenTelemetry integration (`pyeztrace[otel]`) and OTLP export bridge.
- Added interactive trace viewer and CLI tooling.

## v0.0.7
- Fixed issue with class method tracing.
- Added recursive tracing.
- Added double tracing prevention.

## v0.0.6
- Edge case fixes

## v0.0.5
- Fixed I/O error from logging library
- Cleaned up background logs

## v0.0.4
- Updated README with improved documentation and usage examples.

## v0.0.3
- Bug fixes:
  - Fixed issues with background process logs being captured.
  - Resolved I/O operation on closed file errors in logging.

## v0.0.2
- Cleared unnecessary dependencies.

## v0.0.1
- Initial release: PyEzTrace - Python tracing and logging library.
