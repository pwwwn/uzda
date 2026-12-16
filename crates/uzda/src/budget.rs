use std::time::Duration;

/// Bytes of tool output kept in the trace. Protects the trace from a chatty command.
pub const MAX_OUTPUT: usize = 32 * 1024;
/// Combined live bytes per process. Bounds terminal output without limiting it to the trace prefix.
pub const LIVE_CAP: usize = 8 * 1024 * 1024;
/// Bytes per live chunk and maximum buffered fragment of a parallel output line.
pub const LIVE_CHUNK: usize = 8 * 1024;
/// Pending terminal events. Applies backpressure when stderr is slow.
pub const LIVE_QUEUE: usize = 32;
/// Tool calls executed per reply. Bounds fan-out from one model message.
pub const MAX_CALLS: usize = 16;
/// Bytes accepted for one query or injected message. Bounds request memory.
pub const MAX_QUERY: usize = 64 * 1024;
/// Bytes of a trace file. Guards against an unbounded trace on disk.
pub const MAX_TRACE: u64 = 8 * 1024 * 1024;
/// Total bytes read through manifest include tags; bounds nested and repeated imports.
pub const MAX_INCLUDES: u64 = 8 * 1024 * 1024;
/// Concurrent tool processes. Bounds external load from parallel calls.
pub const TOOL_SLOTS: usize = 8;
/// Frames kept for SSE replay. Bounds per-session memory.
pub const REPLAY: usize = 256;
/// Messages a live session accepts before rejecting new ones. Bounds memory
/// and keeps backpressure visible to participants as a 429.
pub const INBOX: usize = 64;
/// Characters of reconstructed context before percent trimming. Bounds prompt size.
pub const CONTEXT_CHARS: usize = 128 * 1024;
/// Attempts to allocate a fresh trace id. Bounds collision retries.
pub const ID_TRIES: usize = 64;
/// Wall-clock budget for one model request. Bounds a hung stream.
pub const MODEL_TIMEOUT: Duration = Duration::from_secs(120);
/// Traces listing cache TTL. Bounds directory scans on a busy listing endpoint.
pub const LISTING_TTL: Duration = Duration::from_secs(2);
/// Bytes of one model response body and of accumulated tool-call arguments.
/// Guards memory against a runaway or hostile stream.
pub const MAX_RESPONSE: usize = 1024 * 1024;
/// Bytes of a tool call name. Guards the schema and trace maps from absurd names.
pub const MAX_CALL_NAME: usize = 1024;
/// Characters kept from a provider's HTTP error body for diagnostics.
pub const ERROR_PREVIEW: usize = 500;
/// Total time to read diagnostic text after receiving an HTTP error status.
pub const ERROR_PREVIEW_TIMEOUT: Duration = Duration::from_millis(250);
/// Bytes of a skill instruction file. Guards against loading a huge file into context.
pub const MAX_SKILL: u64 = 1024 * 1024;
/// Longest stage name; leaves room for the reserved transfer_to_ prefix.
pub const STAGE_NAME: usize = 52;
/// Turns kept by the brief history mode. Keeps a short rolling window.
pub const BRIEF_TURNS: usize = 10;
/// Longest manifest name (stage, tool, skill) in bytes.
/// Keeps ids readable and traceable.
pub const NAME: usize = 64;
/// Consecutive model failures before the turn gives up. Bounds a retry storm.
pub const MAX_ERRORS: u32 = 3;
/// Base delay between model retries in milliseconds, multiplied by the attempt.
/// Bounds busy looping.
pub const BACKOFF_MS: u64 = 400;
/// Consecutive empty replies before answering with no_answer. Bounds empty loops.
pub const MAX_STALLS: u32 = 2;
/// Identical consecutive tool-call/result cycles before stopping a stuck agent.
pub const MAX_IDENTICAL_TOOL_CYCLES: u32 = 3;
/// Characters of a finish reason kept in the trace. Keeps the note short.
pub const REASON: usize = 200;
/// Traces returned by the listing endpoint. Bounds the response and scan cost.
pub const TRACES: usize = 100;
/// Concurrent model streams. One keeps provider load and cost predictable.
pub const MODEL_SLOTS: usize = 1;
/// TCP/TLS connect timeout for the model client. Bounds connection hangs.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Inline YAML scalar width. Keeps long trace messages off the header line.
pub const TRACE_INLINE_CHARS: usize = 100;
/// Maximum recursive matcher states for one pattern validation. Bounds pathological work.
pub const PATTERN_STEPS: usize = 100_000;
