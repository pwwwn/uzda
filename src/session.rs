use crate::budget::{
    BACKOFF_MS, INBOX, MAX_CALLS, MAX_ERRORS, MAX_IDENTICAL_TOOL_CYCLES, MAX_STALLS, MODEL_TIMEOUT,
    REASON,
};

const MAX_LOOP_RECOVERY_ATTEMPTS: u8 = 5;
use crate::exec::{self, Call};
use crate::harness::{Harness, Stage};
use crate::model::{self, Message};
use crate::trace::{self, CallRecord, Entry, ResultRecord, Trace, UserText};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Semaphore, broadcast, mpsc, watch};

pub struct Inbox {
    pub from: Option<String>,
    pub text: String,
}

// A resumed trace gets a fresh channel, but its clients may keep the old cursor.
fn next_event_id(now: u64) -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    static LAST: AtomicU64 = AtomicU64::new(0);
    let mut last = LAST.load(Relaxed);
    loop {
        let next = now.max(last.saturating_add(1));
        match LAST.compare_exchange_weak(last, next, Relaxed, Relaxed) {
            Ok(_) => return next,
            Err(actual) => last = actual,
        }
    }
}

pub struct Frame {
    pub seq: u64,
    pub kind: String,
    pub body: String,
}

impl Frame {
    pub fn reload() -> Arc<Frame> {
        Arc::new(Frame {
            seq: 0,
            kind: "lagged".to_string(),
            body: "{\"reload\":true}".to_string(),
        })
    }
}

#[derive(Default)]
struct Replay {
    frames: VecDeque<Arc<Frame>>,
    evicted_through: u64,
}

pub struct Channel {
    tx: broadcast::Sender<Arc<Frame>>,
    replay: Mutex<Replay>,
}

impl Channel {
    pub fn new() -> Arc<Channel> {
        let (tx, _) = broadcast::channel(crate::budget::REPLAY);
        Arc::new(Channel {
            tx,
            replay: Mutex::new(Replay::default()),
        })
    }

    pub fn push(&self, frame: Frame) {
        let frame = Arc::new(frame);
        let mut replay = crate::lock(&self.replay);
        if replay.frames.len() == crate::budget::REPLAY
            && let Some(old) = replay.frames.pop_front()
        {
            replay.evicted_through = old.seq;
        }
        replay.frames.push_back(Arc::clone(&frame));
        let _ = self.tx.send(frame);
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Arc<Frame>> {
        self.tx.subscribe()
    }

    pub fn snapshot(&self, since: u64) -> Vec<Arc<Frame>> {
        let replay = crate::lock(&self.replay);
        let gap = since < replay.evicted_through;
        let mut out = if gap {
            vec![Frame::reload()]
        } else {
            Vec::new()
        };
        out.extend(
            replay
                .frames
                .iter()
                .filter(|f| f.seq > since || f.kind == "done")
                .cloned(),
        );
        out
    }
}

#[derive(Clone)]
pub struct Stop(watch::Sender<bool>);

impl Stop {
    pub fn cancel(&self) {
        let _ = self.0.send(true);
    }
}

#[derive(Clone)]
pub struct Stopped(watch::Receiver<bool>);

impl Stopped {
    pub fn is_set(&self) -> bool {
        *self.0.borrow()
    }

    pub async fn wait(&mut self) {
        let _ = self.0.wait_for(|s| *s).await;
    }
}

fn stop_pair() -> (Stop, Stopped) {
    let (tx, rx) = watch::channel(false);
    (Stop(tx), Stopped(rx))
}

pub struct Handle {
    pub inbox: mpsc::Sender<Inbox>,
    pub stop: Stop,
    pub channel: Arc<Channel>,
}

pub type Registry = Arc<Mutex<HashMap<String, Handle>>>;

struct LiveGuard {
    live: Registry,
    id: String,
}

impl Drop for LiveGuard {
    fn drop(&mut self) {
        crate::lock(&self.live).remove(&self.id);
    }
}

#[derive(Clone, Copy)]
pub enum End {
    Answer,
    Finish,
    TurnLimit(u64),
    TimeLimit(u64),
    Stopped,
    ModelDown,
    Refused,
    Truncated,
    Filtered,
    NoAnswer,
    LoopDetected,
    TraceError,
}

impl End {
    pub fn tag(self) -> &'static str {
        match self {
            Self::Answer => "answer",
            Self::Finish => "finish",
            Self::TurnLimit(_) => "turn_limit",
            Self::TimeLimit(_) => "time_limit",
            Self::Stopped => "stopped",
            Self::ModelDown => "model_down",
            Self::Refused => "refused",
            Self::Truncated => "truncated",
            Self::Filtered => "content_filter",
            Self::NoAnswer => "no_answer",
            Self::LoopDetected => "loop_detected",
            Self::TraceError => "trace_error",
        }
    }

    pub fn message(self) -> String {
        match self {
            Self::TurnLimit(n) => format!("turn limit ({n})"),
            Self::TimeLimit(s) => format!("time limit ({s}s)"),
            other => other.tag().replace('_', " "),
        }
    }
}

#[derive(Clone)]
pub struct Rig {
    pub http: reqwest::Client,
    pub req_http: reqwest::Client,
    pub model_gate: Arc<Semaphore>,
    pub tool_gate: Arc<Semaphore>,
    pub live: Registry,
}

pub struct RunResult {
    pub end: End,
    pub turns: u64,
    pub answer: Option<String>,
    pub message: String,
    pub text_output: std::io::Result<()>,
}

pub enum Transcript<'a> {
    Begin,
    Waiting,
    ToolPending,
    ModelChunk { yaml: &'a str, text: &'a str },
    ReasoningChunk { yaml: &'a str, text: &'a str },
    ReasoningEnd,
    Reset,
    Discard,
    Commit,
    Tools(&'a str),
    Record(&'a Entry, &'a str),
}

pub type TranscriptSink = Box<dyn FnMut(Transcript<'_>) -> std::io::Result<()> + Send>;

pub struct Terminal {
    pub tools: Option<mpsc::Sender<exec::LiveEvent>>,
    pub verbose: bool,
    pub text: Option<TextStream>,
    pub transcript: Option<TranscriptSink>,
}

pub struct TextStream {
    text: String,
    attempt_start: usize,
    closed: Option<std::io::Error>,
    terminal: bool,
}

impl Default for TextStream {
    fn default() -> Self {
        Self {
            text: String::new(),
            attempt_start: 0,
            closed: None,
            terminal: std::io::IsTerminal::is_terminal(&std::io::stdout()),
        }
    }
}

impl TextStream {
    fn append(&mut self, text: &str, mut out: impl std::io::Write) {
        if self.closed.is_some() || text.is_empty() {
            return;
        }
        self.text.push_str(text);
        if self.terminal
            && let Err(error) = out.write_all(text.as_bytes()).and_then(|()| out.flush())
        {
            self.closed = Some(error);
        }
    }

    fn commit_attempt(&mut self) {
        self.attempt_start = self.text.len();
    }

    fn reset(&mut self, mut out: impl std::io::Write) {
        if self.terminal && self.attempt_start < self.text.len() {
            let rows = display_rows(&self.text[self.attempt_start..], terminal_columns());
            let mut command = String::new();
            for row in 0..rows {
                command.push_str("\r\x1b[2K");
                if row + 1 < rows {
                    command.push_str("\x1b[1A");
                }
            }
            if let Err(error) = out.write_all(command.as_bytes()).and_then(|()| out.flush()) {
                self.closed = Some(error);
            }
        }
        self.text.truncate(self.attempt_start);
    }

    fn finish(mut self, mut out: impl std::io::Write, commit: bool) -> std::io::Result<()> {
        if commit && !self.terminal {
            if !self.text.is_empty() && !self.text.ends_with('\n') {
                self.text.push('\n');
            }
            if let Err(error) = out
                .write_all(self.text.as_bytes())
                .and_then(|()| out.flush())
            {
                self.closed = Some(error);
            }
        } else if commit
            && !self.text.is_empty()
            && !self.text.ends_with('\n')
            && let Err(error) = out.write_all(b"\n").and_then(|()| out.flush())
        {
            self.closed = Some(error);
        }
        match self.closed {
            Some(e) if e.kind() != std::io::ErrorKind::BrokenPipe => Err(e),
            _ => Ok(()),
        }
    }
}

fn terminal_columns() -> usize {
    std::env::var("COLUMNS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|columns| *columns > 0)
        .unwrap_or(80)
}

fn terminal_char_width(character: char) -> usize {
    match character {
        '\u{0300}'..='\u{036f}' | '\u{200c}'..='\u{200d}' | '\u{fe00}'..='\u{fe0f}' => 0,
        '\u{1100}'..='\u{115f}'
        | '\u{2e80}'..='\u{a4cf}'
        | '\u{ac00}'..='\u{d7a3}'
        | '\u{f900}'..='\u{faff}'
        | '\u{fe10}'..='\u{fe19}'
        | '\u{fe30}'..='\u{fe6f}'
        | '\u{ff01}'..='\u{ff60}'
        | '\u{ffe0}'..='\u{ffe6}'
        | '\u{1f300}'..='\u{1faff}'
        | '\u{20000}'..='\u{3fffd}' => 2,
        _ => 1,
    }
}

pub(crate) fn display_rows(text: &str, columns: usize) -> usize {
    let mut rows = 1usize;
    let mut column = 0usize;
    for character in text.chars() {
        if character == '\n' {
            rows += 1;
            column = 0;
        } else {
            let width = terminal_char_width(character);
            if width != 0 && column + width > columns {
                rows += 1;
                column = 0;
            }
            column += width;
        }
    }
    rows
}

#[cfg(test)]
#[test]
fn text_stream_preserves_fragments_and_adds_only_missing_newline() {
    let mut bytes = Vec::new();
    let mut stream = TextStream {
        terminal: false,
        ..TextStream::default()
    };
    stream.append("Bon", &mut bytes);
    assert!(bytes.is_empty());
    stream.append("jour\n", &mut bytes);
    stream.finish(&mut bytes, true).unwrap();
    assert_eq!(bytes, "Bonjour\n".as_bytes());

    let mut bytes = Vec::new();
    let mut stream = TextStream {
        terminal: false,
        ..TextStream::default()
    };
    stream.append("hello", &mut bytes);
    stream.finish(&mut bytes, true).unwrap();
    assert_eq!(bytes, b"hello\n");

    let mut bytes = Vec::new();
    let mut stream = TextStream {
        text: String::new(),
        closed: None,
        attempt_start: 0,
        terminal: true,
    };
    stream.append("discard me\n", &mut bytes);
    assert_eq!(bytes, b"discard me\n");
    stream.reset(&mut bytes);
    assert!(bytes.ends_with(b"\r\x1b[2K\x1b[1A\r\x1b[2K"));
    stream.append("accepted", &mut bytes);
    stream.finish(&mut bytes, true).unwrap();
    assert!(bytes.ends_with(b"accepted\n"));
}

#[derive(Clone, Default)]
pub struct RequestSnapshot(Arc<Mutex<Option<axum::body::Bytes>>>);

impl RequestSnapshot {
    pub fn bytes(&self) -> Option<axum::body::Bytes> {
        crate::lock(&self.0).clone()
    }
}

struct OutputPort {
    request_snapshot: Option<RequestSnapshot>,
    terminal: Option<Terminal>,
    channel: Arc<Channel>,
    transcript_error: Option<std::io::Error>,
    trace_id: String,
}

pub struct Session {
    output: OutputPort,
    rig: Rig,
    answer: Option<String>,
    failure: Option<String>,
    harness: Arc<Harness>,
    pub trace: Trace,
    stage: String,
    turns: u64,
    deadline: Option<Instant>,
    hitch: Option<String>,
    query: String,
    inbox: mpsc::Receiver<Inbox>,
    stop: Stopped,
    stalls: u32,
    errors: u32,
    loop_detected: bool,
    loop_recovery: bool,
    recovery_attempts: u8,
    recovery_match: Option<String>,
    recovery_prefix: Option<String>,
    recovery_prefix_committed: bool,
    recovery_corruption: bool,
    tool_cycles: VecDeque<String>,
    _guard: LiveGuard,
}

impl Session {
    pub fn new(
        rig: Rig,
        harness: Arc<Harness>,
        trace: Trace,
        query: String,
        hitch: Option<String>,
    ) -> crate::fail::Result<Session> {
        let channel = Channel::new();
        let (inbox_tx, inbox) = mpsc::channel(INBOX);
        let (stop, stopped) = stop_pair();
        let stage = trace::stage(&trace.entries, &harness.start, |name| {
            harness.stages.contains_key(name)
        });
        let deadline = harness
            .budget
            .time
            .and_then(|s| Instant::now().checked_add(Duration::from_secs(s)));
        {
            let mut live = crate::lock(&rig.live);
            match live.entry(trace.id.clone()) {
                std::collections::hash_map::Entry::Occupied(_) => {
                    return Err(crate::fail::Error::Conflict);
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(Handle {
                        inbox: inbox_tx,
                        stop,
                        channel: channel.clone(),
                    });
                }
            }
        }
        let guard = LiveGuard {
            live: rig.live.clone(),
            id: trace.id.clone(),
        };
        Ok(Session {
            output: OutputPort {
                request_snapshot: None,
                terminal: None,
                channel,
                transcript_error: None,
                trace_id: trace.id.clone(),
            },
            rig,
            answer: None,
            failure: None,
            harness,
            trace,
            stage,
            turns: 0,
            deadline,
            hitch,
            query,
            inbox,
            stop: stopped,
            stalls: 0,
            errors: 0,
            loop_detected: false,
            loop_recovery: false,
            recovery_attempts: 0,
            recovery_match: None,
            recovery_prefix: None,
            recovery_prefix_committed: false,
            recovery_corruption: false,
            tool_cycles: VecDeque::new(),
            _guard: guard,
        })
    }

    pub fn with_loop_recovery(mut self, enabled: bool) -> Self {
        self.loop_recovery = enabled;
        self
    }

    pub fn with_request_snapshot(mut self, snapshot: RequestSnapshot) -> Self {
        self.output.request_snapshot = Some(snapshot);
        self
    }

    pub fn with_terminal(mut self, terminal: Terminal) -> Self {
        self.output.terminal = Some(terminal);
        self
    }

    pub fn stop_handle(&self) -> Option<Stop> {
        crate::lock(&self.rig.live)
            .get(&self.trace.id)
            .map(|handle| handle.stop.clone())
    }

    pub fn channel(&self) -> Arc<Channel> {
        self.output.channel.clone()
    }

    fn emit(&self, kind: &str, body: Value) {
        self.output.emit(kind, body);
    }

    fn transcript(&mut self, event: Transcript<'_>) {
        self.output.transcript(event);
    }

    fn tool_details(&self) -> Option<&mpsc::Sender<exec::LiveEvent>> {
        self.output
            .terminal
            .as_ref()
            .filter(|terminal| terminal.verbose)?
            .tools
            .as_ref()
    }

    async fn emit_call(&mut self, call: &Call) {
        if self.output.terminal.is_none() {
            let args = trace::command_text(&call.trace_args)
                .map_or_else(|| call.trace_args.clone(), |text| json!(text));
            self.emit("call", json!({"name": call.name, "args": args}));
        } else if let Some(tx) = self.tool_details() {
            let line = format!("call: {}", crate::yaml::quote(&call.name));
            let _ = tx.send(exec::LiveEvent::Detail(line)).await;
        }
    }

    async fn emit_result(&mut self, name: &str, output: &str, status: &str) {
        if self.output.terminal.is_none() {
            self.emit(
                "result",
                json!({"name": name, "output": output, "status": status}),
            );
        } else if let Some(tx) = self.tool_details() {
            let line = format!("result: {} · {status}", crate::yaml::quote(name));
            let _ = tx.send(exec::LiveEvent::Detail(line)).await;
        }
    }
}

impl OutputPort {
    fn emit(&self, kind: &str, body: Value) {
        if self.terminal.is_some() {
            return;
        }
        if matches!(kind, "session_start" | "done" | "error" | "call" | "result") {
            eprintln!(
                "[{}] {} {}",
                self.trace_id,
                kind,
                match kind {
                    "call" => format!("name={}", body["name"]),
                    "result" => format!("name={} status={}", body["name"], body["status"]),
                    _ => body.to_string(),
                }
            );
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        self.channel.push(Frame {
            seq: next_event_id(now),
            kind: kind.to_string(),
            body: body.to_string(),
        });
    }

    fn transcript(&mut self, event: Transcript<'_>) {
        if self.transcript_error.is_none()
            && let Some(sink) = self
                .terminal
                .as_mut()
                .and_then(|terminal| terminal.transcript.as_mut())
        {
            self.transcript_error = sink(event).err();
        }
    }

    fn snapshot(&self, body: axum::body::Bytes) {
        if let Some(snapshot) = &self.request_snapshot {
            *crate::lock(&snapshot.0) = Some(body);
        }
    }

    fn is_chat(&self) -> bool {
        self.terminal
            .as_ref()
            .is_some_and(|terminal| terminal.transcript.is_some())
    }

    fn text_stream(&mut self) -> Option<&mut TextStream> {
        self.terminal
            .as_mut()
            .and_then(|terminal| terminal.text.as_mut())
    }
}

impl Session {
    async fn record(&mut self, e: Entry) {
        if self.trace.broken {
            return;
        }
        match self.trace.push(e).await {
            Ok(line) => {
                if let Some(entry) = self.trace.entries.last() {
                    self.output.transcript(Transcript::Record(entry, &line));
                }
            }
            Err(err) => {
                self.trace.broken = true;
                self.emit("error", json!({"message": format!("trace: {err}")}));
            }
        }
    }

    async fn record_tools(&mut self, calls: &[Call], results: Vec<ResultRecord>) {
        if self.trace.broken || calls.is_empty() {
            return;
        }
        let mut lines = String::new();
        for (index, (call, result)) in calls.iter().zip(&results).enumerate() {
            let (status, output) = match result {
                ResultRecord::Structured { ok, output, .. } => {
                    (if *ok { "ok" } else { "warn" }, output.as_str())
                }
                ResultRecord::Status { status, output, .. } => (status.as_str(), output.as_str()),
                ResultRecord::Legacy(_) => continue,
            };
            lines.push_str(&trace::tool_yaml(
                &call.name,
                &call.trace_args,
                status,
                output,
                if index == 0 { calls.len() } else { 0 },
            ));
        }
        let lines = match self.trace.append(lines).await {
            Ok(lines) => lines,
            Err(err) => {
                self.trace.broken = true;
                self.emit("error", json!({"message": format!("trace: {err}")}));
                return;
            }
        };
        self.trace.entries.extend(calls.iter().map(|call| {
            Entry::Call(CallRecord::Structured {
                name: call.name.clone(),
                args: call.trace_args.clone(),
            })
        }));
        self.trace
            .entries
            .extend(results.into_iter().map(Entry::Result));
        self.transcript(Transcript::Tools(&lines));
    }

    fn is_chat(&self) -> bool {
        self.output.is_chat()
    }

    fn user_entry(&self, from: Option<String>, text: String) -> Entry {
        if let Some(h) = &self.hitch {
            Entry::User(UserText::From {
                from: from.unwrap_or_else(|| h.clone()),
                text,
            })
        } else if let Some(from) = from {
            Entry::User(UserText::From { from, text })
        } else {
            Entry::User(UserText::Plain(text))
        }
    }

    fn exhausted(&self) -> Option<End> {
        if self.trace.broken {
            return Some(End::TraceError);
        }
        if self.stop.is_set() {
            return Some(End::Stopped);
        }
        if self.turns >= self.harness.budget.turns {
            return Some(End::TurnLimit(self.harness.budget.turns));
        }
        if self.deadline.is_some_and(|d| Instant::now() >= d) {
            return Some(End::TimeLimit(self.harness.budget.time.unwrap_or_default()));
        }
        None
    }

    fn fail(&mut self, message: String) {
        let provider_failure = message.starts_with("model error:");
        self.failure = Some(message.clone());
        if provider_failure {
            let detail = message.trim_start_matches("model error: ");
            let (code, summary) = if detail.starts_with("model connection:") {
                (
                    "model_connection",
                    "Could not connect to the configured model endpoint.",
                )
            } else if detail == "timeout" || detail == "partial response: timeout" {
                ("model_timeout", "The model request timed out.")
            } else {
                (
                    "model_error",
                    "The model provider could not complete this request.",
                )
            };
            self.emit(
                "error",
                json!({"code": code, "message": summary, "detail": detail}),
            );
        } else {
            self.emit("error", json!({"message": message}));
        }
    }

    async fn drain_inbox(&mut self) {
        while !self.trace.broken {
            let Ok(m) = self.inbox.try_recv() else { break };
            let entry = self.user_entry(m.from, m.text);
            self.record(entry).await;
            if self.trace.broken || self.output.terminal.is_some() {
                continue;
            }
            let body = match self.trace.entries.last() {
                Some(Entry::User(UserText::Plain(text))) => json!({"from": null, "text": text}),
                Some(Entry::User(UserText::From { from, text })) => {
                    json!({"from": from, "text": text})
                }
                _ => continue,
            };
            self.emit("user", body);
        }
    }

    pub async fn run(self) -> RunResult {
        self.run_with_trace().await.0
    }

    pub async fn run_with_trace(self) -> (RunResult, Trace) {
        self.run_script_with_trace(Vec::new()).await
    }

    pub async fn run_script_with_trace(mut self, turns: Vec<String>) -> (RunResult, Trace) {
        self.emit("session_start", json!({"trace_id": self.trace.id}));
        let query = std::mem::take(&mut self.query);
        let user = self.user_entry(None, query);
        self.record(user).await;
        let mut end = match self.exhausted() {
            Some(end) => end,
            None => self.cycle().await,
        };
        for turn in turns {
            if !matches!(end, End::Answer | End::Finish) || self.trace.broken {
                break;
            }
            self.answer = None;
            self.recovery_attempts = 0;
            self.recovery_match = None;
            self.recovery_prefix = None;
            self.recovery_prefix_committed = false;
            self.recovery_corruption = false;
            self.tool_cycles.clear();
            self.record(self.user_entry(None, turn)).await;
            end = match self.exhausted() {
                Some(end) => end,
                None => self.cycle().await,
            };
        }
        self.inbox.close();
        self.drain_inbox().await;
        let end = if self.trace.broken {
            End::TraceError
        } else {
            end
        };
        self.emit("done", json!({"reason": end.tag()}));
        let ok = matches!(end, End::Answer | End::Finish);
        let result = RunResult {
            end,
            turns: self.turns,
            answer: self.answer.filter(|_| ok),
            text_output: self.output.transcript_error.take().map_or_else(
                || {
                    self.output
                        .terminal
                        .take()
                        .and_then(|t| t.text)
                        .map_or(Ok(()), |text| text.finish(std::io::stdout().lock(), ok))
                },
                Err,
            ),
            message: match end {
                End::ModelDown
                | End::Truncated
                | End::Filtered
                | End::Refused
                | End::NoAnswer
                | End::LoopDetected => self.failure.unwrap_or_else(|| end.message()),
                _ => end.message(),
            },
        };
        (result, self.trace)
    }

    fn retryable_model_error(error: &str) -> bool {
        error.starts_with("model connection: ") || error.starts_with("model stream: ")
    }

    fn recovery_temperature(baseline: f64, attempt: u8, previous_was_corruption: bool) -> f64 {
        if previous_was_corruption {
            return baseline;
        }
        let increase = (0.05 * f64::from(attempt.min(4)) * 100.0).round() / 100.0;
        (((baseline + increase) * 100.0).round() / 100.0).min(2.0)
    }

    async fn cycle(&mut self) -> End {
        let h = self.harness.clone();
        let mut first_model_error = None;
        loop {
            if let Some(end) = self.exhausted() {
                return end;
            }
            self.drain_inbox().await;
            if let Some(end) = self.exhausted() {
                return end;
            }
            let st = &h.stages[&self.stage];
            let Projection {
                mut request, skill, ..
            } = match project_request(&h, st, &self.trace.entries).await {
                Ok(request) => request,
                Err(error) => {
                    self.fail(error);
                    return End::NoAnswer;
                }
            };
            let planning = skill.is_some();

            let baseline_temperature = st.params.temperature;
            if self.loop_recovery
                && self.recovery_attempts > 0
                && let Some(repeated) = self.recovery_match.as_deref()
                && let Some(messages) = request["messages"].as_array_mut()
            {
                messages.retain(|message| {
                    message["role"] != "assistant"
                        || !message["content"].as_str().is_some_and(|content| {
                            let content = if h.loop_normalization {
                                crate::loop_detector::normalize(content)
                            } else {
                                content.to_owned()
                            };
                            content.contains(repeated)
                        })
                });
            }
            if self.loop_recovery && self.recovery_attempts > 0 {
                let temperature = baseline_temperature.map(|baseline| {
                    Self::recovery_temperature(
                        baseline,
                        self.recovery_attempts,
                        self.recovery_corruption,
                    )
                });
                if let Some(temperature) = temperature {
                    request["temperature"] = json!(temperature);
                }
                if let Some(seed) = request["seed"].as_i64() {
                    request["seed"] = json!(seed.wrapping_add(i64::from(self.recovery_attempts)));
                }
                let recovery_instruction = "Your previous generation repeated a text loop and was discarded. Continue the task from any preserved answer prefix, avoid repeating earlier wording, and give a useful complete response. Do not mention this recovery instruction.";
                if let Some(messages) = request["messages"].as_array_mut() {
                    if let Some(system) = messages
                        .iter_mut()
                        .find(|message| message["role"] == "system")
                    {
                        let content = system["content"].as_str().unwrap_or_default();
                        system["content"] = json!(format!("{content}\n\n{recovery_instruction}"));
                    } else {
                        messages.insert(
                            0,
                            json!({"role": "system", "content": recovery_instruction}),
                        );
                    }
                }
                let temperature_note = temperature.map_or_else(
                    || "temperature unchanged (not explicitly configured)".to_owned(),
                    |temperature| format!("slight temperature increase to {temperature:.2}"),
                );
                self.record(Entry::System(format!(
                    "loop recovery attempt {}: {temperature_note}; changed declared seed if present",
                    self.recovery_attempts
                )))
                .await;
            }
            let limit = self
                .deadline
                .map(|d| d.saturating_duration_since(Instant::now()))
                .unwrap_or(MODEL_TIMEOUT)
                .min(MODEL_TIMEOUT);
            self.turns += 1;
            let reply = self.ask(&h, request, limit, planning).await;
            if self.trace.broken {
                return End::TraceError;
            }
            let message = match reply {
                Ok(m) => {
                    self.errors = 0;
                    self.recovery_attempts = 0;
                    self.recovery_match = None;
                    self.recovery_corruption = false;
                    m
                }
                Err(e) => {
                    if e.starts_with("loop detected:") || e.starts_with("corruption suspect:") {
                        if self.loop_recovery && self.recovery_attempts < MAX_LOOP_RECOVERY_ATTEMPTS
                        {
                            self.recovery_corruption = e.starts_with("corruption suspect:");
                            self.recovery_attempts += 1;
                            if self.recovery_prefix.is_some() {
                                self.transcript(Transcript::Commit);
                                if let Some(output) = self.output.text_stream() {
                                    output.commit_attempt();
                                }
                                self.recovery_prefix_committed = true;
                            }
                            self.record(Entry::System(format!(
                                "loop recovery: removed repeated suffix; retrying ({}/{MAX_LOOP_RECOVERY_ATTEMPTS})",
                                self.recovery_attempts
                            )))
                            .await;
                            continue;
                        }
                        let end = if e.starts_with("corruption suspect:") {
                            End::NoAnswer
                        } else {
                            End::LoopDetected
                        };
                        self.fail(e);
                        return end;
                    }
                    if e == "stopped" || self.stop.is_set() {
                        return End::Stopped;
                    }
                    if self.deadline.is_some_and(|d| Instant::now() >= d) {
                        return End::TimeLimit(self.harness.budget.time.unwrap_or_default());
                    }
                    self.errors += 1;
                    if first_model_error.is_none() && Self::retryable_model_error(&e) {
                        first_model_error = Some(e.clone());
                    }
                    if self.output.terminal.is_none() {
                        eprintln!(
                            "[{}] model attempt {} failed: {}",
                            self.trace.id, self.errors, e
                        );
                    }
                    let terminal_error = e.starts_with("response truncated")
                        || e.starts_with("response filtered")
                        || !Self::retryable_model_error(&e)
                        || self.errors >= MAX_ERRORS;
                    if terminal_error {
                        let end = if e.starts_with("response truncated") {
                            End::Truncated
                        } else if e.starts_with("response filtered") {
                            End::Filtered
                        } else {
                            End::ModelDown
                        };
                        let detail = first_model_error.as_deref().unwrap_or(&e);
                        let message = if matches!(end, End::Truncated | End::Filtered) {
                            e.clone()
                        } else {
                            format!("model error: {detail}")
                        };
                        if matches!(end, End::Truncated) {
                            self.record(Entry::System(message.clone())).await;
                        }
                        self.fail(message);
                        return end;
                    }
                    self.transcript(Transcript::Waiting);
                    let mut stopped = self.stop.clone();
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_millis(BACKOFF_MS * self.errors as u64)) => {},
                        _ = stopped.wait() => return End::Stopped,
                        _ = async {
                            match self.deadline {
                                Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                                None => std::future::pending::<()>().await,
                            }
                        } => return End::TimeLimit(self.harness.budget.time.unwrap_or_default()),
                    }
                    continue;
                }
            };
            if let Some(refusal) = &message.refusal {
                let note = format!("model refused: {refusal}");
                self.record(Entry::System(note.clone())).await;
                self.fail(note);
                return End::Refused;
            }
            if planning {
                let plan = message.content.unwrap_or_default();
                if !message.tool_calls.is_empty() {
                    self.fail("skill planning response included tool calls".to_string());
                    return End::NoAnswer;
                }
                if plan.trim().is_empty() {
                    self.stalls += 1;
                    self.fail(
                        "skill planning requires a non-empty text response without tool calls"
                            .to_string(),
                    );
                    if self.stalls >= MAX_STALLS {
                        return End::NoAnswer;
                    }
                    continue;
                }
                if self.trace.broken {
                    return End::TraceError;
                }
                self.stalls = 0;
                continue;
            }
            if let Some(end) = self.handle_reply(message).await {
                return end;
            }
            if self.loop_detected {
                return End::LoopDetected;
            }
        }
    }

    async fn handle_reply(&mut self, message: Message) -> Option<End> {
        let text = message.content.unwrap_or_default();
        let has_text = !text.trim().is_empty();
        if message.tool_calls.is_empty() {
            if !has_text {
                self.stalls += 1;
                if !matches!(self.trace.entries.last(), Some(Entry::System(s)) if s == "empty model reply")
                {
                    self.record(Entry::System("empty model reply".to_string()))
                        .await;
                }
                self.fail("empty model reply".to_string());
                return if self.stalls >= MAX_STALLS {
                    Some(End::NoAnswer)
                } else {
                    None
                };
            }
            self.answer = Some(text);
            return Some(End::Answer);
        }
        self.stalls = 0;
        let calls: Vec<Call> = message.tool_calls.into_iter().map(Call::parse).collect();
        let skills = &self.harness.stages[&self.stage].skills;
        let finish_at = calls.iter().position(|c| c.name == "finish");
        if finish_at.is_none()
            && calls.len() > 1
            && calls.iter().any(|c| skills.contains_key(&c.name))
        {
            let mut results = Vec::with_capacity(calls.len());
            for c in &calls {
                self.emit_call(c).await;
                let output = "skill must be called alone; no calls were executed";
                results.push(ResultRecord::Structured {
                    name: c.name.clone(),
                    ok: false,
                    output: output.into(),
                });
                self.emit_result(&c.name, output, "warn").await;
            }
            self.record_tools(&calls, results).await;
            self.fail("skill must be called alone; no calls were executed".to_string());
            return None;
        }

        if let Some(i) = finish_at {
            let mut results = Vec::with_capacity(calls.len());
            for (index, c) in calls.iter().enumerate() {
                self.emit_call(c).await;
                let result = if index != i {
                    "ignored: finish in same reply".to_string()
                } else if let Some(err) = &c.err {
                    err.clone()
                } else if !has_text {
                    "Provide the final answer as text; do not call finish without an answer."
                        .to_string()
                } else {
                    c.args
                        .get("reason")
                        .and_then(Value::as_str)
                        .unwrap_or("done")
                        .chars()
                        .take(REASON)
                        .collect()
                };
                let ok = index == i && has_text && c.err.is_none();
                self.emit_result(&c.name, &result, if ok { "ok" } else { "warn" })
                    .await;
                results.push(ResultRecord::Structured {
                    name: c.name.clone(),
                    ok,
                    output: result,
                });
            }
            self.record_tools(&calls, results).await;
            if !has_text || calls[i].err.is_some() {
                self.fail(
                    "finish requires a text answer; asking the model to continue".to_string(),
                );
                return None;
            }
            self.answer = Some(text);
            return Some(End::Finish);
        }
        self.run_calls(calls).await;
        None
    }

    async fn run_calls(&mut self, calls: Vec<Call>) {
        if !calls.is_empty() {
            self.transcript(Transcript::ToolPending);
        }
        let h = self.harness.clone();
        let mut transfer_seen = false;
        let mut jobs = Vec::with_capacity(calls.len());
        for (index, c) in calls.iter().enumerate() {
            self.emit_call(c).await;
            let ignored =
                c.name.starts_with("transfer_to_") && std::mem::replace(&mut transfer_seen, true);
            let gate = self.rig.tool_gate.clone();
            let http = self.rig.req_http.clone();
            let harness = h.clone();
            let stage = self.stage.clone();
            let call = c.clone();
            let trace_broken = self.trace.broken;
            let live = self
                .output
                .terminal
                .as_ref()
                .and_then(|terminal| terminal.tools.as_ref())
                .map(|tx| exec::Live {
                    tx: tx.clone(),
                    id: index,
                    parallel: calls.len() > 1,
                });
            jobs.push(tokio::spawn(async move {
                if trace_broken {
                    exec::Outcome::err("interrupted: trace error".to_string())
                } else if index >= MAX_CALLS {
                    exec::Outcome::err(format!("ignored: call limit {MAX_CALLS}"))
                } else if ignored {
                    exec::Outcome::err("ignored: one transition per reply".to_string())
                } else {
                    exec::execute(gate, harness, http, stage, call, live).await
                }
            }));
        }
        let mut results = Vec::with_capacity(calls.len());
        let mut stopped = self.stop.clone();
        let mut interrupted: Option<&str> = None;
        for (index, c) in calls.iter().enumerate() {
            if self.trace.broken && interrupted.is_none() {
                interrupted = Some("interrupted: trace error");
            }
            let result = if jobs[index].is_finished() {
                // A call that finished before the stop signal keeps its real
                // output; do not let the biased stop branch shadow it.
                Some((&mut jobs[index]).await)
            } else if interrupted.is_none() {
                tokio::select! {
                    biased;
                    result = &mut jobs[index] => Some(result),
                    _ = stopped.wait() => { interrupted = Some("interrupted: stop requested"); None },
                    _ = async {
                        match self.deadline {
                            Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                            None => std::future::pending::<()>().await,
                        }
                    } => { interrupted = Some("interrupted: time limit"); None },
                }
            } else {
                None
            };
            let result = match result {
                Some(result) => result,
                None => {
                    for job in &mut jobs[index..] {
                        if !job.is_finished() {
                            job.abort();
                        }
                    }
                    (&mut jobs[index]).await
                }
            };
            let out = result.unwrap_or_else(|e| {
                if e.is_cancelled() {
                    exec::Outcome::err(interrupted.unwrap_or("interrupted").to_string())
                } else {
                    exec::Outcome::err(format!("execution: {e}"))
                }
            });
            self.emit_result(&c.name, &out.text, &out.status).await;
            results.push(ResultRecord::from_status(
                c.name.clone(),
                out.status,
                out.text,
            ));
        }
        let start = self.trace.entries.len();
        let cycle_fingerprint = tool_cycle_fingerprint(&calls, &results, &self.stage);
        self.record_tools(&calls, results).await;
        if self.trace.broken {
            return;
        }
        self.tool_cycles.push_back(cycle_fingerprint);
        while self.tool_cycles.len() > MAX_IDENTICAL_TOOL_CYCLES as usize * 8 {
            self.tool_cycles.pop_front();
        }
        if repeated_tool_cycle(&self.tool_cycles) {
            let message = format!(
                "loop detected: tool-call cycle repeated {MAX_IDENTICAL_TOOL_CYCLES} times"
            );
            self.record(Entry::System(message.clone())).await;
            self.fail(message);
            self.loop_detected = true;
            return;
        }
        let next_stage = trace::stage(&self.trace.entries[start..], &self.stage, |name| {
            h.stages.contains_key(name)
        });
        if next_stage != self.stage {
            self.stage = next_stage;
        }
    }

    async fn stream_trace_scalar(
        &mut self,
        scalar: &mut trace::ModelScalar,
        observed: &mut String,
        entry_index: &mut Option<usize>,
        text: &str,
        reasoning: bool,
    ) -> bool {
        if text.is_empty() {
            return true;
        }
        let line = scalar.format(text).to_owned();
        observed.push_str(text);
        if let Err(error) = self.trace.write(&line).await {
            self.trace.broken = true;
            self.emit("error", json!({"message": format!("trace: {error}")}));
            return false;
        }
        self.trace.open_scalar = true;
        if reasoning {
            self.transcript(Transcript::ReasoningChunk { yaml: &line, text });
        }
        if let Some(index) = *entry_index {
            let entry = &mut self.trace.entries[index];
            match (reasoning, entry) {
                (true, Entry::Reasoning(value)) | (false, Entry::Model(value)) => {
                    value.push_str(text);
                }
                _ => unreachable!("stream entry kind is stable"),
            }
        } else {
            *entry_index = Some(self.trace.entries.len());
            self.trace.entries.push(if reasoning {
                Entry::Reasoning(text.to_owned())
            } else {
                Entry::Model(text.to_owned())
            });
        }
        true
    }

    async fn stream_model_text(
        &mut self,
        scalar: &mut trace::ModelScalar,
        observed: &mut String,
        entry_index: &mut Option<usize>,
        text: &str,
        planning: bool,
    ) -> bool {
        if text.is_empty() {
            return true;
        }
        scalar.set_separator(self.trace.open_scalar);
        let line = scalar.format(text).to_owned();
        observed.push_str(text);
        if self.is_chat() {
            self.transcript(Transcript::ModelChunk { yaml: &line, text });
        } else if !planning {
            if let Some(output) = self.output.text_stream() {
                output.append(text, std::io::stdout().lock());
            } else {
                self.emit("delta", json!({"content": text}));
            }
        }
        if let Err(error) = self.trace.write(&line).await {
            self.trace.broken = true;
            self.emit("error", json!({"message": format!("trace: {error}")}));
            return false;
        }
        self.trace.open_scalar = true;
        if let Some(index) = *entry_index {
            let Some(Entry::Model(value)) = self.trace.entries.get_mut(index) else {
                unreachable!("stream entry kind is stable");
            };
            value.push_str(text);
        } else {
            *entry_index = Some(self.trace.entries.len());
            self.trace.entries.push(Entry::Model(text.to_owned()));
        }
        true
    }

    fn discard_streamed_attempt(&mut self) {
        if self.is_chat() {
            self.transcript(Transcript::Discard);
        }
        if let Some(output) = self.output.text_stream() {
            output.reset(std::io::stdout().lock());
        } else if !self.is_chat() {
            self.emit("reset", json!({"scope": "current_model_attempt"}));
        }
    }

    async fn ask(
        &mut self,
        h: &Harness,
        request: Value,
        limit: Duration,
        planning: bool,
    ) -> Result<Message, String> {
        let expires = tokio::time::Instant::now() + limit;
        let gate = self.rig.model_gate.clone();
        let mut stopped = self.stop.clone();
        let permit = match gate.try_acquire() {
            Ok(p) => p,
            Err(_) => {
                self.transcript(Transcript::Waiting);
                tokio::select! {
                    p = gate.acquire() => p.map_err(|_| "queue closed".to_owned())?,
                    _ = stopped.wait() => return Err("stopped".to_string()),
                    _ = tokio::time::sleep_until(expires) => return Err("timeout".to_string()),
                }
            }
        };
        if self.stop.is_set() {
            return Err("stopped".to_string());
        }
        let http = self.rig.http.clone();
        self.transcript(Transcript::Begin);
        let body = axum::body::Bytes::from(
            serde_json::to_vec(&request).map_err(|error| format!("model request: {error}"))?,
        );
        self.output.snapshot(body.clone());
        let (tx, mut rx) = mpsc::channel::<model::ModelDelta>(1);
        let (detector_tx, detector_rx) = std::sync::mpsc::channel::<(String, usize)>();
        let (loop_tx, loop_rx) =
            tokio::sync::watch::channel::<Option<crate::loop_detector::Evidence>>(None);
        let detector_answers: Vec<String> = self
            .trace
            .entries
            .iter()
            .filter_map(|entry| match entry {
                Entry::Model(text) => Some(if self.harness.loop_normalization {
                    crate::loop_detector::normalize(text)
                } else {
                    text.clone()
                }),
                _ => None,
            })
            .filter(|text| text.chars().count() >= 96)
            .collect();
        let detector_signal = loop_tx.clone();
        let emitter_position = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let detector_emitter_position = emitter_position.clone();
        let check_recovery_noise = self.loop_recovery && self.recovery_attempts > 0;
        let loop_normalization = h.loop_normalization;
        let detector = tokio::task::spawn_blocking(move || {
            let mut detector = crate::loop_detector::Detector::new(loop_normalization);
            while let Ok((text, offset)) = detector_rx.recv() {
                if let Some(mut evidence) = detector.push_with_previous(
                    &text,
                    offset,
                    &detector_answers,
                    check_recovery_noise,
                ) {
                    evidence.emitter_byte =
                        detector_emitter_position.load(std::sync::atomic::Ordering::Relaxed);
                    evidence.detector_lag =
                        evidence.emitter_byte.saturating_sub(evidence.detected_byte);
                    detector_signal.send_replace(Some(evidence));
                    break;
                }
            }
        });
        let endpoint = h
            .stages
            .get(&self.stage)
            .map(|stage| stage.endpoint.as_str())
            .filter(|endpoint| !endpoint.is_empty())
            .unwrap_or(&h.endpoint);
        let network = async {
            let call = model::call_model_at(&http, endpoint, h, body, Some(tx));
            let mut network_loop_rx = loop_rx.clone();
            if network_loop_rx.borrow().is_some() {
                return Err("loop detected".to_string());
            }
            tokio::select! {
                r = tokio::time::timeout_at(expires, call) => r.unwrap_or_else(|_| Err("timeout".into())),
                _ = stopped.wait() => Err("stopped".to_string()),
                changed = network_loop_rx.changed() => {
                    if changed.is_ok() && network_loop_rx.borrow().is_some() {
                        Err("loop detected".to_string())
                    } else {
                        Err("model stream closed".to_string())
                    }
                }
            }
        };
        let consume = async {
            let initial_trace_len = self.trace.len;
            let initial_open_scalar = self.trace.open_scalar;
            let initial_entries_len = self.trace.entries.len();
            let mut scalar = trace::ModelScalar::streaming(initial_open_scalar);
            let mut reasoning_scalar = trace::ModelScalar::reasoning(initial_open_scalar);
            let mut observed = String::new();
            let mut observed_reasoning = String::new();
            let mut reasoning_display_open = false;
            let mut model_entry_index = None;
            let mut reasoning_entry_index = None;
            let mut generated_bytes = 0usize;
            let mut loop_rx = loop_rx.clone();
            let mut loop_evidence = None;
            loop {
                tokio::select! {
                    biased;
                    changed = loop_rx.changed(), if loop_evidence.is_none() => {
                        if changed.is_ok() {
                            loop_evidence = loop_rx.borrow_and_update().clone();
                            if loop_evidence.is_some() {
                                break;
                            }
                        }
                    }
                    delta = rx.recv() => {
                        let Some(delta) = delta else { break };
                        if !delta.reasoning.is_empty() {
                            reasoning_scalar.set_separator(self.trace.open_scalar);
                            if !self.stream_trace_scalar(
                                &mut reasoning_scalar,
                                &mut observed_reasoning,
                                &mut reasoning_entry_index,
                                &delta.reasoning,
                                true,
                            ).await {
                                break;
                            }
                            reasoning_display_open = true;
                        }
                        let text = delta.content;
                        if text.is_empty() {
                            continue;
                        }
                        if reasoning_display_open {
                            self.transcript(Transcript::ReasoningEnd);
                            reasoning_display_open = false;
                        }
                        let offset = generated_bytes;
                        generated_bytes += text.len();
                        emitter_position.store(generated_bytes, std::sync::atomic::Ordering::Relaxed);
                        let _ = detector_tx.send((text.clone(), offset));
                        if !self.stream_model_text(
                            &mut scalar,
                            &mut observed,
                            &mut model_entry_index,
                            &text,
                            planning,
                        ).await {
                            break;
                        }
                    }
                }
            }
            drop(detector_tx);
            let _ = detector.await;
            if loop_evidence.is_none() {
                loop_evidence = loop_rx.borrow().clone();
            }
            let recorded = !observed.is_empty();
            let streamed_reasoning = !observed_reasoning.is_empty();
            if loop_evidence.is_none() && self.is_chat() {
                if reasoning_display_open {
                    self.transcript(Transcript::ReasoningEnd);
                }
                self.transcript(Transcript::Commit);
            }
            if let Some(evidence) = &loop_evidence {
                if evidence.previous_answer {
                    self.recovery_match = evidence.matched_text.clone();
                    self.recovery_prefix = None;
                }
                let prefix = observed
                    .get(..evidence.cutoff_byte.min(observed.len()))
                    .unwrap_or_default()
                    .to_owned();
                if self.loop_recovery
                    && !prefix.is_empty()
                    && !evidence.recovery_noise
                    && !evidence.previous_answer
                {
                    self.recovery_prefix.get_or_insert_with(|| prefix.clone());
                }
                let retained_prefix = self.recovery_prefix.clone();
                if let Err(error) = self
                    .trace
                    .rollback_stream(initial_trace_len, initial_open_scalar)
                    .await
                {
                    self.trace.broken = true;
                    self.emit(
                        "error",
                        json!({"message": format!("trace rollback: {error}")}),
                    );
                } else {
                    self.trace.entries.truncate(initial_entries_len);
                    self.discard_streamed_attempt();
                    if let Some(retained_prefix) = retained_prefix {
                        let mut prefix_scalar = trace::ModelScalar::streaming(initial_open_scalar);
                        let yaml = prefix_scalar.format(&retained_prefix).to_owned();
                        if !self.recovery_prefix_committed {
                            if let Err(error) = self.trace.write(&yaml).await {
                                self.trace.broken = true;
                                self.emit(
                                    "error",
                                    json!({"message": format!("trace retained prefix: {error}")}),
                                );
                            }
                            self.trace.open_scalar = true;
                            self.trace
                                .entries
                                .push(Entry::Model(retained_prefix.clone()));
                            self.recovery_prefix_committed = true;
                        }
                        if self.is_chat() {
                            self.transcript(Transcript::ModelChunk {
                                yaml: &yaml,
                                text: &retained_prefix,
                            });
                        } else if let Some(output) = self.output.text_stream() {
                            if !self.recovery_prefix_committed {
                                output.append(&retained_prefix, std::io::stdout().lock());
                                output.commit_attempt();
                            }
                        } else {
                            self.emit("delta", json!({"content": retained_prefix}));
                        }
                    }
                }
            }
            (
                recorded && loop_evidence.is_none(),
                streamed_reasoning && loop_evidence.is_none(),
                loop_evidence,
            )
        };
        let (out, (recorded, streamed_reasoning, loop_evidence)) = tokio::join!(network, consume);
        if loop_evidence.is_none()
            && let Some(output) = self.output.text_stream()
        {
            output.commit_attempt();
        }
        drop(permit);
        if self.trace.broken {
            return Err("trace write failed".into());
        }
        if let Some(evidence) = loop_evidence {
            let message = if evidence.recovery_noise {
                "corruption suspect: recovery response contains strongly corrupted mixed-script text"
                    .to_owned()
            } else if evidence.previous_answer {
                format!(
                    "loop detected: response repeated at least {} normalized characters from a previous assistant answer",
                    evidence.cycle_chars
                )
            } else {
                format!(
                    "loop detected: response repeated a {}-character text cycle {} times",
                    evidence.cycle_chars, evidence.copies
                )
            };
            let reason = if evidence.recovery_noise {
                "corruption_suspect"
            } else if evidence.previous_answer {
                "previous_answer_repeat"
            } else {
                "periodic_loop"
            };
            self.record(Entry::Detection {
                reason: reason.into(),
                detector_lag: evidence.detector_lag,
            })
            .await;
            self.record(Entry::System(message.clone())).await;
            return Err(message);
        }
        match out {
            Ok(mut m) => {
                if recorded
                    && let Some(Entry::Model(text)) = self
                        .trace
                        .entries
                        .iter()
                        .rev()
                        .find(|entry| matches!(entry, Entry::Model(_)))
                {
                    m.content = Some(text.clone());
                }
                if !streamed_reasoning && !m.reasoning.is_empty() {
                    // Some providers only expose reasoning in the completed
                    // response; streaming providers have already recorded it.
                    self.record(Entry::Reasoning(std::mem::take(&mut m.reasoning)))
                        .await;
                }
                match m.finish_reason.as_deref() {
                    Some("length") => {
                        Err("response truncated: raise params.max_tokens".to_string())
                    }
                    Some("content_filter") => Err("response filtered: content_filter".to_string()),
                    _ => Ok(m),
                }
            }
            Err(e) => {
                if recorded {
                    Err(format!("partial response: {e}"))
                } else {
                    Err(e)
                }
            }
        }
    }
}

fn tool_cycle_fingerprint(calls: &[Call], results: &[ResultRecord], stage: &str) -> String {
    let payload = serde_json::json!({
        "stage": stage,
        "calls": calls.iter().map(|call| (&call.name, &call.trace_args)).collect::<Vec<_>>(),
        "results": results,
    });
    let bytes = serde_json::to_vec(&payload).expect("tool cycle is serializable");
    let digest = ring::digest::digest(&ring::digest::SHA256, &bytes);
    digest
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn repeated_tool_cycle(cycles: &VecDeque<String>) -> bool {
    let len = cycles.len();
    (1..=len / MAX_IDENTICAL_TOOL_CYCLES as usize).any(|period| {
        (0..period).all(|offset| {
            let expected = &cycles[len - period + offset];
            (1..MAX_IDENTICAL_TOOL_CYCLES as usize)
                .all(|repeat| cycles[len - period * repeat + offset] == *expected)
        })
    })
}

enum ModelNote<'a> {
    EmptyReply,
    Diagnostic(&'a str),
}

impl<'a> ModelNote<'a> {
    fn from_system(text: &'a str) -> Option<Self> {
        if text == "empty model reply" {
            Some(Self::EmptyReply)
        } else if text.starts_with("model refused: ") || text.starts_with("response truncated:") {
            Some(Self::Diagnostic(text))
        } else {
            None
        }
    }

    fn text(&self) -> &str {
        match self {
            Self::EmptyReply => {
                "Your previous reply was empty. Respond with text or an available tool call."
            }
            Self::Diagnostic(text) => text,
        }
    }
}

fn result_status(result: &ResultRecord) -> &str {
    match result {
        ResultRecord::Structured { ok: true, .. } => "ok",
        ResultRecord::Structured { .. } => "warn",
        ResultRecord::Status { status, .. } => status,
        ResultRecord::Legacy(_) => "warn",
    }
}

fn result_name(result: &ResultRecord) -> &str {
    match result {
        ResultRecord::Structured { name, .. } | ResultRecord::Status { name, .. } => name,
        ResultRecord::Legacy(_) => "",
    }
}

fn result_output(result: &ResultRecord) -> &str {
    match result {
        ResultRecord::Structured { output, .. }
        | ResultRecord::Status { output, .. }
        | ResultRecord::Legacy(output) => output,
    }
}

fn pending_skill<'a>(stage: &Stage, entries: &'a [Entry]) -> Option<&'a str> {
    if stage.skills.is_empty() {
        return None;
    }
    for (index, entry) in entries.iter().enumerate().rev() {
        match entry {
            Entry::Model(text) if !text.trim().is_empty() => return None,
            Entry::System(text) if text.starts_with("model refused: ") => return None,
            Entry::Result(result)
                if result_status(result) == "ok"
                    && stage.skills.contains_key(result_name(result))
                    && result_output(result).strip_prefix("skill activated: ") == Some(result_name(result))
                    && index.checked_sub(1).is_some_and(|prev| {
                        matches!(&entries[prev],
                            Entry::Call(CallRecord::Structured { name: call, .. }) if call == result_name(result))
                    }) =>
            {
                return Some(result_name(result));
            }
            _ => {}
        }
    }
    None
}

pub struct Projection<'a> {
    pub request: Value,
    pub skill: Option<&'a str>,
    pub history: crate::harness::HistoryWindow<'a>,
}

pub async fn project_request<'a>(
    harness: &Harness,
    stage: &'a Stage,
    entries: &'a [Entry],
) -> Result<Projection<'a>, String> {
    let skill = pending_skill(stage, entries);
    let instruction = if let Some(name) = skill {
        let text = exec::read_skill(&stage.skills[name])
            .await
            .map_err(|e| format!("skill {name}: {e}"))?;
        Some((name.to_owned(), text))
    } else {
        None
    };
    let history = stage.history.window(entries);
    let messages = build_selected_context(&history, stage, instruction.as_ref());
    let schemas = if skill.is_some() {
        &[][..]
    } else {
        &stage.schemas
    };
    Ok(Projection {
        request: model::request_body_with_params(
            stage.model.as_deref().unwrap_or(&harness.model),
            &stage.params,
            messages,
            schemas,
        ),
        skill,
        history,
    })
}

#[cfg(test)]
fn build_context(entries: &[Entry], st: &Stage, skill: Option<&(String, String)>) -> Vec<Value> {
    build_selected_context(&st.history.window(entries), st, skill)
}

fn build_selected_context(
    window: &crate::harness::HistoryWindow<'_>,
    st: &Stage,
    skill: Option<&(String, String)>,
) -> Vec<Value> {
    let mut system = st.system.clone();
    if let Some((name, instr)) = skill {
        system.push_str(&format!("\n\nSkill {name} (planning turn only):\n{instr}\n\nWrite a concise actionable plan for yourself based on this skill and the current task. Do not answer the user or call tools in this turn."));
    }
    let planning = skill.is_some();
    let window_entries: Vec<_> = window.iter().collect();
    let mut entries = window_entries
        .iter()
        .enumerate()
        .filter(|(_, entry)| match **entry {
            Entry::Stage(_) | Entry::Reasoning(_) | Entry::Meta { .. } => false,
            Entry::System(text) => ModelNote::from_system(text).is_some(),
            _ => true,
        })
        .map(|(_, entry)| *entry)
        .enumerate()
        .peekable();
    let mut b = ContextBuilder::new();
    b.out.push(json!({"role": "system", "content": system}));
    while let Some((_, entry)) = entries.peek().copied() {
        if !planning
            && matches!(
                entry,
                Entry::Model(_) | Entry::Call(CallRecord::Structured { .. })
            )
        {
            let mut calls = entries.clone();
            let text = if let Entry::Model(text) = entry {
                calls.next();
                Some(text.as_str())
            } else {
                None
            };
            if calls
                .peek()
                .is_some_and(|(_, e)| structured_call(e).is_some())
            {
                let mut results = calls.clone();
                let mut count = 0;
                while results
                    .next_if(|(_, e)| structured_call(e).is_some())
                    .is_some()
                {
                    count += 1;
                }
                let mut tail = results.clone();
                let valid = calls.clone().take(count).all(|(_, call)| {
                    tail.next().is_some_and(|(_, result)| {
                        structured_call(call).map(|(name, _)| name)
                            == structured_result(result).map(|(name, _)| name)
                    })
                }) && !tail
                    .peek()
                    .is_some_and(|(_, e)| structured_result(e).is_some());
                if valid {
                    b.flush();
                    b.tool_turn(calls.take(count).zip(results), count, text);
                    entries = tail;
                } else {
                    // Consume the whole invalid call run so no suffix becomes native.
                    if let Some(text) = text {
                        b.text("assistant", text);
                    }
                    for (_, call) in calls.take(count) {
                        b.text("assistant", &call.text());
                    }
                    entries = results;
                }
                continue;
            }
        }
        entries.next();
        match entry {
            Entry::Stage(_)
            | Entry::Reasoning(_)
            | Entry::Detection { .. }
            | Entry::Meta { .. }
            | Entry::ProxyRequest(_)
            | Entry::ProxyResponse(_) => {}
            Entry::User(_) | Entry::Result(_) => b.text("user", &entry.text()),
            Entry::System(text) => {
                if let Some(note) = ModelNote::from_system(text) {
                    b.text("user", note.text());
                }
            }
            Entry::Model(text) => b.text("assistant", text),
            Entry::Call(_) => b.text("assistant", &entry.text()),
        }
    }
    b.flush();
    b.out
}

/// Accumulates consecutive same-role text into one message, flushing before a
/// tool turn so native calls stay separate from prose.
struct ContextBuilder {
    out: Vec<Value>,
    buf: String,
    role: &'static str,
}

impl ContextBuilder {
    fn new() -> Self {
        Self {
            out: Vec::new(),
            buf: String::new(),
            role: "",
        }
    }

    fn flush(&mut self) {
        if !self.buf.is_empty() {
            self.out
                .push(json!({"role": self.role, "content": std::mem::take(&mut self.buf)}));
        }
    }

    fn text(&mut self, role: &'static str, t: &str) {
        if self.role != role {
            self.flush();
            self.role = role;
        }
        if !self.buf.is_empty() {
            self.buf.push_str("\n\n");
        }
        self.buf.push_str(t);
    }
}

fn structured_call(e: &Entry) -> Option<(&str, &Value)> {
    match e {
        Entry::Call(CallRecord::Structured { name, args }) => Some((name, args)),
        _ => None,
    }
}

fn structured_result(e: &Entry) -> Option<(&str, &str)> {
    match e {
        Entry::Result(ResultRecord::Structured { name, output, .. })
        | Entry::Result(ResultRecord::Status { name, output, .. }) => Some((name, output)),
        _ => None,
    }
}

impl ContextBuilder {
    fn tool_turn<'a>(
        &mut self,
        pairs: impl Iterator<Item = ((usize, &'a Entry), (usize, &'a Entry))>,
        count: usize,
        text: Option<&str>,
    ) {
        let assistant = self.out.len();
        self.out.push(Value::Null);
        let mut calls = Vec::with_capacity(count);
        for ((index, call), (_, result)) in pairs {
            if let (Some((name, args)), Some((_, output))) =
                (structured_call(call), structured_result(result))
            {
                let id = format!("call_{index}");
                calls.push(json!({
                    "id": id,
                    "type": "function",
                    "function": {"name": name, "arguments": args.to_string()}
                }));
                self.out
                    .push(json!({"role": "tool", "tool_call_id": id, "content": output}));
            }
        }
        self.out[assistant] = json!({"role": "assistant", "content": text, "tool_calls": calls});
    }
}

#[cfg(test)]
mod behavior_tests {
    use super::*;
    use crate::harness::History;
    use crate::model::{Function, ToolCall};

    async fn session() -> Session {
        crate::install_ring_provider();
        let path = std::env::temp_dir().join(format!(
            "uzda-behavior-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await
            .unwrap();
        let _ = std::fs::remove_file(path);
        let stage = |next| Stage {
            system: String::new(),
            schemas: vec![],
            tools: HashMap::new(),
            reqs: HashMap::new(),
            skills: HashMap::new(),
            next,
            history: History::default(),
            model: None,
            endpoint: String::new(),
            params: Default::default(),
        };
        let harness = Arc::new(Harness {
            dir: Default::default(),
            endpoint: String::new(),
            model: String::new(),
            key: String::new(),
            params: Default::default(),
            loop_normalization: true,
            budget: Default::default(),
            start: "a".into(),
            stages: HashMap::from([
                ("a".into(), stage(vec!["b".into(), "c".into()])),
                ("b".into(), stage(vec![])),
                ("c".into(), stage(vec![])),
            ]),
        });
        let rig = Rig {
            http: reqwest::Client::new(),
            req_http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
            model_gate: Arc::new(Semaphore::new(1)),
            tool_gate: Arc::new(Semaphore::new(1)),
            live: Arc::new(Mutex::new(HashMap::new())),
        };
        Session::new(
            rig,
            harness,
            Trace {
                id: "test".into(),
                file,
                entries: vec![],
                len: 0,
                broken: false,
                open_scalar: false,
            },
            String::new(),
            None,
        )
        .ok()
        .unwrap()
    }

    async fn mock_model_sequence(
        responses: Vec<String>,
    ) -> (String, tokio::task::JoinHandle<Vec<Value>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let mut requests = Vec::new();
            for content in responses {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut chunk = [0u8; 4096];
                let (header_end, content_length) = loop {
                    let count = socket.read(&mut chunk).await.unwrap();
                    assert_ne!(count, 0, "client closed before sending a request");
                    request.extend_from_slice(&chunk[..count]);
                    if let Some(end) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&request[..end]);
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                line.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .and_then(|value| value.trim().parse::<usize>().ok())
                            })
                            .expect("request content length");
                        if request.len() >= end + 4 + length {
                            break (end, length);
                        }
                    }
                };
                let body = &request[header_end + 4..header_end + 4 + content_length];
                requests.push(serde_json::from_slice(body).unwrap());

                let event = serde_json::json!({
                    "choices": [{"delta": {"content": content}, "finish_reason": "stop"}]
                });
                let response_body = format!("data: {event}\n\ndata: [DONE]\n\n");
                let headers = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    response_body.len()
                );
                socket.write_all(headers.as_bytes()).await.unwrap();
                socket.write_all(response_body.as_bytes()).await.unwrap();
            }
            requests
        });
        (format!("http://{address}/v1/chat/completions"), handle)
    }

    async fn mock_model_slow_fragments(
        content: String,
        fragment_chars: usize,
        delay: Duration,
    ) -> (String, tokio::task::JoinHandle<usize>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0u8; 4096];
            loop {
                let count = socket.read(&mut chunk).await.unwrap();
                assert_ne!(count, 0, "client closed before sending a request");
                request.extend_from_slice(&chunk[..count]);
                if let Some(end) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&request[..end]);
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .and_then(|value| value.trim().parse::<usize>().ok())
                        })
                        .expect("request content length");
                    if request.len() >= end + 4 + length {
                        break;
                    }
                }
            }
            socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\nconnection: keep-alive\r\n\r\n").await.unwrap();
            let mut sent = 0;
            for fragment in content
                .chars()
                .collect::<Vec<_>>()
                .chunks(fragment_chars.max(1))
            {
                let event = serde_json::json!({
                    "choices": [{"delta": {"content": fragment.iter().collect::<String>()}, "finish_reason": null}]
                });
                let body = format!("data: {event}\n\n");
                let framed = format!("{:x}\r\n{}\r\n", body.len(), body);
                if socket.write_all(framed.as_bytes()).await.is_err() {
                    break;
                }
                sent += 1;
                tokio::time::sleep(delay).await;
            }
            let _ = socket
                .write_all(b"9\r\ndata: [DONE]\n\n\r\n0\r\n\r\n")
                .await;
            sent
        });
        (format!("http://{address}/v1/chat/completions"), handle)
    }

    fn call(name: &str) -> ToolCall {
        ToolCall {
            function: Function {
                name: name.into(),
                arguments: "{}".into(),
            },
        }
    }

    #[tokio::test]
    async fn empty_nudge_is_single_trace_entry_and_merged_in_context() {
        let mut s = session().await;
        s.record(Entry::User(UserText::Plain("question".into())))
            .await;
        assert!(
            s.handle_reply(Message {
                content: None,
                tool_calls: vec![],
                ..Default::default()
            })
            .await
            .is_none()
        );
        let h = s.harness.clone();
        let messages = build_context(&s.trace.entries, &h.stages["a"], None);
        assert_eq!(messages.len(), 2);
        assert_eq!(
            messages[1]["content"],
            "question\n\nYour previous reply was empty. Respond with text or an available tool call."
        );
        assert!(matches!(
            s.handle_reply(Message {
                content: None,
                tool_calls: vec![],
                ..Default::default()
            })
            .await,
            Some(End::NoAnswer)
        ));
        assert_eq!(
            s.trace
                .entries
                .iter()
                .filter(|e| matches!(e, Entry::System(t) if t == "empty model reply"))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn context_is_read_only_even_with_a_live_trace() -> anyhow::Result<()> {
        let mut s = session().await;
        s.record(Entry::User(UserText::Plain("question".into())))
            .await;
        let stage = &s.harness.stages["a"];
        let entries = s.trace.entries.clone();
        let len = s.trace.file.metadata().await?.len();
        let live = crate::lock(&s.rig.live).len();
        let first = build_context(&entries, stage, None);
        assert_eq!(first, build_context(&s.trace.entries, stage, None));
        assert_eq!(first[1]["content"], "question");
        assert_eq!(s.trace.entries, entries);
        assert_eq!(s.trace.file.metadata().await?.len(), len);
        assert_eq!(crate::lock(&s.rig.live).len(), live);
        Ok(())
    }

    #[test]
    fn tool_groups_ignore_lifecycle_notes_and_degrade_at_history_boundary() -> anyhow::Result<()> {
        let dir = ManifestFixture::new()?;
        dir.write("manifest.yaml", "models: [{name: default, url: 'http://localhost/v1'}]\nstages: [{name: full, desc: Full}, {name: brief, desc: Brief, history: brief}]\n")?;
        let h = crate::harness::compile(&dir.0.join("manifest.yaml"))?;
        let entries = vec![
            Entry::System("start".into()),
            Entry::Call(CallRecord::Structured {
                name: "a".into(),
                args: json!({}),
            }),
            Entry::System("done: old".into()),
            Entry::Call(CallRecord::Structured {
                name: "b".into(),
                args: json!({}),
            }),
            Entry::Stage("brief".into()),
            Entry::Result(ResultRecord::Structured {
                name: "a".into(),
                ok: true,
                output: "first".into(),
            }),
            Entry::Result(ResultRecord::Structured {
                name: "b".into(),
                ok: true,
                output: "second".into(),
            }),
        ];
        let full = build_context(&entries, &h.stages["full"], None);
        let calls = full[1]["tool_calls"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("missing native calls"))?;
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0]["id"], "call_0");
        assert_eq!(calls[1]["id"], "call_1");
        for (call, result) in calls.iter().zip(&full[2..]) {
            assert_eq!(result["role"], "tool");
            assert_eq!(call["id"], result["tool_call_id"]);
        }
        assert_eq!(full.len(), 4);
        let mut clipped = entries;
        clipped.extend((0..6).map(|i| Entry::User(UserText::Plain(format!("message {i}")))));
        let brief = build_context(&clipped, &h.stages["brief"], None);
        assert!(
            brief
                .iter()
                .all(|message| message.get("tool_calls").is_none() && message["role"] != "tool")
        );
        assert!(brief.iter().any(|message| {
            message["role"] == "user"
                && message["content"]
                    .as_str()
                    .is_some_and(|text| text.contains("first") && text.contains("second"))
        }));
        Ok(())
    }

    #[tokio::test]
    async fn status_tool_results_remain_native_in_followup_context() {
        let s = session().await;
        let entries = [
            Entry::User(UserText::Plain("find the value".into())),
            Entry::Call(CallRecord::Structured {
                name: "search_docs".into(),
                args: json!({"query": "retry"}),
            }),
            Entry::Result(ResultRecord::Status {
                name: "search_docs".into(),
                status: "404".into(),
                output: "not found".into(),
            }),
        ];

        let context = build_context(&entries, &s.harness.stages["a"], None);
        assert_eq!(context.len(), 4);
        assert_eq!(context[1]["role"], "user");
        assert_eq!(context[2]["role"], "assistant");
        assert_eq!(
            context[2]["tool_calls"][0]["function"]["name"],
            "search_docs"
        );
        assert_eq!(context[3]["role"], "tool");
        assert_eq!(context[3]["content"], "not found");
        assert_eq!(
            context[3]["tool_call_id"],
            context[2]["tool_calls"][0]["id"]
        );
    }

    #[tokio::test]
    async fn incomplete_tool_batch_cannot_project_a_valid_looking_suffix() {
        let s = session().await;
        let entries = [
            Entry::Model("Checking.".into()),
            Entry::Call(CallRecord::Structured {
                name: "a".into(),
                args: json!({}),
            }),
            Entry::Call(CallRecord::Structured {
                name: "b".into(),
                args: json!({}),
            }),
            Entry::Result(ResultRecord::Structured {
                name: "b".into(),
                ok: true,
                output: "second".into(),
            }),
        ];
        let context = build_context(&entries, &s.harness.stages["a"], None);
        assert_eq!(context.len(), 3);
        assert_eq!(
            context[1],
            json!({"role": "assistant", "content": "Checking.\n\na({})\n\nb({})"})
        );
        assert_eq!(context[2], json!({"role": "user", "content": "second"}));
        let mut extra = entries[2..].to_vec();
        extra.push(entries[3].clone());
        let context = build_context(&extra, &s.harness.stages["a"], None);
        assert!(
            context
                .iter()
                .all(|message| message.get("tool_calls").is_none() && message["role"] != "tool")
        );
    }

    #[tokio::test]
    async fn snapshot_matches_provider_request_bytes() -> anyhow::Result<()> {
        let fixture = ManifestFixture::new()?;
        for replace in [false, true] {
            let (endpoint, received) = crate::netmock::mock_model_raw("data: [DONE]\n\n").await;
            let mode = if replace { "replace" } else { "overlay" };
            fixture.write("request.yaml", &format!(
                    "models: [{{name: default, url: {}}}]\nmessages:\n  - name: demo\n    val: [{{user: example}}]\nstages:\n  - name: main\n    desc: Main.\n    history: {{use: demo, mode: {mode}}}\n",
                    endpoint.trim_end_matches("/chat/completions")
                ))?;
            let harness = crate::harness::compile(&fixture.0.join("request.yaml"))?;
            let mut session = session().await;
            let snapshot = RequestSnapshot::default();
            session = session.with_request_snapshot(snapshot.clone());
            let entries = [
                Entry::User(UserText::Plain("live question".into())),
                Entry::Call(CallRecord::Structured {
                    name: "read".into(),
                    args: json!({}),
                }),
                Entry::Result(ResultRecord::Structured {
                    name: "read".into(),
                    ok: true,
                    output: "live result".into(),
                }),
            ];
            let projection = project_request(&harness, &harness.stages["main"], &entries)
                .await
                .map_err(anyhow::Error::msg)?;
            let messages = projection.request["messages"].as_array().unwrap();
            assert_eq!(
                messages.iter().any(|m| m.get("tool_calls").is_some()),
                !replace
            );
            assert_eq!(messages.iter().any(|m| m["role"] == "tool"), !replace);
            assert_eq!(messages.iter().any(|m| m["content"] == "example"), replace);
            let expected = serde_json::to_vec(&projection.request)?;
            session
                .ask(&harness, projection.request, Duration::from_secs(3), false)
                .await
                .map_err(anyhow::Error::msg)?;
            assert_eq!(received.await?, expected);
            assert_eq!(snapshot.bytes().as_deref(), Some(expected.as_slice()));
            assert!(session.trace.entries.is_empty());
        }
        Ok(())
    }

    #[tokio::test]
    async fn http_dump_reproduces_planning_request_at_trace_prefix() -> anyhow::Result<()> {
        use axum::{Router, routing::get};

        let fixture = ManifestFixture::new()?;
        let (endpoint, received) = crate::netmock::mock_model_raw(concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"A concrete plan.\"}}]}\n\n",
            "data: [DONE]\n\n"
        ))
        .await;
        fixture.write("manifest.yaml", &format!(
                "models: [{{name: default, url: {}}}]\nskills:\n  - name: review\n    instr: !file review.md\nbudget: {{turns: 1}}\n",
                endpoint.trim_end_matches("/chat/completions")
            ))?;
        fixture.write(
            "review.md",
            "Inspect the evidence before drawing conclusions.",
        )?;
        let manifest = fixture.0.join("manifest.yaml");
        let harness = Arc::new(crate::harness::compile(&manifest)?);
        let trace = Trace::create()
            .await
            .map_err(|e| anyhow::anyhow!("{e:?}"))?;
        let id = trace.id.clone();
        struct RemoveTrace(std::path::PathBuf);
        impl Drop for RemoveTrace {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }
        let trace_file = RemoveTrace(trace::trace_path(&id).map_err(|e| anyhow::anyhow!("{e:?}"))?);
        let mut s = Session::new(
            session().await.rig.clone(),
            harness.clone(),
            trace,
            "Review this.".into(),
            None,
        )
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
        let user = Entry::User(UserText::Plain("Review this.".into()));
        s.record(user).await;
        s.handle_reply(Message {
            tool_calls: vec![call("review")],
            ..Default::default()
        })
        .await;
        let at = s.trace.entries.len();
        assert_eq!(at, 3);
        assert!(matches!(s.cycle().await, End::TurnLimit(1)));
        let sent = received.await?;
        let before = tokio::fs::read(&trace_file.0).await?;
        assert!(!String::from_utf8_lossy(&before).contains("Inspect the evidence"));

        let app = crate::api::App::build(&manifest, harness)?;
        let router = Router::new()
            .route("/dump/{id}", get(crate::api::dump))
            .with_state(app);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/dump/{id}", listener.local_addr()?);
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(3))
            .build()?;
        let result = async {
            let historical: Value = client
                .get(format!("{url}?at={at}"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            assert_eq!(historical["meta"]["planning_skill"], "review");
            assert_eq!(serde_json::to_vec(&historical["request"])?, sent);
            let latest: Value = client
                .get(&url)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            assert!(latest["meta"]["planning_skill"].is_null());
            assert_eq!(latest["request"]["tool_choice"], "auto");
            assert_eq!(tokio::fs::read(&trace_file.0).await?, before);
            Ok::<(), anyhow::Error>(())
        }
        .await;
        server.abort();
        result
    }

    #[tokio::test]
    async fn planning_refusal_is_not_recorded_as_a_plan() -> anyhow::Result<()> {
        let (endpoint, request) = crate::netmock::mock_model(
                "data: {\"choices\":[{\"delta\":{\"content\":\"not a plan\",\"refusal\":\"declined\"}}]}\n\ndata: [DONE]\n\n",
            ).await;
        let mut s = session().await;
        Arc::get_mut(&mut s.harness)
            .ok_or_else(|| anyhow::anyhow!("shared test harness"))?
            .endpoint = endpoint;
        let fixture = ManifestFixture::new()?;
        fixture.write("review.md", "Plan a review.")?;
        Arc::get_mut(&mut s.harness)
            .ok_or_else(|| anyhow::anyhow!("shared test harness"))?
            .stages
            .get_mut(&s.stage)
            .ok_or_else(|| anyhow::anyhow!("missing test stage"))?
            .skills
            .insert("review".into(), fixture.0.join("review.md"));
        s.handle_reply(Message {
            tool_calls: vec![call("review")],
            ..Default::default()
        })
        .await;
        assert!(matches!(s.cycle().await, End::Refused));
        assert_eq!(
            s.trace.entries[2..],
            [
                Entry::Model("not a plan".into()),
                Entry::System("model refused: declined".into())
            ]
        );
        let request = request.await?;
        assert!(
            request["messages"][0]["content"]
                .as_str()
                .is_some_and(|text| text.contains("planning turn only"))
        );
        Ok(())
    }

    #[tokio::test]
    async fn special_calls_emit_one_result_each() {
        let mut s = session().await;
        s.handle_reply(Message {
            content: Some("answer".into()),
            tool_calls: vec![call("x"), call("finish"), call("y")],
            ..Default::default()
        })
        .await;
        let frames = s.channel().snapshot(0);
        let kinds: Vec<_> = frames
            .iter()
            .filter(|f| f.kind == "call" || f.kind == "result")
            .map(|f| f.kind.as_str())
            .collect();
        assert_eq!(
            kinds,
            ["call", "result", "call", "result", "call", "result"]
        );
        let records: Vec<_> = s
            .trace
            .entries
            .iter()
            .filter(|e| matches!(e, Entry::Call(_) | Entry::Result(_)))
            .collect();
        assert_eq!(records.len(), 6);
    }

    #[tokio::test]
    async fn excess_calls_get_results_and_inbox_preserves_sender() {
        let mut s = session().await;
        let tx = crate::lock(&s.rig.live).get("test").unwrap().inbox.clone();
        tx.try_send(Inbox {
            from: Some("alice".into()),
            text: "hello".into(),
        })
        .unwrap();
        s.drain_inbox().await;
        assert!(
            matches!(&s.trace.entries[0], Entry::User(UserText::From { from, text }) if from == "alice" && text == "hello")
        );
        let calls = (0..MAX_CALLS + 1)
            .map(|_| Call::parse(call("unknown")))
            .collect();
        s.run_calls(calls).await;
        let frames = s.channel().snapshot(0);
        assert_eq!(
            frames.iter().filter(|f| f.kind == "call").count(),
            MAX_CALLS + 1
        );
        assert_eq!(
            frames.iter().filter(|f| f.kind == "result").count(),
            MAX_CALLS + 1
        );
        assert!(s.trace.entries.iter().any(|e| matches!(e, Entry::Result(ResultRecord::Structured { output, .. }) if output.contains("call limit"))));
    }

    #[tokio::test]
    async fn inbox_write_failure_does_not_publish_user_event() {
        let mut s = session().await;
        s.trace.len = crate::budget::MAX_TRACE;
        let tx = crate::lock(&s.rig.live).get("test").unwrap().inbox.clone();
        tx.try_send(Inbox {
            from: None,
            text: "not recorded".into(),
        })
        .unwrap();
        s.drain_inbox().await;
        assert!(s.trace.broken);
        assert!(s.trace.entries.is_empty());
        let frames = s.channel().snapshot(0);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].kind, "error");
    }

    #[tokio::test]
    async fn new_turn_events_are_newer_than_previous_turn_cursor() {
        let first = session().await;
        first.emit("done", json!({}));
        let previous = first.channel().snapshot(0)[0].seq;
        drop(first);
        let second = session().await;
        second.emit("session_start", json!({}));
        let replay = second.channel().snapshot(previous);
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].kind, "session_start");
        assert!(replay[0].seq > previous);
    }

    #[test]
    fn replay_gap_only_after_eviction() {
        let ch = Channel::new();
        for seq in 1..=crate::budget::REPLAY as u64 + 1 {
            ch.push(Frame {
                seq: seq * 10,
                kind: "test".into(),
                body: String::new(),
            });
        }
        assert_eq!(ch.snapshot(10)[0].seq, 20);
        assert_eq!(ch.snapshot(5)[0].kind, "lagged");
    }

    #[tokio::test]
    async fn repeated_identical_tool_cycles_are_detected_but_changed_results_reset_the_window() {
        let mut session = session().await;
        let calls = vec![Call::parse(call("unknown"))];
        let repeated = vec![ResultRecord::Structured {
            name: "unknown".into(),
            ok: false,
            output: "unknown call: unknown".into(),
        }];
        let fingerprint = tool_cycle_fingerprint(&calls, &repeated, "a");
        let mut cycles = VecDeque::new();
        cycles.extend([fingerprint.clone(), fingerprint.clone()]);
        assert!(!repeated_tool_cycle(&cycles));
        cycles.push_back(fingerprint);
        assert!(repeated_tool_cycle(&cycles));

        let changed = vec![ResultRecord::Structured {
            name: "unknown".into(),
            ok: false,
            output: "changed external state".into(),
        }];
        assert_ne!(
            tool_cycle_fingerprint(&calls, &repeated, "a"),
            tool_cycle_fingerprint(&calls, &changed, "a")
        );
        session.tool_cycles.extend([
            tool_cycle_fingerprint(&calls, &repeated, "a"),
            tool_cycle_fingerprint(&calls, &changed, "a"),
            tool_cycle_fingerprint(&calls, &repeated, "a"),
        ]);
        assert!(!repeated_tool_cycle(&session.tool_cycles));
        session.tool_cycles.clear();

        for _ in 0..(MAX_IDENTICAL_TOOL_CYCLES - 1) {
            session.run_calls(vec![Call::parse(call("unknown"))]).await;
            assert!(!session.loop_detected);
        }
        session.run_calls(vec![Call::parse(call("unknown"))]).await;
        assert!(session.loop_detected);
        assert!(matches!(
            session.trace.entries.last(),
            Some(Entry::System(message)) if message.starts_with("loop detected:")
        ));
    }

    #[tokio::test]
    async fn finish_ignores_other_calls_and_transfer_only_occurs_once() {
        let mut s = session().await;
        assert!(matches!(
            s.handle_reply(Message {
                content: Some("answer".into()),
                tool_calls: vec![call("transfer_to_b"), call("finish"), call("transfer_to_c")],
                ..Default::default()
            })
            .await,
            Some(End::Finish)
        ));
        assert_eq!(s.stage, "a");
        assert_eq!(
                s.trace
                    .entries
                    .iter()
                    .filter(
                        |e| matches!(e, Entry::Result(crate::trace::ResultRecord::Structured { output, .. }) if output == "ignored: finish in same reply")
                    )
                    .count(),
                2
            );
        s.run_calls(vec![
            Call::parse(call("transfer_to_b")),
            Call::parse(call("transfer_to_c")),
        ])
        .await;
        assert_eq!(s.stage, "b");
        assert!(s.trace.entries.iter().any(
                |e| matches!(e, Entry::Result(crate::trace::ResultRecord::Structured { output, .. }) if output == "ignored: one transition per reply")
            ));
    }

    struct ManifestFixture(std::path::PathBuf);

    impl ManifestFixture {
        fn new() -> anyhow::Result<Self> {
            let path = std::env::temp_dir().join(format!(
                "uzda-manifest-{}-{}",
                std::process::id(),
                SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
            ));
            std::fs::create_dir(&path)?;
            Ok(Self(path.canonicalize()?))
        }

        fn write(&self, path: &str, text: &str) -> std::io::Result<()> {
            std::fs::write(self.0.join(path), text)
        }
    }

    impl Drop for ManifestFixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn file_refs_reload_without_rewriting_manifest() -> anyhow::Result<()> {
        let dir = ManifestFixture::new()?;
        let manifest = concat!(
            "models: [{name: default, url: 'http://localhost/v1'}]\nparams: !include params.yaml\n",
            "prompts: [{name: base, text: !file 'base prompt.yaml'}]\n"
        );
        let path = dir.0.join("manifest.yaml");
        dir.write("manifest.yaml", manifest)?;
        // Prompt refs read raw text even if the filename ends in .yaml.
        dir.write(
            "base prompt.yaml",
            "first: [literal text\n!include not-read.txt\n",
        )?;
        dir.write("params.yaml", "max_tokens: 32\n")?;
        dir.write(
            "literal.txt",
            "not: parsed YAML\n!include missing.yaml\n[unterminated",
        )?;
        let first = crate::harness::compile(&path)?;
        let literal_manifest = dir.0.join("literal.yaml");
        dir.write(
            "literal.yaml",
            "models: [{name: default, url: 'http://localhost/v1'}]\nprompts: [{name: base, text: !file literal.txt}]\n",
        )?;
        let literal = crate::harness::compile(&literal_manifest)?;
        assert!(
            literal.stages["default"]
                .system
                .contains("!include missing.yaml")
        );
        assert!(literal.stages["default"].system.contains("[unterminated"));
        assert!(
            first.stages["default"]
                .system
                .starts_with("first: [literal text\n!include not-read.txt")
        );
        assert_eq!(first.params.max_tokens, Some(32));

        dir.write("base prompt.yaml", "second prompt\n")?;
        dir.write("params.yaml", "max_tokens: 64\n")?;
        let reloaded = crate::harness::compile(&path)?;
        assert!(
            reloaded.stages["default"]
                .system
                .starts_with("second prompt")
        );
        assert_eq!(reloaded.params.max_tokens, Some(64));
        assert_eq!(first.params.max_tokens, Some(32));
        assert_eq!(std::fs::read(path)?, manifest.as_bytes());
        Ok(())
    }

    #[test]
    fn file_refs_reject_invalid_targets() -> anyhow::Result<()> {
        use anyhow::Context;

        let dir = ManifestFixture::new()?;
        let outside = ManifestFixture::new()?;
        outside.write("outside.txt", "outside")?;
        let assert_rejected = |spec: &str, expected: &str| -> anyhow::Result<()> {
            let path = crate::yaml::quote(spec);
            for reference in [format!("text: !file {path}"), format!("path: {path}")] {
                dir.write(
                        "manifest.yaml",
                        &format!("models: [{{name: default, url: 'http://localhost/v1'}}]\nprompts: [{{name: base, {reference}}}]\n"),
                    )?;
                let error = crate::harness::compile(&dir.0.join("manifest.yaml"))
                    .err()
                    .with_context(|| format!("invalid reference was accepted: {reference}"))?;
                let error = format!("{error:#}");
                assert!(
                    error.contains(expected) && error.contains("prompts[base].path"),
                    "{error}"
                );
            }
            Ok(())
        };
        assert_rejected("../outside.txt", "relative path without '..'")?;
        assert_rejected(
            outside
                .0
                .join("outside.txt")
                .to_str()
                .context("non-UTF-8 test path")?,
            "relative path without '..'",
        )?;
        assert_rejected(".", "not a regular file")?;
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(outside.0.join("outside.txt"), dir.0.join("escape.txt"))?;
            assert_rejected("escape.txt", "outside the root")?;
        }
        for record in ["- user: !file outside.txt\n", "- user: !unknown text\n"] {
            assert!(crate::trace::parse_records(record).is_err());
            dir.write("history.yaml", record)?;
            dir.write(
                    "manifest.yaml",
                    "models: [{name: default, url: 'http://localhost/v1'}]\nmessages: [{name: demo, val: !include history.yaml}]\n",
                )?;
            assert!(crate::harness::compile(&dir.0.join("manifest.yaml")).is_err());
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn chat_reports_tool_wait_before_timeout_without_recording_status() -> anyhow::Result<()>
    {
        let (endpoint, request) = crate::netmock::mock_model(concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,",
            "\"function\":{\"name\":\"pause\",\"arguments\":\"{}\"}}]}}]}\n\n",
            "data: [DONE]\n\n"
        ))
        .await;
        let dir = ManifestFixture::new()?;
        let manifest = format!(
            "models: [{{name: default, url: {}}}]\ncmds: [{{name: pause, run: 'sleep 10', timeout: 50ms}}]\nbudget: {{turns: 1}}\n",
            endpoint.trim_end_matches("/chat/completions")
        );
        dir.write("manifest.yaml", &manifest)?;
        let mut session = session().await;
        session.harness = Arc::new(crate::harness::compile(&dir.0.join("manifest.yaml"))?);
        session.stage.clone_from(&session.harness.start);
        session.query = "?".into();
        let mut events = Vec::new();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let session = session.with_terminal(Terminal {
            tools: None,
            verbose: false,
            text: None,
            transcript: Some(Box::new(move |event| {
                let event = match event {
                    Transcript::Begin => "model".into(),
                    Transcript::ToolPending => "pending".into(),
                    Transcript::Tools(lines) => lines.to_owned(),
                    _ => return Ok(()),
                };
                let _ = tx.send(event);
                Ok(())
            })),
        });
        let task = tokio::spawn(session.run_with_trace());
        let (result, trace) = tokio::time::timeout(Duration::from_secs(3), task).await??;
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }
        assert_eq!(events.len(), 3);
        assert_eq!(events[0], "model");
        assert_eq!(events[1], "pending");
        assert!(matches!(result.end, End::TurnLimit(1)));
        assert!(
            matches!(&trace.entries[2], Entry::Result(ResultRecord::Status { status, output, .. }) if status == "timeout" && output.starts_with("timeout "))
        );
        assert_eq!(
            crate::trace::parse_records(&events[2]),
            Ok(trace.entries[1..3].to_vec())
        );
        assert_eq!(request.await?["messages"][1]["content"], "?");
        Ok(())
    }

    #[test]
    fn transient_provider_errors_are_retryable_but_protocol_errors_are_not() {
        assert!(Session::retryable_model_error("model connection: refused"));
        assert!(Session::retryable_model_error(
            r#"model stream: {"code":"model_error","message":"temporary"}"#
        ));
        assert!(!Session::retryable_model_error(
            "stream parse: invalid JSON"
        ));
        assert!(!Session::retryable_model_error(
            "model response exceeds limit"
        ));
    }

    #[tokio::test]
    async fn provider_error_is_reported_without_polluting_the_trace() -> anyhow::Result<()> {
        let (endpoint, request) = crate::netmock::mock_model(
            "data: {\"error\":{\"message\":\"provider unavailable\"}}\n\n",
        )
        .await;
        let dir = ManifestFixture::new()?;
        dir.write(
            "manifest.yaml",
            &format!(
                "models: [{{name: default, url: {}}}]\n",
                endpoint.trim_end_matches("/chat/completions")
            ),
        )?;
        let mut session = session().await;
        session.harness = Arc::new(crate::harness::compile(&dir.0.join("manifest.yaml"))?);
        session.stage.clone_from(&session.harness.start);
        session.query = "question".into();
        let (result, trace) = session.run_with_trace().await;
        assert!(matches!(result.end, End::ModelDown));
        assert!(result.message.contains("provider unavailable"));
        assert_eq!(
            trace.entries,
            vec![Entry::User(UserText::Plain("question".into()))]
        );
        assert_eq!(request.await?["messages"][1]["content"], "question");
        Ok(())
    }

    #[tokio::test]
    async fn message_sources_reach_the_model_request() -> anyhow::Result<()> {
        let dir = ManifestFixture::new()?;
        let write = |path: &str, text: &str| dir.write(path, text);
        std::fs::create_dir(dir.0.join("nested"))?;
        write("nested/prompt.md", "# Imported prompt\n")?;
        write("nested/prompt.yaml", "text: !file prompt.md\n")?;
        write("params.yaml", "max_tokens: 32\nseed: -7\n")?;
        write(
            "args.yaml",
            "type: object\nadditionalProperties: false\nproperties:\n  label: {type: string, description: Label, default: ok, enum: [ok], pattern: '^ok$', maxLength: 2}\n  count: {type: integer}\n",
        )?;
        #[cfg(unix)]
        {
            assert_eq!(
                crate::include::chat("!include nested/prompt.md", &dir.0)?,
                "# Imported prompt\n"
            );
            assert_eq!(
                crate::include::chat("!include params.yaml", &dir.0)?,
                "max_tokens: 32\nseed: -7\n"
            );
            assert!(crate::include::chat("!include ../prompt.md", &dir.0).is_err());
            std::os::unix::fs::symlink(std::env::temp_dir(), dir.0.join("escape"))?;
            assert!(
                crate::include::chat("!include escape", &dir.0)
                    .unwrap_err()
                    .to_string()
                    .contains("outside the root")
            );
            write("large.txt", &"x".repeat(crate::budget::MAX_QUERY + 1))?;
            assert!(
                crate::include::chat("!include large.txt", &dir.0)
                    .unwrap_err()
                    .to_string()
                    .contains("exceeds")
            );
        }
        write("manifest.yaml", "!include cycle.yaml\n")?;
        write("cycle.yaml", "!include manifest.yaml\n")?;
        let cycle = crate::harness::compile(&dir.0.join("manifest.yaml"));
        assert!(
            cycle
                .err()
                .is_some_and(|e| format!("{e:#}").contains("cyclic !include"))
        );
        assert!(crate::trace::parse_records("- user: !include missing.txt\n").is_err());
        write(
            "saved.yaml",
            &format!(
                "- user: example\n{}{}- call: legacy-call\n- result: legacy-result\n",
                crate::trace::tool_yaml("print", &json!({"args":"a"}), true, "first", 2),
                crate::trace::tool_yaml("print", &json!({"args":"b"}), true, "second", 0)
            ),
        )?;
        write("skill.md", "Imported skill instruction.\n")?;
        for (source, history, mode, live) in [
            ("path: saved.yaml", "demo", "overlay", true),
            ("val: !include saved.yaml", "demo", "overlay", true),
            ("val: !include saved.yaml", "demo", "replace", false),
            (
                "val: !include saved.yaml",
                "!include saved.yaml",
                "overlay",
                true,
            ),
        ] {
            let (endpoint, captured) = crate::netmock::mock_model("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n").await;
            let url = endpoint.trim_end_matches("/chat/completions");
            write(
                "manifest.yaml",
                &format!(
                    "models: [{{name: default, url: {url}}}]\nparams: !include params.yaml\nprompts:\n  - {{name: base, text: !file nested/prompt.md}}\nmessages:\n  - {{name: demo, {source}}}\nskills:\n  - {{name: inspect, instr: !file skill.md}}\ncmds:\n  - {{name: print, run: 'printf {{label}} {{count}}', schema: !include args.yaml}}\nstages:\n  - name: z_first\n    desc: First.\n    prompt: [base]\n    calls: [print]\n    skills: [inspect]\n    history: {{use: {history}, mode: {mode}}}\n  - {{name: a_second, desc: Second.}}\n"
                ),
            )?;
            let mut s = session().await;
            s.harness = Arc::new(crate::harness::compile(&dir.0.join("manifest.yaml"))?);
            assert_eq!(s.harness.start, "z_first");
            s.stage = s.harness.start.clone();
            s.query = "live question".into();
            assert!(matches!(s.run().await.end, End::Answer));
            let request = tokio::time::timeout(Duration::from_secs(2), captured).await??;
            assert_eq!(request["max_tokens"], 32);
            assert_eq!(request["seed"], -7);
            let properties = &request["tools"][0]["function"]["parameters"]["properties"];
            assert_eq!(
                properties["label"],
                json!({"type":"string", "description":"Label", "default":"ok", "enum":["ok"], "pattern":"^ok$", "maxLength":2})
            );
            assert_eq!(properties["count"]["type"], "integer");
            let messages = request["messages"].as_array().unwrap();
            assert!(
                messages[0]["content"]
                    .as_str()
                    .unwrap()
                    .starts_with("# Imported prompt\n")
            );
            assert_eq!(messages[1]["content"], "example");
            let calls = messages[2]["tool_calls"].as_array().unwrap();
            assert_eq!(calls.len(), 2);
            assert_ne!(calls[0]["id"], calls[1]["id"]);
            for (i, output) in ["first", "second"].into_iter().enumerate() {
                assert_eq!(messages[3 + i]["role"], "tool");
                assert_eq!(messages[3 + i]["tool_call_id"], calls[i]["id"]);
                assert_eq!(messages[3 + i]["content"], output);
            }
            assert_eq!(messages[5]["content"], "legacy-call");
            assert_eq!(
                messages[6]["content"]
                    .as_str()
                    .unwrap()
                    .contains("live question"),
                live
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn detector_cancels_a_slow_stream_before_its_end() {
        crate::install_ring_provider();
        let phrase = "This response repeats with enough useful words to trigger detection. ";
        let full = phrase.repeat(40);
        let (endpoint, sent) =
            mock_model_slow_fragments(full.clone(), 12, Duration::from_millis(5)).await;
        let mut session = session().await;
        Arc::get_mut(&mut session.harness).unwrap().endpoint = endpoint;
        let harness = session.harness.clone();
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            session.ask(
                &harness,
                model::request_body(
                    &harness,
                    vec![json!({"role": "user", "content": "hi"})],
                    &[],
                ),
                Duration::from_secs(3),
                false,
            ),
        )
        .await
        .expect("loop detection should cancel the slow upstream stream");
        assert!(matches!(result, Err(ref error) if error.starts_with("loop detected:")));
        let sent = tokio::time::timeout(Duration::from_secs(1), sent)
            .await
            .expect("mock stream should observe cancellation")
            .unwrap();
        let total = full.chars().count().div_ceil(12);
        assert!(
            sent < total,
            "stream sent {sent} of {total} fragments before cancellation"
        );
    }

    #[tokio::test]
    async fn streamed_reasoning_is_one_trace_entry() {
        crate::install_ring_provider();
        let payload = concat!(
            "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"first \"},\"finish_reason\":null}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"second\",\"content\":\"answer\"},\"finish_reason\":null}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (endpoint, _) = crate::netmock::mock_model(payload).await;
        let mut session = session().await;
        Arc::get_mut(&mut session.harness).unwrap().endpoint = endpoint;
        let harness = session.harness.clone();
        let result = session
            .ask(
                &harness,
                model::request_body(
                    &harness,
                    vec![json!({"role": "user", "content": "hi"})],
                    &[],
                ),
                Duration::from_secs(2),
                false,
            )
            .await
            .unwrap();
        assert_eq!(result.content.as_deref(), Some("answer"));
        assert_eq!(
            session
                .trace
                .entries
                .iter()
                .filter(|entry| matches!(entry, Entry::Reasoning(_)))
                .collect::<Vec<_>>(),
            vec![&Entry::Reasoning("first second".into())]
        );
        assert_eq!(
            session
                .trace
                .entries
                .iter()
                .filter(|entry| matches!(entry, Entry::Model(_)))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn repeated_streamed_text_is_rolled_back_when_detector_fires() {
        crate::install_ring_provider();
        let phrase = "This response is repeating and should stop here. ";
        let repeated = phrase.repeat(12);
        let payload = format!(
            "data: {{\"choices\":[{{\"delta\":{{\"reasoning_content\":\"discard this reasoning\",\"content\":{}}},\"finish_reason\":\"stop\"}}]}}\n\ndata: [DONE]\n\n",
            serde_json::to_string(&repeated).unwrap()
        );
        let payload: &'static str = Box::leak(payload.into_boxed_str());
        let (endpoint, _) = crate::netmock::mock_model(payload).await;
        let mut session = session().await;
        session
            .trace
            .entries
            .push(Entry::User(UserText::Plain("question".into())));
        Arc::get_mut(&mut session.harness).unwrap().endpoint = endpoint;
        let h = session.harness.clone();
        let res = session
            .ask(
                &h,
                model::request_body(&h, vec![json!({"role": "user", "content": "hi"})], &[]),
                Duration::from_secs(2),
                false,
            )
            .await;
        assert!(matches!(res, Err(ref error) if error.starts_with("loop detected:")));
        assert!(
            !session
                .trace
                .entries
                .iter()
                .any(|entry| matches!(entry, Entry::Model(text) if text.contains(phrase)))
        );
        assert!(
            matches!(session.trace.entries.last(), Some(Entry::System(text)) if text.starts_with("loop detected:"))
        );
        assert!(
            !session
                .trace
                .entries
                .iter()
                .any(|entry| matches!(entry, Entry::Reasoning(_))),
            "reasoning from a rolled-back attempt must be removed"
        );
        let frames = session.channel().snapshot(0);
        let streamed: String = frames
            .iter()
            .filter(|frame| frame.kind == "delta")
            .filter_map(|frame| serde_json::from_str::<Value>(&frame.body).ok())
            .filter_map(|body| body["content"].as_str().map(str::to_owned))
            .collect();
        assert!(streamed.starts_with(phrase));
        assert!(streamed.len() <= repeated.len() + phrase.len());
        assert!(frames.iter().any(|frame| frame.kind == "reset"));
        drop(session);
    }

    #[tokio::test]
    async fn realistic_chat_recovers_from_repeated_stream() {
        crate::install_ring_provider();
        let phrase = "This response is repeating and should stop here. ";
        let repeated_answer = phrase.repeat(12);
        let corrupt_retry = crate::loop_detector::mixed_script_noise();
        let (endpoint, captured) = mock_model_sequence(vec![
            repeated_answer.clone(),
            corrupt_retry.clone(),
            "Understood. Let's talk calmly about what's on your mind.".into(),
        ])
        .await;
        let mut session = session().await.with_loop_recovery(true);
        Arc::get_mut(&mut session.harness)
            .unwrap()
            .stages
            .get_mut("a")
            .unwrap()
            .params
            .temperature = Some(0.0);
        session.query = "what".into();
        session
            .trace
            .entries
            .push(Entry::Model(repeated_answer.clone()));

        Arc::get_mut(&mut session.harness).unwrap().endpoint = endpoint;
        let channel = session.channel();

        let (result, trace) = session.run_with_trace().await;
        assert!(matches!(result.end, End::Answer));
        assert_eq!(
            result.answer.as_deref(),
            Some("Understood. Let's talk calmly about what's on your mind.")
        );

        let requests = tokio::time::timeout(Duration::from_secs(3), captured)
            .await
            .expect("scripted chat should finish both user turns")
            .unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0]["temperature"], 0.0);
        assert_eq!(requests[1]["temperature"], 0.05);
        assert_eq!(requests[2]["temperature"], 0.0);

        assert!(trace.entries.iter().any(|entry| {
            matches!(entry, Entry::System(text) if text.contains("repeated at least 96 normalized characters"))
        }));
        assert!(trace.entries.iter().any(|entry| {
            matches!(entry, Entry::System(text) if text.contains("strongly corrupted mixed-script text"))
        }));
        let events = channel.snapshot(0);
        assert!(events.iter().any(|event| {
            event.kind == "delta"
                && serde_json::from_str::<Value>(&event.body)
                    .ok()
                    .and_then(|body| body["content"].as_str().map(str::to_owned))
                    .is_some_and(|text| !text.is_empty())
        }));
        assert!(events.iter().filter(|event| event.kind == "reset").count() >= 2);
        assert!(
            !trace.entries.iter().any(|entry| {
                matches!(entry, Entry::Model(text) if text.contains(&corrupt_retry))
            })
        );
        assert!(
            trace
                .entries
                .iter()
                .any(|entry| matches!(entry, Entry::User(UserText::Plain(text)) if text == "what"))
        );
    }

    #[test]
    fn recovery_temperature_steps_are_small_monotonic_and_bounded() {
        assert_eq!(Session::recovery_temperature(0.7, 1, false), 0.75);
        assert_eq!(Session::recovery_temperature(0.7, 2, false), 0.8);
        assert_eq!(Session::recovery_temperature(0.0, 1, false), 0.05);
        assert_eq!(Session::recovery_temperature(1.98, 2, false), 2.0);
        assert_eq!(Session::recovery_temperature(0.7, 2, true), 0.7);
    }

    #[tokio::test]
    async fn loop_recovery_increases_temperature_gradually_without_loop_context() {
        crate::install_ring_provider();
        let phrase = "This response is repeating and should stop here. ";
        let healthy_prefix = format!("The useful answer starts here. {phrase}");
        let (endpoint, captured) = mock_model_sequence(vec![
            format!("The useful answer starts here. {}", phrase.repeat(12)),
            phrase.repeat(12),
            "A distinct final response.".to_owned(),
        ])
        .await;
        let mut session = session().await.with_loop_recovery(true);
        Arc::get_mut(&mut session.harness)
            .unwrap()
            .stages
            .get_mut("a")
            .unwrap()
            .params
            .temperature = Some(0.7);
        Arc::get_mut(&mut session.harness).unwrap().endpoint = endpoint;

        let (result, trace) = session.run_with_trace().await;
        assert!(matches!(result.end, End::Answer));
        assert_eq!(result.answer.as_deref(), Some("A distinct final response."));

        let requests = tokio::time::timeout(Duration::from_secs(2), captured)
            .await
            .expect("mock server should receive all retries")
            .unwrap();
        assert_eq!(requests.len(), 3);
        let temperatures: Vec<f64> = requests
            .iter()
            .map(|request| request["temperature"].as_f64().unwrap())
            .collect();
        assert_eq!(temperatures, [0.7, 0.75, 0.8]);

        let retry_messages = requests[1]["messages"].as_array().unwrap();
        assert!(
            requests[1]["messages"]
                .to_string()
                .contains("useful complete response"),
            "retry request messages: {}",
            requests[1]["messages"]
        );
        let retained_prefix = retry_messages
            .iter()
            .find(|message| message["role"] == "assistant")
            .and_then(|message| message["content"].as_str())
            .expect("healthy prefix should be included in retry context");
        assert!(
            healthy_prefix.starts_with(retained_prefix),
            "unexpected retained prefix: {retained_prefix:?}"
        );
        assert!(
            trace
                .entries
                .iter()
                .any(|entry| matches!(entry, Entry::Model(text) if text == retained_prefix))
        );
        assert!(!retained_prefix.contains("This response is repeating and should stop here. "));
        assert!(trace.entries.iter().any(
            |entry| matches!(entry, Entry::System(text) if text.starts_with("loop detected:"))
        ));
        assert!(trace.entries.iter().any(
            |entry| matches!(entry, Entry::System(text) if text == "loop recovery attempt 1: slight temperature increase to 0.75; changed declared seed if present")
        ));
        assert!(trace.entries.iter().any(
            |entry| matches!(entry, Entry::System(text) if text == "loop recovery attempt 2: slight temperature increase to 0.80; changed declared seed if present")
        ));
    }

    #[tokio::test]
    async fn loop_detection_without_recovery_does_not_retry() {
        crate::install_ring_provider();
        let phrase = "This response is repeating and should stop here. ";
        let (endpoint, captured) = mock_model_sequence(vec![phrase.repeat(12)]).await;
        let mut session = session().await;
        Arc::get_mut(&mut session.harness).unwrap().endpoint = endpoint;

        let (result, _) = session.run_with_trace().await;
        assert!(matches!(result.end, End::LoopDetected));
        let requests = tokio::time::timeout(Duration::from_secs(2), captured)
            .await
            .expect("mock server should receive the single default attempt")
            .unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["temperature"], 0.0);
    }

    #[tokio::test]
    async fn long_chat_continues_after_recovery_and_preserves_later_turns() {
        crate::install_ring_provider();
        let first = "The initial review found three independent issues: parsing accepts an invalid boundary, the renderer drops a trailing newline, and the regression test misses the combined case. Each issue has a separate cause and needs a targeted fix.".to_owned();
        let second = "A separate answer that advances the discussion with new details.".to_owned();
        let repeated = format!("{first}\n\n{first}\n\n{first}\n\n{first}");
        let (endpoint, captured) = mock_model_sequence(vec![
            first.clone(),
            second.clone(),
            repeated.clone(),
            "Recovered with a concise new answer and a next step.".into(),
            "The final turn remains available after recovery.".into(),
        ])
        .await;
        let mut session = session().await.with_loop_recovery(true);
        session.trace.entries.extend([
            Entry::Model("I checked the repository state.".into()),
            Entry::Call(CallRecord::Structured {
                name: "read_file".into(),
                args: json!({"path": "src/lib.rs"}),
            }),
            Entry::Result(ResultRecord::Structured {
                name: "read_file".into(),
                ok: true,
                output: "healthy prior tool result".into(),
            }),
        ]);
        Arc::get_mut(&mut session.harness).unwrap().endpoint = endpoint;

        let (result, trace) = session
            .run_script_with_trace(vec![
                "Second topic".into(),
                "Please continue the discussion".into(),
                "One final follow-up".into(),
            ])
            .await;
        assert!(matches!(result.end, End::Answer));
        assert_eq!(
            result.answer.as_deref(),
            Some("The final turn remains available after recovery.")
        );

        let requests = tokio::time::timeout(Duration::from_secs(3), captured)
            .await
            .expect("long multi-turn chat should finish")
            .unwrap();
        assert_eq!(requests.len(), 5);
        let recovery_context = requests[3]["messages"].to_string();
        assert!(recovery_context.contains("Please continue the discussion"));
        assert!(recovery_context.contains(&second), "{recovery_context}");
        assert!(
            recovery_context.contains("healthy prior tool result"),
            "{recovery_context}"
        );
        let recovery_messages = requests[3]["messages"].as_array().unwrap();
        let tool_call_id = recovery_messages
            .iter()
            .find(|message| message["role"] == "assistant")
            .and_then(|message| message["tool_calls"].as_array())
            .and_then(|calls| calls.first())
            .and_then(|call| call["id"].as_str())
            .expect("accepted tool call remains in recovery context");
        let earlier_user_index = recovery_messages
            .iter()
            .position(|message| {
                message["role"] == "user"
                    && message["content"]
                        .as_str()
                        .is_some_and(|text| text.contains("Second topic"))
            })
            .expect("earlier user turn remains before the recovered tool exchange");
        let current_user_index = recovery_messages
            .iter()
            .rposition(|message| {
                message["role"] == "user"
                    && message["content"]
                        .as_str()
                        .is_some_and(|text| text.contains("Please continue the discussion"))
            })
            .expect("recovery prompt follows preserved history");
        let assistant_call_index = recovery_messages
            .iter()
            .position(|message| {
                message["role"] == "assistant"
                    && message["tool_calls"]
                        .as_array()
                        .is_some_and(|calls| calls.iter().any(|call| call["id"] == tool_call_id))
            })
            .expect("tool call appears in assistant message");
        let result_index = recovery_messages
            .iter()
            .position(|message| {
                message["role"] == "tool"
                    && message["tool_call_id"] == tool_call_id
                    && message["content"] == "healthy prior tool result"
            })
            .expect("matching tool result appears in recovery context");
        assert!(
            assistant_call_index < result_index
                && result_index < earlier_user_index
                && earlier_user_index < current_user_index,
            "tool exchange must complete before later conversation turns: {recovery_context}"
        );
        assert!(
            recovery_messages[earlier_user_index + 1..current_user_index]
                .iter()
                .any(|message| {
                    message["role"] == "assistant"
                        && message["content"]
                            .as_str()
                            .is_some_and(|text| text.contains("advances the discussion"))
                }),
            "assistant response must follow its user turn: {recovery_context}"
        );
        assert!(
            recovery_messages[..=assistant_call_index]
                .iter()
                .all(|message| { message["role"] != "tool" }),
            "tool result must not precede its call: {recovery_context}"
        );
        assert!(
            recovery_messages[result_index + 1..].iter().all(|message| {
                message["role"] != "tool"
                    || recovery_messages[assistant_call_index]["tool_calls"]
                        .as_array()
                        .is_some_and(|calls| {
                            calls
                                .iter()
                                .any(|call| call["id"] == message["tool_call_id"])
                        })
            }),
            "every tool result must refer to a call: {recovery_context}"
        );
        assert!(!recovery_context.contains(&repeated));
        assert!(
            requests[4]["messages"]
                .to_string()
                .contains("One final follow-up")
        );
        assert!(trace.entries.iter().any(|entry| {
            matches!(entry, Entry::System(text) if text.contains("repeated at least 96 normalized characters"))
        }));
        assert!(trace.entries.iter().any(|entry| {
            matches!(entry, Entry::User(UserText::Plain(text)) if text == "One final follow-up")
        }));
        assert!(
            !trace
                .entries
                .iter()
                .any(|entry| { matches!(entry, Entry::Model(text) if text == &repeated) })
        );
    }

    #[tokio::test]
    async fn loop_recovery_catches_an_answer_repeated_across_chat_turns() {
        crate::install_ring_provider();
        let answer = "*looks at him in fear, trying to get away, but her body will not move*\n\nPlease... don't do this... I don't want this...\n\n*tears roll down her cheeks as her breathing falters*\n\nThis is awful. I don't want to see it.\n\n*weakly taps her fingers on the floor, trying to communicate*\n\nPlease, stop.".to_string();
        let (endpoint, captured) = mock_model_sequence(vec![
            answer.clone(),
            answer.clone(),
            "A new response.".into(),
        ])
        .await;
        let output = Arc::new(Mutex::new(Vec::<String>::new()));
        let sink_output = output.clone();
        let terminal = Terminal {
            tools: None,
            verbose: false,
            text: None,
            transcript: Some(Box::new(move |event| {
                match event {
                    Transcript::ModelChunk { text, .. } => {
                        sink_output.lock().unwrap().push(text.to_owned());
                    }
                    Transcript::Discard => {
                        let mut output = sink_output.lock().unwrap();
                        output.clear();
                        output.push("<discard>".into());
                    }
                    Transcript::Reset => sink_output.lock().unwrap().push("<reset>".into()),
                    Transcript::Commit => sink_output.lock().unwrap().push("<commit>".into()),
                    _ => {}
                }
                Ok(())
            })),
        };
        let mut session = session().await.with_loop_recovery(true);
        session.trace.entries.push(Entry::Model(answer.clone()));
        Arc::get_mut(&mut session.harness).unwrap().endpoint = endpoint;

        let (result, trace) = session.with_terminal(terminal).run_with_trace().await;
        assert!(matches!(result.end, End::Answer));
        assert_eq!(result.answer.as_deref(), Some("A new response."));
        let transcript = output.lock().unwrap().join("");
        assert!(transcript.contains("<discard>"));
        assert!(transcript.contains("<commit>"));
        assert!(!transcript.contains(&answer));
        assert!(trace.entries.iter().any(|entry| {
            matches!(entry, Entry::System(text) if text.contains("repeated at least 96 normalized characters"))
        }));
        let requests = captured.await.unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0]["temperature"], 0.0);
        assert_eq!(requests[1]["temperature"], 0.0);
        assert!(!requests[1]["messages"].to_string().contains(&answer));
    }

    #[tokio::test]
    async fn loop_recovery_transcript_marks_attempt_boundaries_for_chat() {
        crate::install_ring_provider();
        let phrase = "This response is repeating and should stop here. ";
        let (endpoint, captured) = mock_model_sequence(vec![
            phrase.repeat(12),
            "A distinct chat response.".to_owned(),
        ])
        .await;
        let output = Arc::new(Mutex::new(Vec::<String>::new()));
        let sink_output = output.clone();
        let terminal = Terminal {
            tools: None,
            verbose: false,
            text: None,
            transcript: Some(Box::new(move |event| {
                match event {
                    Transcript::ModelChunk { text, .. } => {
                        sink_output.lock().unwrap().push(text.to_owned());
                    }
                    Transcript::Discard => {
                        let mut output = sink_output.lock().unwrap();
                        output.clear();
                        output.push("<discard>".into());
                    }

                    Transcript::Reset => sink_output.lock().unwrap().push("<reset>".into()),
                    Transcript::Commit => sink_output.lock().unwrap().push("<commit>".into()),
                    _ => {}
                }
                Ok(())
            })),
        };
        let mut session = session().await.with_loop_recovery(true);
        Arc::get_mut(&mut session.harness)
            .unwrap()
            .stages
            .get_mut("a")
            .unwrap()
            .params
            .temperature = Some(0.0);
        Arc::get_mut(&mut session.harness).unwrap().endpoint = endpoint;

        let (result, trace) = session.with_terminal(terminal).run_with_trace().await;
        assert!(matches!(result.end, End::Answer));
        assert_eq!(result.answer.as_deref(), Some("A distinct chat response."));
        let transcript = output.lock().unwrap().join("");
        assert!(transcript.contains("<discard>"));
        assert!(transcript.contains("<discard>"));
        assert!(transcript.contains("<commit>"));
        assert!(!transcript.contains(&phrase.repeat(2)));
        assert!(transcript.contains("A distinct chat response."));
        assert!(trace.entries.iter().any(
            |entry| matches!(entry, Entry::System(text) if text.starts_with("loop detected:"))
        ));
        let requests = captured.await.unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0]["temperature"], 0.0);
        assert_eq!(requests[1]["temperature"], 0.05);
    }

    #[tokio::test]
    async fn loop_recovery_stops_after_five_retries_if_every_attempt_loops() {
        crate::install_ring_provider();
        let phrase = "Repeated model output must stop. ";
        let (endpoint, captured) = mock_model_sequence(vec![phrase.repeat(12); 6]).await;
        let mut session = session().await.with_loop_recovery(true);
        Arc::get_mut(&mut session.harness)
            .unwrap()
            .stages
            .get_mut("a")
            .unwrap()
            .params
            .temperature = Some(1.8);
        Arc::get_mut(&mut session.harness).unwrap().endpoint = endpoint;

        let (result, _) = session.run_with_trace().await;
        assert!(matches!(result.end, End::LoopDetected));
        let requests = tokio::time::timeout(Duration::from_secs(2), captured)
            .await
            .expect("mock server should receive all bounded attempts")
            .unwrap();
        assert_eq!(requests.len(), usize::from(MAX_LOOP_RECOVERY_ATTEMPTS) + 1);
        assert_eq!(
            requests
                .iter()
                .map(|request| request["temperature"].as_f64().unwrap())
                .collect::<Vec<_>>(),
            [1.8, 1.85, 1.9, 1.95, 2.0, 2.0]
        );
    }

    #[tokio::test]
    async fn partial_generation_is_recorded_when_stop_arrives_mid_stream() {
        crate::install_ring_provider();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 8192];
                let _ = sock.read(&mut buf).await;
                let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n";
                let payload = "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n";
                let chunk = format!("{:x}\r\n{}\r\n", payload.len(), payload);
                let _ = sock.write_all(head.as_bytes()).await;
                let _ = sock.write_all(chunk.as_bytes()).await;
                let _ = sock.flush().await;
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        });
        let path = std::env::temp_dir().join(format!(
            "uzda-partial-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await
            .unwrap();
        let stage = Stage {
            system: String::new(),
            schemas: vec![],
            tools: HashMap::new(),
            reqs: HashMap::new(),
            skills: HashMap::new(),
            next: vec![],
            history: History::default(),
            model: None,
            endpoint: String::new(),
            params: Default::default(),
        };
        let harness = Arc::new(Harness {
            dir: Default::default(),
            endpoint: format!("http://{addr}/v1/chat/completions"),
            model: "m".into(),
            key: String::new(),
            params: Default::default(),
            loop_normalization: true,
            budget: Default::default(),
            start: "a".into(),
            stages: HashMap::from([("a".into(), stage)]),
        });
        let rig = Rig {
            http: reqwest::Client::new(),
            req_http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
            model_gate: Arc::new(Semaphore::new(1)),
            tool_gate: Arc::new(Semaphore::new(1)),
            live: Arc::new(Mutex::new(HashMap::new())),
        };
        let mut session = Session::new(
            rig,
            harness,
            Trace {
                id: "partial-test".into(),
                file,
                entries: vec![],
                len: 0,
                broken: false,
                open_scalar: false,
            },
            String::new(),
            None,
        )
        .ok()
        .unwrap();
        let h = session.harness.clone();
        let messages = vec![json!({"role": "user", "content": "hi"})];
        let res = session
            .ask(
                &h,
                model::request_body(&h, messages, &[]),
                Duration::from_millis(300),
                false,
            )
            .await;
        server.abort();
        assert!(res.is_err());
        assert!(
            session
                .trace
                .entries
                .iter()
                .any(|e| matches!(e, Entry::Model(t) if t == "hello")),
            "partial model text must be recorded: {:?}",
            session.trace.entries
        );
        drop(session);
        let _ = tokio::fs::remove_file(path).await;
    }
}

#[cfg(all(test, unix))]
mod cancellation_tests {
    use super::*;
    use crate::harness::{History, Tool};

    #[tokio::test]
    async fn parallel_calls_stop_and_results_remain_ordered() {
        crate::install_ring_provider();
        let dir = std::env::temp_dir().join(format!(
            "uzda-parallel-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        tokio::fs::create_dir(&dir).await.unwrap();
        let file = tokio::fs::File::create(dir.join("trace")).await.unwrap();
        let tool = |script: &str| Tool {
            run: vec!["sh".into(), "-c".into(), script.into()],
            timeout: Duration::from_secs(20),
            shell: false,
            params: None,
            argv: None,
            uid: None,
            gid: None,
        };
        let stage = Stage {
            system: String::new(),
            schemas: vec![],
            tools: HashMap::from([
                ("first".into(), tool("touch first; exec sleep 10")),
                ("second".into(), tool("touch second; exec sleep 10")),
                ("fast".into(), tool("echo complete")),
            ]),
            reqs: HashMap::new(),
            skills: HashMap::new(),
            next: vec![],
            history: History::default(),
            model: None,
            endpoint: String::new(),
            params: Default::default(),
        };
        let harness = Arc::new(Harness {
            dir: dir.clone(),
            endpoint: String::new(),
            model: String::new(),
            key: String::new(),
            params: Default::default(),
            loop_normalization: true,
            budget: Default::default(),
            start: "default".into(),
            stages: HashMap::from([("default".into(), stage)]),
        });
        let live: Registry = Arc::new(Mutex::new(HashMap::new()));
        let rig = Rig {
            http: reqwest::Client::new(),
            req_http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
            model_gate: Arc::new(Semaphore::new(1)),
            tool_gate: Arc::new(Semaphore::new(3)),
            live: live.clone(),
        };
        let trace = Trace {
            id: "parallel-test".into(),
            file,
            entries: vec![],
            len: 0,
            broken: false,
            open_scalar: false,
        };
        let mut session = Session::new(rig, harness, trace, String::new(), None)
            .unwrap_or_else(|_| panic!("session creation failed"));
        let calls = ["first", "second", "fast"]
            .into_iter()
            .map(|name| Call {
                name: name.into(),
                args: Default::default(),
                trace_args: json!({}),
                err: None,
            })
            .collect();
        let task = tokio::spawn(async move {
            session.run_calls(calls).await;
            session
        });
        tokio::time::timeout(Duration::from_secs(3), async {
            while !dir.join("first").exists() || !dir.join("second").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("both tools must start before either finishes");
        tokio::time::sleep(Duration::from_millis(100)).await;
        crate::lock(&live)
            .get("parallel-test")
            .unwrap()
            .stop
            .cancel();
        let session = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        let results: Vec<_> = session
            .trace
            .entries
            .iter()
            .filter_map(|e| match e {
                Entry::Result(ResultRecord::Structured { name, ok, output }) => Some((
                    name.as_str(),
                    if *ok { "ok" } else { "warn" },
                    output.as_str(),
                )),
                Entry::Result(ResultRecord::Status {
                    name,
                    status,
                    output,
                }) => Some((name.as_str(), status.as_str(), output.as_str())),
                _ => None,
            })
            .collect();
        assert_eq!(results.len(), 3);
        assert_eq!(results[0], ("first", "warn", "interrupted: stop requested"));
        assert_eq!(
            results[1],
            ("second", "warn", "interrupted: stop requested")
        );
        assert_eq!(results[2], ("fast", "0", "complete\n"));
        drop(session);
        tokio::fs::remove_dir_all(dir).await.unwrap();
    }

    #[tokio::test]
    async fn stop_records_results_for_running_and_queued_calls() {
        crate::install_ring_provider();
        let path = std::env::temp_dir().join(format!(
            "uzda-stop-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await
            .unwrap();
        let trace = Trace {
            id: "stop-test".into(),
            file,
            entries: vec![],
            len: 0,
            broken: false,
            open_scalar: false,
        };
        let tool = Tool {
            run: vec!["sleep".into(), "10".into()],
            timeout: Duration::from_secs(20),
            shell: false,
            params: None,
            argv: None,
            uid: None,
            gid: None,
        };
        let stage = Stage {
            system: String::new(),
            schemas: vec![],
            tools: HashMap::from([("sleep".into(), tool)]),
            reqs: HashMap::new(),
            skills: HashMap::new(),
            next: vec![],
            history: History::default(),
            model: None,
            endpoint: String::new(),
            params: Default::default(),
        };
        let harness = Arc::new(Harness {
            dir: std::env::current_dir().unwrap(),
            endpoint: String::new(),
            model: String::new(),
            key: String::new(),
            params: Default::default(),
            loop_normalization: true,
            budget: Default::default(),
            start: "default".into(),
            stages: HashMap::from([("default".into(), stage)]),
        });
        let live: Registry = Arc::new(Mutex::new(HashMap::new()));
        let rig = Rig {
            http: reqwest::Client::new(),
            req_http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
            model_gate: Arc::new(Semaphore::new(1)),
            tool_gate: Arc::new(Semaphore::new(1)),
            live: live.clone(),
        };
        let mut session = Session::new(rig, harness, trace, String::new(), None)
            .unwrap_or_else(|_| panic!("session creation failed"));
        let call = Call {
            name: "sleep".into(),
            args: Default::default(),
            trace_args: json!({}),
            err: None,
        };
        let task = tokio::spawn(async move {
            session.run_calls(vec![call.clone(), call]).await;
            session
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let started = Instant::now();
        crate::lock(&live).get("stop-test").unwrap().stop.cancel();
        let session = tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("stop took too long")
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
        let results: Vec<_> = session
            .trace
            .entries
            .iter()
            .filter_map(|e| match e {
                Entry::Result(ResultRecord::Structured { output, .. }) => Some(output.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            results,
            vec!["interrupted: stop requested", "interrupted: stop requested"]
        );
        drop(session);
        tokio::fs::remove_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn finished_tool_before_stop_keeps_its_output() {
        crate::install_ring_provider();
        let path = std::env::temp_dir().join(format!(
            "uzda-keep-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await
            .unwrap();
        let tool = |script: &str| Tool {
            run: vec!["sh".into(), "-c".into(), script.into()],
            timeout: Duration::from_secs(20),
            shell: false,
            params: None,
            argv: None,
            uid: None,
            gid: None,
        };
        let stage = Stage {
            system: String::new(),
            schemas: vec![],
            tools: HashMap::from([
                ("slow".into(), tool("exec sleep 10")),
                ("quick".into(), tool("printf done")),
            ]),
            reqs: HashMap::new(),
            skills: HashMap::new(),
            next: vec!["next".into()],
            history: History::default(),
            model: None,
            endpoint: String::new(),
            params: Default::default(),
        };
        let harness = Arc::new(Harness {
            dir: std::env::current_dir().unwrap(),
            endpoint: String::new(),
            model: String::new(),
            key: String::new(),
            params: Default::default(),
            loop_normalization: true,
            budget: Default::default(),
            start: "default".into(),
            stages: HashMap::from([
                ("default".into(), stage),
                (
                    "next".into(),
                    Stage {
                        system: String::new(),
                        schemas: vec![],
                        tools: HashMap::new(),
                        reqs: HashMap::new(),
                        skills: HashMap::new(),
                        next: vec![],
                        history: History::default(),
                        model: None,
                        endpoint: String::new(),
                        params: Default::default(),
                    },
                ),
            ]),
        });
        let live: Registry = Arc::new(Mutex::new(HashMap::new()));
        let rig = Rig {
            http: reqwest::Client::new(),
            req_http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
            model_gate: Arc::new(Semaphore::new(1)),
            tool_gate: Arc::new(Semaphore::new(2)),
            live: live.clone(),
        };
        let trace = Trace {
            id: "keep-test".into(),
            file,
            entries: vec![],
            len: 0,
            broken: false,
            open_scalar: false,
        };
        let mut session = Session::new(rig, harness, trace, String::new(), None)
            .unwrap_or_else(|_| panic!("session creation failed"));
        let call = |name: &str| Call {
            name: name.into(),
            args: Default::default(),
            trace_args: json!({}),
            err: None,
        };
        let task = tokio::spawn(async move {
            session
                .run_calls(vec![call("slow"), call("quick"), call("transfer_to_next")])
                .await;
            session
        });
        tokio::time::sleep(Duration::from_millis(400)).await;
        crate::lock(&live).get("keep-test").unwrap().stop.cancel();
        let session = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("stop took too long")
            .unwrap();
        let results: Vec<_> = session
            .trace
            .entries
            .iter()
            .filter_map(|e| match e {
                Entry::Result(ResultRecord::Structured { name, ok, output }) => Some((
                    name.as_str(),
                    if *ok { "ok" } else { "warn" },
                    output.as_str(),
                )),
                Entry::Result(ResultRecord::Status {
                    name,
                    status,
                    output,
                }) => Some((name.as_str(), status.as_str(), output.as_str())),
                _ => None,
            })
            .collect();
        assert_eq!(results[0], ("slow", "warn", "interrupted: stop requested"));
        assert_eq!(results[1], ("quick", "0", "done"));
        assert_eq!(results[2], ("transfer_to_next", "ok", "stage changed"));
        let raw = tokio::fs::read_to_string(&path).await.unwrap();
        let replay = trace::parse_records(&raw).unwrap();
        assert_eq!(session.stage, "next");
        assert_eq!(
            session.stage,
            trace::stage(&replay, "default", |name| session
                .harness
                .stages
                .contains_key(name))
        );
        drop(session);
        tokio::fs::remove_file(path).await.unwrap();
    }
}

impl crate::harness::Tool {
    pub fn argv(&self, args: &serde_json::Map<String, Value>) -> Result<Vec<String>, String> {
        let mut argv = self.run.clone();
        if self.shell {
            let line = crate::argv::args_line(args)?;
            if line.trim().is_empty() {
                return Err("shell: empty command line".to_string());
            }
            if argv.first().is_some_and(|program| {
                std::path::Path::new(program)
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| matches!(name, "bash" | "bash.exe" | "zsh" | "zsh.exe"))
            }) {
                argv.push("-o".to_string());
                argv.push("pipefail".to_string());
            }
            argv.push("-c".to_string());
            argv.push(line);
            return Ok(argv);
        }
        match &self.params {
            None => {
                let line = crate::argv::args_line(args)?;
                if argv
                    .iter()
                    .skip(1)
                    .any(|token| crate::harness::placeholders(token).any(|name| name == "args"))
                {
                    // {args} is a hole for the model's raw argument string. A whole
                    // {args} becomes one argv element; embedded {args} substitutes in
                    // place, and the inserted text is never split or re-scanned.
                    let mut tail = Vec::with_capacity(argv.len() - 1);
                    for token in argv.split_off(1) {
                        tail.push(substitute_args(&token, &line));
                    }
                    argv.extend(tail);
                } else if !line.is_empty() {
                    argv.extend(crate::argv::split_args(&line)?);
                }
            }
            Some(params) => {
                for k in args.keys() {
                    if !params.iter().any(|p| &p.name == k) {
                        return Err(format!("unexpected argument \"{k}\""));
                    }
                }
                let mut vals = HashMap::new();
                for p in params {
                    let Some(v) = args.get(&p.name).or(p.default.as_ref()) else {
                        if p.required {
                            return Err(format!("missing required argument \"{}\"", p.name));
                        }
                        continue;
                    };
                    if !p.kind.matches(v) {
                        return Err(format!(
                            "argument \"{}\": expected {}",
                            p.name,
                            p.kind.label()
                        ));
                    }
                    let text = crate::argv::val_str(v);
                    if let Some(list) = &p.enum_values
                        && !list.contains(v)
                    {
                        let allowed: Vec<String> = list.iter().map(crate::argv::val_str).collect();
                        return Err(format!(
                            "argument \"{}\": expected one of [{}], got \"{}\"",
                            p.name,
                            allowed.join(", "),
                            text
                        ));
                    }
                    if let Some(max) = p.max_length
                        && text.chars().count() > max
                    {
                        return Err(format!("argument \"{}\": exceeds maxLength {max}", p.name));
                    }
                    if let Some(pat) = &p.pattern
                        && !crate::pattern::compile(pat)
                            .is_ok_and(|r| r.is_match(&text).unwrap_or(false))
                    {
                        return Err(format!(
                            "argument \"{}\": does not match pattern \"{}\"",
                            p.name, pat
                        ));
                    }
                    vals.insert(p.name.clone(), text);
                }
                match &self.argv {
                    Some(tmpl) => argv.extend(expand(tmpl, params, &vals)),
                    None => argv.extend(params.iter().filter_map(|p| vals.get(&p.name).cloned())),
                }
            }
        }
        Ok(argv)
    }
}

fn expand(
    tmpl: &[String],
    params: &[crate::manifest::Param],
    vals: &HashMap<String, String>,
) -> Vec<String> {
    let mut out = Vec::with_capacity(tmpl.len());
    let mut tokens = tmpl.iter().peekable();
    while let Some(token) = tokens.next() {
        // A standalone option immediately preceding a missing value is omitted with it.
        if token.len() > 1
            && token.starts_with('-')
            && !token.contains(['{', '}', '='])
            && tokens
                .peek()
                .and_then(|next| whole_param(next, params))
                .is_some_and(|name| !vals.contains_key(name))
        {
            tokens.next();
        } else if let Some(value) = expand_one(token, params, vals) {
            out.push(value);
        }
    }
    out
}

fn whole_param<'a>(token: &'a str, params: &[crate::manifest::Param]) -> Option<&'a str> {
    token
        .strip_prefix('{')?
        .strip_suffix('}')
        .filter(|name| params.iter().any(|p| p.name == *name))
}

/// Replace `{args}` in a single token with the model's argument string. A whole
/// `{args}` token becomes exactly that string; embedded occurrences substitute
/// inline. Inserted text is never split into words or scanned for more holes.
fn substitute_args(token: &str, value: &str) -> String {
    if token == "{args}" {
        return value.to_string();
    }
    if !token.contains("{args}") {
        return token.to_string();
    }
    token.replace("{args}", value)
}

/// Substitute `{name}` tokens in one pass. Inserted values are never scanned
/// again, so a value that contains `{other}` stays a literal.
fn expand_one(
    t: &str,
    params: &[crate::manifest::Param],
    vals: &HashMap<String, String>,
) -> Option<String> {
    if let Some(name) = whole_param(t, params) {
        return vals.get(name).cloned();
    }
    let mut out = String::with_capacity(t.len());
    let mut rest = t;
    while let Some(open) = rest.find('{') {
        out.push_str(&rest[..open]);
        let after = &rest[open + 1..];
        match after.find('}') {
            Some(close) => {
                let name = &after[..close];
                if let Some(p) = params.iter().find(|p| p.name == name) {
                    out.push_str(vals.get(&p.name).map(String::as_str).unwrap_or(""));
                } else {
                    out.push('{');
                    out.push_str(name);
                    out.push('}');
                }
                rest = &after[close + 1..];
            }
            None => {
                out.push_str(&rest[open..]);
                rest = "";
            }
        }
    }
    out.push_str(rest);
    Some(out)
}

#[cfg(test)]
mod expand_tests {
    use super::*;
    use crate::manifest::{Kind, Param};
    use serde_json::json;

    fn param(name: &str) -> Param {
        Param {
            name: name.into(),
            desc: String::new(),
            kind: Kind::Str,
            required: false,
            default: None,
            enum_values: None,
            pattern: None,
            max_length: None,
        }
    }

    #[test]
    fn inserted_value_is_not_rescanned() {
        let params = [param("a"), param("b")];
        let vals = HashMap::from([
            ("a".to_string(), "{b}".to_string()),
            ("b".to_string(), "X".to_string()),
        ]);
        assert_eq!(
            expand(&["pre-{a}-post".to_string()], &params, &vals),
            vec!["pre-{b}-post".to_string()]
        );
        assert_eq!(
            expand(&["{a}".to_string()], &params, &vals),
            vec!["{b}".to_string()]
        );
    }

    #[test]
    fn missing_whole_argument_is_omitted() {
        assert!(expand(&["{opt}".into()], &[param("opt")], &HashMap::new()).is_empty());
    }

    #[test]
    fn missing_embedded_argument_substitutes_empty_text() {
        assert_eq!(
            expand(
                &["prefix-{opt}-suffix".into()],
                &[param("opt")],
                &HashMap::new()
            ),
            ["prefix--suffix"]
        );
    }

    #[test]
    fn missing_option_value_also_omits_its_flag() {
        let template = ["--limit".into(), "{limit}".into()];
        let params = [param("limit")];
        assert!(expand(&template, &params, &HashMap::new()).is_empty());
        assert_eq!(
            expand(
                &template,
                &params,
                &HashMap::from([("limit".into(), "".into())])
            ),
            ["--limit", ""]
        );
    }

    #[test]
    fn args_hole_fills_single_string_without_a_schema() -> anyhow::Result<()> {
        let tool = crate::harness::Tool {
            run: vec![
                "python3".into(),
                "-c".into(),
                "print({words}, sys.argv[1])".into(),
                "{args}".into(),
            ],
            timeout: Duration::from_secs(5),
            shell: false,
            params: None,
            argv: None,
            uid: None,
            gid: None,
        };
        let args = serde_json::Map::from_iter([("args".into(), json!("a b; {x}"))]);
        // The whole {args} token becomes exactly the raw string, braces included;
        // braces that are not {args} stay literal and nothing is re-split.
        assert_eq!(
            tool.argv(&args).map_err(anyhow::Error::msg)?,
            ["python3", "-c", "print({words}, sys.argv[1])", "a b; {x}"]
        );
        let empty = serde_json::Map::new();
        assert_eq!(
            tool.argv(&empty).map_err(anyhow::Error::msg)?,
            ["python3", "-c", "print({words}, sys.argv[1])", ""]
        );
        Ok(())
    }

    #[test]
    fn argv_line_is_tokenized_before_expansion() -> anyhow::Result<()> {
        let cmd: crate::manifest::ToolDef = serde_saphyr::from_str(
            "run: echo\nargv: >-\n  --limit {limit} 'prefix {text}' {text}\n",
        )?;
        let mut tool = tool_with(param("text"));
        tool.params = Some(vec![param("text"), param("limit")]);
        tool.argv = cmd.argv;
        let args = serde_json::Map::from_iter([("text".into(), json!("a b; {limit}"))]);
        assert_eq!(
            tool.argv(&args).map_err(anyhow::Error::msg)?,
            ["echo", "prefix a b; {limit}", "a b; {limit}"]
        );
        assert!(
            serde_saphyr::from_str::<crate::manifest::ObjectSchema>(
                "type: object\nadditionalProperties: false\nproperties: {}\nargv: ['{text}']\n"
            )
            .is_err()
        );
        Ok(())
    }

    fn tool_with(p: Param) -> crate::harness::Tool {
        crate::harness::Tool {
            run: vec!["echo".into()],
            timeout: Duration::from_secs(5),
            shell: false,
            params: Some(vec![p]),
            argv: None,
            uid: None,
            gid: None,
        }
    }

    #[test]
    fn value_outside_enum_names_field_and_list() {
        let mut p = param("mode");
        p.required = true;
        p.enum_values = Some(vec![json!("a"), json!("b")]);
        let tool = tool_with(p);
        let mut args = serde_json::Map::new();
        args.insert("mode".into(), json!("c"));
        let err = tool.argv(&args).unwrap_err();
        assert!(err.contains("mode"), "{err}");
        assert!(err.contains('a') && err.contains('b'), "{err}");
        // A value inside the enum passes.
        args.insert("mode".into(), json!("a"));
        assert!(tool.argv(&args).is_ok());
    }

    #[test]
    fn pattern_and_max_length_are_enforced() {
        let mut p = param("name");
        p.required = true;
        p.pattern = Some("^[a-z]+$".into());
        p.max_length = Some(4);
        let tool = tool_with(p);
        let mut args = serde_json::Map::new();
        args.insert("name".into(), json!("ABC"));
        assert!(tool.argv(&args).unwrap_err().contains("pattern"));
        args.insert("name".into(), json!("toolong"));
        assert!(tool.argv(&args).unwrap_err().contains("maxLength"));
        args.insert("name".into(), json!("ok"));
        assert!(tool.argv(&args).is_ok());
    }
}
