use crate::budget::{ID_TRIES, MAX_TRACE};
use crate::fail::{self, Error};
use crate::yaml;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use tokio::fs::OpenOptions;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Entry {
    User(UserText),
    Model(String),
    Reasoning(String),
    Call(CallRecord),
    Result(ResultRecord),
    System(String),
    Stage(String),
    Detection {
        reason: String,
        detector_lag: usize,
    },
    #[serde(rename = "proxy_request")]
    ProxyRequest(serde_json::Value),
    #[serde(rename = "proxy_response")]
    ProxyResponse(serde_json::Value),
    Meta {
        harness_file: String,
        #[serde(default)]
        schema_version: u32,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CallRecord {
    Structured {
        name: String,
        args: serde_json::Value,
    },
    Legacy(String),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ResultRecord {
    Structured {
        name: String,
        ok: bool,
        output: String,
    },
    Status {
        name: String,
        status: String,
        output: String,
    },
    Legacy(String),
}

impl ResultRecord {
    pub fn from_status(name: String, status: String, output: String) -> Self {
        match status.as_str() {
            "ok" => Self::Structured {
                name,
                ok: true,
                output,
            },
            "warn" => Self::Structured {
                name,
                ok: false,
                output,
            },
            _ => Self::Status {
                name,
                status,
                output,
            },
        }
    }
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum StoredTool {
    Call(CallRecord),
    Result(ResultRecord),
}

#[derive(Clone, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(super) enum StoredEntry {
    Tool {
        tool: CompletedTool,
    },
    FlatTool {
        tool: String,
        args: serde_json::Value,
        #[serde(alias = "ok")]
        status: StoredStatus,
        output: String,
        #[serde(default)]
        batch: Option<usize>,
    },
    KeyedTool {
        tool: NamedTool,
    },
    Split {
        #[serde(alias = "tool")]
        tools: StoredTool,
    },
    Legacy(Entry),
}

#[derive(Clone, Deserialize)]
pub(super) struct CompletedTool {
    name: String,
    #[serde(flatten)]
    result: ToolOutcome,
}

#[derive(Clone, Deserialize)]
pub(super) struct NamedTool {
    #[serde(flatten)]
    tools: std::collections::BTreeMap<String, ToolOutcome>,
}

#[derive(Clone, Deserialize)]
#[serde(untagged)]
pub(super) enum StoredStatus {
    Bool(bool),
    Text(String),
}

impl StoredStatus {
    fn as_string(&self) -> String {
        match self {
            Self::Bool(ok) => if *ok { "ok" } else { "warn" }.into(),
            Self::Text(status) => status.clone(),
        }
    }

    fn validate(&self) -> Result<(), String> {
        if let Self::Text(status) = self
            && !matches!(
                status.as_str(),
                "ok" | "warn"
                    | "timeout"
                    | "not_json"
                    | "dns_error"
                    | "redirect_blocked"
                    | "rows_not_array"
            )
            && status.parse::<u16>().is_err()
            && status.parse::<i32>().is_err()
        {
            return Err(format!("invalid tool status {status:?}"));
        }
        Ok(())
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolOutcome {
    args: serde_json::Value,
    #[serde(alias = "ok")]
    status: StoredStatus,
    output: String,
    #[serde(default)]
    batch: Option<usize>,
}

pub fn command_text(args: &serde_json::Value) -> Option<&str> {
    let map = args.as_object()?;
    if map.len() == 1 {
        map.get("args")?.as_str()
    } else {
        None
    }
}

pub trait StatusValue {
    fn status_value(&self) -> &str;
}

impl StatusValue for str {
    fn status_value(&self) -> &str {
        self
    }
}
impl StatusValue for String {
    fn status_value(&self) -> &str {
        self
    }
}
impl StatusValue for &str {
    fn status_value(&self) -> &str {
        self
    }
}
impl StatusValue for &String {
    fn status_value(&self) -> &str {
        self
    }
}
impl StatusValue for bool {
    fn status_value(&self) -> &str {
        if *self { "ok" } else { "warn" }
    }
}

pub fn tool_yaml<S: StatusValue>(
    name: &str,
    args: &serde_json::Value,
    status: S,
    output: &str,
    batch: usize,
) -> String {
    use std::fmt::Write as _;
    let mut record = format!("- tool: {}\n", yaml::key(name));
    let (pad, indent) = ("  ", 4);
    let args_value = if args.is_object() {
        args.clone()
    } else {
        serde_json::json!({"raw": args})
    };
    let args = yaml::escape_separators(&args_value.to_string());
    let status = status.status_value();
    match status {
        "ok" | "0" => {
            let _ = writeln!(record, "{pad}args: {args}\n{pad}ok: true");
        }
        "warn" => {
            let _ = writeln!(record, "{pad}args: {args}\n{pad}ok: false");
        }
        status => {
            let _ = writeln!(
                record,
                "{pad}args: {args}\n{pad}status: {}",
                yaml::quote(status)
            );
        }
    }

    if batch > 1 {
        let _ = writeln!(record, "{pad}batch: {batch}");
    }
    let _ = writeln!(record, "{pad}output: {}", yaml::scalar(output, indent));
    record
}

pub fn parse_records(text: &str) -> Result<Vec<Entry>, String> {
    if text.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut records = Vec::new();
    let mut offset: usize = 0;
    let mut start: usize = 0;
    let mut body = None;
    for line in text.split_inclusive('\n') {
        if let Some((at, kind)) = body
            && line.starts_with("- ")
        {
            records.push(StoredEntry::Legacy(streamed_scalar(
                &text[at..offset.saturating_sub(1).max(at)],
                kind,
            )));
            body = None;
            start = offset;
        }
        if let Some(kind) = streamed_header(line) {
            parse_chunk(&text[start..offset], &mut records)?;
            body = Some((offset + line.len(), kind));
        }
        offset += line.len();
    }
    if let Some((at, kind)) = body {
        records.push(StoredEntry::Legacy(streamed_scalar(&text[at..], kind)));
    } else {
        parse_chunk(&text[start..], &mut records)?;
    }
    decode_records(records)
}

fn parse_chunk(text: &str, records: &mut Vec<StoredEntry>) -> Result<(), String> {
    if text.trim().is_empty() {
        return Ok(());
    }
    let mut parsed: Vec<StoredEntry> = serde_saphyr::from_str_with_options(
        text,
        serde_saphyr::options! { reject_unsupported_tags: true },
    )
    .map_err(|e| e.to_string())?;
    records.append(&mut parsed);
    Ok(())
}

pub(super) fn decode_records(records: Vec<StoredEntry>) -> Result<Vec<Entry>, String> {
    let mut entries = Vec::new();
    let mut results = Vec::new();
    let mut remaining = 0;
    for record in records {
        let tool = match record {
            StoredEntry::Tool { mut tool } => {
                if let serde_json::Value::String(text) = tool.result.args {
                    tool.result.args = serde_json::json!({"args": text});
                }
                Some(tool)
            }
            StoredEntry::FlatTool {
                tool,
                args,
                status,
                output,
                batch,
            } => Some(CompletedTool {
                name: tool,
                result: ToolOutcome {
                    args: match (args, &status) {
                        (serde_json::Value::String(text), StoredStatus::Bool(_)) => {
                            serde_json::json!({"args": text})
                        }
                        (args, _) => args,
                    },
                    status,
                    output,
                    batch,
                },
            }),
            StoredEntry::KeyedTool { tool } => {
                let mut tools = tool.tools.into_iter();
                let (name, result) = tools.next().ok_or("missing tool name")?;
                if tools.next().is_some() {
                    return Err("a tool record must contain exactly one name".into());
                }
                let mut result = result;
                if let serde_json::Value::String(text) = result.args {
                    result.args = serde_json::json!({"args": text});
                }
                Some(CompletedTool { name, result })
            }
            StoredEntry::Split { tools } => {
                remaining = 0;
                entries.append(&mut results);
                entries.push(match tools {
                    StoredTool::Call(call) => Entry::Call(call),
                    StoredTool::Result(result) => Entry::Result(result),
                });
                None
            }
            StoredEntry::Legacy(entry) => {
                remaining = 0;
                entries.append(&mut results);
                entries.push(entry);
                None
            }
        };
        if let Some(CompletedTool { name, result }) = tool {
            result.status.validate()?;
            if let Some(batch) = result.batch {
                if batch < 2 || remaining != 0 {
                    return Err("invalid tool batch".into());
                }
                remaining = batch;
            }
            entries.push(Entry::Call(CallRecord::Structured {
                name: name.clone(),
                args: result.args,
            }));
            results.push(Entry::Result(ResultRecord::from_status(
                name,
                result.status.as_string(),
                result.output,
            )));
            remaining = remaining.saturating_sub(1);
            if remaining == 0 {
                entries.append(&mut results);
            }
        }
    }
    // A crash can leave only the first complete records of the final batch.
    entries.append(&mut results);
    Ok(entries)
}

#[allow(dead_code)]
fn result_output(result: &ResultRecord) -> &str {
    match result {
        ResultRecord::Structured { output, .. }
        | ResultRecord::Status { output, .. }
        | ResultRecord::Legacy(output) => output,
    }
}

#[cfg(test)]
fn interrupted(entries: &[Entry]) -> Vec<Entry> {
    use std::collections::{HashMap, VecDeque};
    let mut active = vec![false; entries.len()];
    let mut stack = Vec::new();
    let mut named: HashMap<&str, VecDeque<usize>> = HashMap::new();
    for (i, entry) in entries.iter().enumerate() {
        match entry {
            Entry::Call(call) => {
                active[i] = true;
                stack.push(i);
                if let CallRecord::Structured { name, .. } = call {
                    named.entry(name).or_default().push_back(i);
                }
            }
            Entry::Result(ResultRecord::Legacy(_)) => {
                while stack.last().is_some_and(|&i| !active[i]) {
                    stack.pop();
                }
                if let Some(i) = stack.pop() {
                    active[i] = false;
                }
            }
            Entry::Result(
                ResultRecord::Structured { name, .. } | ResultRecord::Status { name, .. },
            ) => {
                if let Some(queue) = named.get_mut(name.as_str()) {
                    while let Some(i) = queue.pop_front() {
                        if active[i] {
                            active[i] = false;
                            break;
                        }
                    }
                }
            }
            _ => {}
        }
    }
    active
        .into_iter()
        .enumerate()
        .filter(|(_, active)| *active)
        .map(|(i, _)| match &entries[i] {
            Entry::Call(CallRecord::Structured { name, .. }) => {
                Entry::Result(ResultRecord::Structured {
                    name: name.clone(),
                    ok: false,
                    output: "interrupted".into(),
                })
            }
            _ => Entry::Result(ResultRecord::Legacy("interrupted".into())),
        })
        .collect()
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum UserText {
    Plain(String),
    From { from: String, text: String },
}

impl Entry {
    pub fn text(&self) -> std::borrow::Cow<'_, str> {
        use std::borrow::Cow;
        match self {
            Self::User(UserText::Plain(t))
            | Self::User(UserText::From { text: t, .. })
            | Self::Model(t)
            | Self::Reasoning(t)
            | Self::System(t)
            | Self::Stage(t)
            | Self::Meta {
                harness_file: t, ..
            }
            | Self::Call(CallRecord::Legacy(t))
            | Self::Result(ResultRecord::Legacy(t))
            | Self::Result(ResultRecord::Structured { output: t, .. })
            | Self::Result(ResultRecord::Status { output: t, .. }) => Cow::Borrowed(t),
            Self::Call(CallRecord::Structured { name, args }) => {
                Cow::Owned(format!("{name}({args})"))
            }
            Self::Detection { reason, .. } => Cow::Borrowed(reason),
            Self::ProxyRequest(value) | Self::ProxyResponse(value) => Cow::Owned(value.to_string()),
        }
    }

    pub fn yaml(&self) -> String {
        match self {
            Self::User(UserText::Plain(t)) => format!("- user: {}", yaml::scalar(t, 4)),
            Self::User(UserText::From { from, text }) => {
                format!(
                    "- user:\n    from: {}\n    text: {}",
                    yaml::scalar(from, 6),
                    yaml::scalar(text, 6)
                )
            }
            Self::Model(t) => {
                // A standalone record has no streaming separator to remove.
                format!("- model: {}", yaml::quote(t))
            }
            Self::Reasoning(t) => format!("- reasoning: {}", yaml::quote(t)),
            Self::Call(CallRecord::Legacy(t)) => {
                format!("- tool:\n    call: {}", yaml::scalar(t, 6))
            }
            Self::Result(ResultRecord::Legacy(t)) => {
                format!("- tool:\n    result: {}", yaml::scalar(t, 6))
            }
            Self::Call(CallRecord::Structured { name, args }) => {
                let args = yaml::escape_separators(&args.to_string());
                format!(
                    "- tool:\n    call:\n      name: {}\n      args: {args}",
                    yaml::quote(name)
                )
            }
            Self::Result(ResultRecord::Structured { name, ok, output }) => {
                format!(
                    "- tool:\n    result:\n      name: {}\n      ok: {}\n      output: {}",
                    yaml::scalar(name, 8),
                    ok,
                    yaml::scalar(output, 8)
                )
            }
            Self::Result(ResultRecord::Status {
                name,
                status,
                output,
            }) => {
                format!(
                    "- tool:\n    result:\n      name: {}\n      status: {}\n      output: {}",
                    yaml::scalar(name, 8),
                    yaml::quote(status),
                    yaml::scalar(output, 8)
                )
            }
            Self::System(t) => format!("- system: {}", yaml::scalar(t, 4)),
            Self::Stage(t) => format!("- stage: {}", yaml::scalar(t, 4)),
            Self::Detection {
                reason,
                detector_lag,
            } => format!(
                "- detection:\n    reason: {}\n    detector_lag: {detector_lag}",
                yaml::scalar(reason, 6)
            ),
            Self::ProxyRequest(value) => {
                format!(
                    "- proxy_request: {}",
                    yaml::escape_separators(&value.to_string())
                )
            }
            Self::ProxyResponse(value) => {
                format!(
                    "- proxy_response: {}",
                    yaml::escape_separators(&value.to_string())
                )
            }
            Self::Meta {
                harness_file,
                schema_version,
            } => format!(
                "- meta:\n    harness_file: {}\n    schema_version: {schema_version}",
                yaml::scalar(harness_file, 6)
            ),
        }
    }
}

#[derive(Clone, Copy)]
pub struct Palette(pub bool);

impl Palette {
    #[cfg(test)]
    pub fn write(
        self,
        entry: &Entry,
        record: &str,
        mut out: impl std::io::Write,
    ) -> std::io::Result<()> {
        let (key, color) = match entry {
            Entry::User(_) => ("- user:", "36"),
            Entry::Model(_) => ("- model:", "32"),
            Entry::Call(_) | Entry::Result(_) => ("- tool:", "33"),
            Entry::System(_) => ("- system:", "35"),
            Entry::Stage(_) => ("- stage:", "35"),
            Entry::Detection { .. } => ("- detection:", "35"),
            Entry::Reasoning(_) => ("- reasoning:", "35"),
            Entry::Meta { .. } => ("- meta:", "35"),
            Entry::ProxyRequest(_) => ("- proxy_request:", "33"),
            Entry::ProxyResponse(_) => ("- proxy_response:", "33"),
        };
        if self.0
            && let Some(body) = record.strip_prefix(key)
        {
            self.label(key, color, &mut out)?;
            out.write_all(body.as_bytes())
        } else {
            out.write_all(record.as_bytes())
        }
    }

    pub fn tools(self, records: &str, mut out: impl std::io::Write) -> std::io::Result<()> {
        if !self.0 {
            return out.write_all(records.as_bytes());
        }
        for line in records.split_inclusive('\n') {
            if let Some(body) = line.strip_prefix("- tool:") {
                self.label("- tool:", "33", &mut out)?;
                out.write_all(body.as_bytes())?;
            } else {
                out.write_all(line.as_bytes())?;
            }
        }
        Ok(())
    }

    pub fn label(
        self,
        key: &str,
        color: &str,
        mut out: impl std::io::Write,
    ) -> std::io::Result<()> {
        if self.0 {
            write!(out, "\x1b[{color}m{key}\x1b[0m")
        } else {
            out.write_all(key.as_bytes())
        }
    }

    /// Writes a YAML record while styling its role and Markdown message body.
    /// The underlying YAML text is unchanged except for terminal ANSI bytes.
    pub fn yaml_record(
        self,
        entry: &Entry,
        record: &str,
        mut out: impl std::io::Write,
    ) -> std::io::Result<()> {
        let key = match entry {
            Entry::User(_) => "- user:",
            Entry::Model(_) => "- model:",
            Entry::Reasoning(_) => "- reasoning:",
            Entry::Call(_) | Entry::Result(_) => "- tool:",
            Entry::System(_) => "- system:",
            Entry::Stage(_) => "- stage:",
            Entry::Detection { .. } => "- detection:",
            Entry::Meta { .. } => "- meta:",
            Entry::ProxyRequest(_) => "- proxy_request:",
            Entry::ProxyResponse(_) => "- proxy_response:",
        };
        let records = record.trim_start_matches('\n');
        let Some(body) = records.strip_prefix(key) else {
            return out.write_all(record.as_bytes());
        };
        out.write_all(&record.as_bytes()[..record.len() - records.len()])?;
        let color = match entry {
            Entry::User(_) => "36",
            Entry::Model(_) => "32",
            Entry::Reasoning(_)
            | Entry::System(_)
            | Entry::Stage(_)
            | Entry::Detection { .. }
            | Entry::Meta { .. } => "35",
            Entry::ProxyRequest(_) | Entry::ProxyResponse(_) => "33",
            Entry::Call(_) | Entry::Result(_) => "33",
        };
        self.label(key, color, &mut out)?;
        if self.0
            && matches!(
                entry,
                Entry::User(_) | Entry::Model(_) | Entry::Reasoning(_)
            )
        {
            markdown_body(body, &mut out)
        } else {
            out.write_all(body.as_bytes())
        }
    }
}

fn markdown_body(body: &str, mut out: impl std::io::Write) -> std::io::Result<()> {
    let mut fence = 0;
    for line in body.split_inclusive('\n') {
        let trimmed = line.trim_start();
        let ticks = trimmed.bytes().take_while(|&b| b == b'`').count();
        if fence != 0 || ticks >= 3 {
            out.write_all(line.as_bytes())?;
            if fence == 0 {
                fence = ticks;
            } else if ticks >= fence && trimmed[ticks..].trim().is_empty() {
                fence = 0;
            }
        } else {
            markdown_line(line, &mut out)?;
        }
    }
    Ok(())
}

// A terminal view of common Markdown spans. Keep the source characters so
// cursor positions and the unstyled transcript stay identical.
pub fn markdown_line(mut text: &str, mut out: impl std::io::Write) -> std::io::Result<()> {
    let body = text.trim_start();
    let hashes = body.bytes().take_while(|&b| b == b'#').count();
    if (1..=6).contains(&hashes) && body[hashes..].starts_with(' ') {
        return write!(out, "\x1b[1;36m{text}\x1b[0m");
    }
    while let Some(i) = text.find(['*', '`']) {
        out.write_all(&text.as_bytes()[..i])?;
        text = &text[i..];
        let (mark, style) = if text.starts_with('`') {
            ("`", "33")
        } else if text.starts_with("**") {
            ("**", "1")
        } else {
            ("*", "3")
        };
        let rest = &text[mark.len()..];
        if let Some(end) = rest.find(mark).filter(|&n| n != 0) {
            let len = mark.len() * 2 + end;
            write!(out, "\x1b[{style}m{}\x1b[0m", &text[..len])?;
            text = &text[len..];
        } else {
            out.write_all(mark.as_bytes())?;
            text = rest;
        }
    }
    out.write_all(text.as_bytes())
}

#[cfg(test)]
pub fn render(
    entries: &[Entry],
    markdown: bool,
    palette: Palette,
    mut out: impl std::io::Write,
) -> std::io::Result<()> {
    let mut i = 0;
    while i < entries.len() {
        let start = i;
        if matches!(entries[i], Entry::Call(CallRecord::Structured { .. })) {
            let batch = entries[i..]
                .iter()
                .take_while(|entry| matches!(entry, Entry::Call(CallRecord::Structured { .. })))
                .count();
            let (calls, rest) = entries[i..].split_at(batch);
            if let Some(results) = rest.get(..batch)
                    && calls.iter().zip(results).all(|(call, result)| matches!((call, result),
                        (Entry::Call(CallRecord::Structured { name, .. }), Entry::Result(ResultRecord::Structured { name: result_name, .. } | ResultRecord::Status { name: result_name, .. })) if name == result_name))
                {
                    for (index, (call, result)) in calls.iter().zip(results).enumerate() {
                        if let (Entry::Call(CallRecord::Structured { name, args }), Entry::Result(result)) = (call, result) {
                            let status = match result {
                                ResultRecord::Structured { ok, .. } => if *ok { "ok" } else { "warn" },
                                ResultRecord::Status { status, .. } => status,
                                ResultRecord::Legacy(_) => "warn",
                            };
                            let output = result_output(result);
                            let line = tool_yaml(name, args, status, output, if index == 0 { batch } else { 0 });
                            if markdown {
                                palette.label("## Tool", "1;33", &mut out)?;
                                writeln!(out, "\n")?;
                                for row in line.lines() {
                                    writeln!(out, "    {row}")?;
                                }
                                writeln!(out)?;
                            } else {
                                palette.tools(&line, &mut out)?;
                            }
                        }
                    }
                    i += 2 * batch;
                    continue;
                }
            i += batch;
        } else {
            i += 1;
        }
        for entry in &entries[start..i] {
            if !markdown {
                palette.write(entry, &entry.yaml(), &mut out)?;
                writeln!(out)?;
                continue;
            }
            let (role, style) = match entry {
                Entry::User(_) => ("User", "1;36"),
                Entry::Model(_) => ("Model", "1;32"),
                Entry::Call(_) | Entry::Result(_) => ("Tools", "1;33"),
                Entry::System(_) => ("System", "1;35"),
                Entry::Stage(_) => ("Stage", "1;35"),
                Entry::Detection { .. } => ("Detection", "1;35"),
                Entry::Reasoning(_) => ("Reasoning", "1;35"),
                Entry::Meta { .. } => ("Metadata", "1;35"),
                Entry::ProxyRequest(_) | Entry::ProxyResponse(_) => ("Proxy", "1;33"),
            };
            palette.label(&format!("## {role}"), style, &mut out)?;
            writeln!(out, "\n")?;
            match entry {
                Entry::User(UserText::Plain(text))
                | Entry::Model(text)
                | Entry::Reasoning(text)
                    if !text
                        .chars()
                        .any(|c| c.is_control() && !matches!(c, '\n' | '\t')) =>
                {
                    if palette.0 {
                        markdown_body(text, &mut out)?;
                    } else {
                        out.write_all(text.as_bytes())?;
                    }
                    writeln!(out)?;
                }
                _ => {
                    for line in entry.yaml().split('\n') {
                        writeln!(out, "    {line}")?;
                    }
                }
            }
            writeln!(out)?;
        }
    }
    out.flush()
}

#[cfg(test)]
mod record_tests {
    use super::*;
    use serde_json::json;

    fn call(name: &str, args: serde_json::Value) -> Entry {
        Entry::Call(CallRecord::Structured {
            name: name.into(),
            args,
        })
    }
    fn result(name: &str) -> Entry {
        Entry::Result(ResultRecord::Structured {
            name: name.into(),
            ok: true,
            output: "ok".into(),
        })
    }
    #[tokio::test]
    async fn chat_trace_comment_precedes_first_dialogue_entry() -> anyhow::Result<()> {
        let dir = std::env::temp_dir();
        let mut trace = Trace::create_in(&dir)
            .await
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let path = dir.join(format!("{}.yaml", trace.id));
        let result = async {
            trace
                .write_comment("harness: custom-harness.yaml; trace: 1234abcd")
                .await?;
            trace
                .push(Entry::Meta {
                    harness_file: "custom-harness.yaml".into(),
                    schema_version: 2,
                })
                .await?;
            trace
                .push(Entry::User(UserText::Plain("hello".into())))
                .await?;
            let raw = tokio::fs::read_to_string(&path).await?;
            assert!(raw.starts_with("# harness: custom-harness.yaml; trace: 1234abcd\n"));
            assert!(raw.find("# harness:").unwrap() < raw.find("- meta:").unwrap());
            assert!(raw.find("- meta:").unwrap() < raw.find("- user:").unwrap());
            assert!(raw.contains("schema_version: 2"));
            assert_eq!(
                parse_records(&raw).map_err(|error| anyhow::anyhow!(error))?,
                vec![
                    Entry::Meta {
                        harness_file: "custom-harness.yaml".into(),
                        schema_version: 2,
                    },
                    Entry::User(UserText::Plain("hello".into()))
                ]
            );
            assert_eq!(
                parse_records("- meta:\n    harness_file: legacy.yaml\n")
                    .map_err(|error| anyhow::anyhow!(error))?,
                vec![Entry::Meta {
                    harness_file: "legacy.yaml".into(),
                    schema_version: 0,
                }],
                "metadata written before schema versioning remains readable"
            );
            Ok::<_, anyhow::Error>(())
        }
        .await;
        let _ = tokio::fs::remove_file(path).await;
        result
    }

    #[tokio::test]
    async fn streamed_scalar_preserves_each_flushed_prefix_and_following_record()
    -> anyhow::Result<()> {
        let path = std::env::temp_dir();
        let mut trace = Trace::create_in(&path)
            .await
            .map_err(|e| anyhow::anyhow!("{e:?}"))?;
        let path = path.join(format!("{}.yaml", trace.id));
        let result = async {
            let mut writer = ModelScalar::default();
            let mut expected = String::new();
            for fragment in [
                "\n",
                "  He",
                "llo 世界",
                "\\u0000",
                "\r\n\n",
                "- user: not a record",
                "\n",
            ] {
                writer.append(&mut trace, fragment).await?;
                expected.push_str(fragment);
                let raw = tokio::fs::read_to_string(&path).await?;
                let _decoded: Vec<serde_json::Value> = serde_saphyr::from_str(&raw)?;

                assert_eq!(
                    parse_records(&raw),
                    Ok(vec![Entry::Model(expected.clone())])
                );
            }
            let user = Entry::User(UserText::Plain("next".into()));
            trace.push(user.clone()).await?;
            let raw = tokio::fs::read_to_string(&path).await?;
            assert_eq!(parse_records(&raw), Ok(vec![Entry::Model(expected), user]));
            Ok::<(), anyhow::Error>(())
        }
        .await;
        tokio::fs::remove_file(path).await?;
        result
    }

    #[tokio::test]
    async fn streamed_reasoning_is_one_record_and_survives_append_reads() -> anyhow::Result<()> {
        let dir = std::env::temp_dir();
        let mut trace = Trace::create_in(&dir)
            .await
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let path = dir.join(format!("{}.yaml", trace.id));
        let result = async {
            let mut writer = ModelScalar::reasoning(false);
            let mut expected = String::new();
            for fragment in ["thinking ", "in pieces", "\nwith lines"] {
                writer.append(&mut trace, fragment).await?;
                expected.push_str(fragment);
                let raw = tokio::fs::read_to_string(&path).await?;
                assert!(raw.starts_with("- reasoning: |\n"));
                assert!(!raw.contains("uzda-stream"));
                assert_eq!(
                    parse_records(&raw),
                    Ok(vec![Entry::Reasoning(expected.clone())])
                );
            }
            trace
                .push(Entry::User(UserText::Plain("next".into())))
                .await?;
            let raw = tokio::fs::read_to_string(&path).await?;
            assert_eq!(
                parse_records(&raw),
                Ok(vec![
                    Entry::Reasoning(expected),
                    Entry::User(UserText::Plain("next".into()))
                ])
            );
            Ok::<(), anyhow::Error>(())
        }
        .await;
        tokio::fs::remove_file(path).await?;
        result
    }

    #[test]
    fn transfer_requires_a_result_after_the_call() {
        let transfer = "transfer_to_next";
        let mut entries = vec![result(transfer), call(transfer, json!({}))];
        assert_eq!(stage(&entries, "first", |_| true), "first");
        entries.push(result(transfer));
        assert_eq!(stage(&entries, "first", |_| true), "next");
    }

    #[test]
    fn structured_and_legacy_roundtrip() {
        let entries = vec![
            call(
                "read,}]",
                json!({"path":"a #", "nested":[1, true, null, {"quoted":"\"\n\r\u{2028}\u{2029}\u{0085}\0", "number":"0123", "trailing":"x\n\n"}]}),
            ),
            call("bad", json!("{invalid")),
            Entry::Result(ResultRecord::Structured {
                name: "read,}]".into(),
                ok: true,
                output: "first\nsecond\n\n".into(),
            }),
            Entry::Call(CallRecord::Legacy("old()".into())),
            Entry::Result(ResultRecord::Legacy("done".into())),
        ];
        let text = entries
            .iter()
            .map(|e| format!("{}\n", e.yaml()))
            .collect::<String>();
        assert_eq!(parse_records(&text).unwrap(), entries);
        assert_eq!(
            parse_records("- call: old()\n- result: done\n").unwrap(),
            entries[3..]
        );
        assert!(parse_records("- call: [broken").is_err());
    }
    #[test]
    fn tool_blocks_round_trip_as_standard_yaml_in_batch_order() -> std::io::Result<()> {
        let entries = vec![
            call("run", json!({"args": "ls"})),
            call("run", json!({"args": "pwd"})),
            Entry::Result(ResultRecord::Structured {
                name: "run".into(),
                ok: true,
                output: "first\nsecond\n".into(),
            }),
            result("run"),
        ];
        let mut out = Vec::new();
        render(&entries, false, Palette(false), &mut out)?;
        let out = String::from_utf8_lossy(&out);
        assert!(out.starts_with(concat!(
            "- tool: run\n  args: {\"args\":\"ls\"}\n",
            "  ok: true\n  batch: 2\n  output: |\n    first\n    second\n"
        )));
        let raw: Vec<serde_json::Value> =
            serde_saphyr::from_str(&out).map_err(std::io::Error::other)?;
        assert_eq!(raw.len(), 2);
        assert_eq!(raw[0]["tool"], "run");
        assert_eq!(raw[0]["args"], json!({"args": "ls"}));
        assert_eq!(raw[0]["ok"], true);
        assert!(raw[0].get("status").is_none());
        assert_eq!(raw[0]["output"], "first\nsecond\n");
        assert_eq!(parse_records(&out), Ok(entries));
        assert_eq!(
            parse_records("- tool: {name: print, args: {}, ok: true, output: hi}\n"),
            parse_records("- tool: {print: {args: {}, ok: true, output: hi}}\n")
        );
        assert_eq!(
            parse_records("- tool: print\n  args: {}\n  ok: true\n  output: hi\n"),
            parse_records("- tool: {name: print, args: {}, ok: true, output: hi}\n")
        );
        let numeric_status =
            parse_records("- tool: print\n  args: {}\n  status: \"404\"\n  output: missing\n")
                .unwrap();
        assert!(matches!(
            numeric_status.as_slice(),
            [Entry::Call(_), Entry::Result(ResultRecord::Status { status, .. })] if status == "404"
        ));
        let new_status =
            parse_records("- tool: print\n  args: {}\n  status: warn\n  output: hi\n").unwrap();
        assert_eq!(
            new_status,
            vec![
                call("print", json!({})),
                Entry::Result(ResultRecord::Structured {
                    name: "print".into(),
                    ok: false,
                    output: "hi".into(),
                })
            ]
        );
        for legacy in [
            "- tool:\n    name: print\n    args: {}\n    ok: true\n    output: hi\n",
            "- tool: {print: {args: {}, ok: true, output: hi}}\n",
        ] {
            assert_eq!(
                parse_records(legacy).unwrap(),
                vec![
                    call("print", json!({})),
                    Entry::Result(ResultRecord::Structured {
                        name: "print".into(),
                        ok: true,
                        output: "hi".into(),
                    }),
                ]
            );
        }
        assert_eq!(
            parse_records("- tools: {call: old()}\n- tools: {result: done}\n"),
            parse_records("- call: old()\n- result: done\n")
        );
        Ok(())
    }

    #[test]
    fn command_args_round_trip_without_nested_args() -> anyhow::Result<()> {
        let line = tool_yaml(
            "read",
            &json!({"path": "notes.txt"}),
            true,
            "First line\nSecond line\n",
            0,
        );
        assert_eq!(
            line,
            concat!(
                "- tool: read\n",
                "  args: {\"path\":\"notes.txt\"}\n",
                "  ok: true\n",
                "  output: |\n",
                "    First line\n",
                "    Second line\n",
            )
        );
        let raw: Vec<serde_json::Value> = serde_saphyr::from_str(&line)?;
        assert_eq!(raw[0]["args"], json!({"path": "notes.txt"}));
        assert_eq!(raw[0]["ok"], true);
        assert_eq!(
            parse_records(&line),
            Ok(vec![
                call("read", json!({"path": "notes.txt"})),
                Entry::Result(ResultRecord::Structured {
                    name: "read".into(),
                    ok: true,
                    output: "First line\nSecond line\n".into(),
                }),
            ])
        );
        let command = "  printf one\nprintf two";
        let args = json!({"args": command});
        let command_yaml = tool_yaml("run", &args, true, "done", 0);
        let raw: Vec<serde_json::Value> = serde_saphyr::from_str(&command_yaml)?;
        assert_eq!(raw[0]["args"], args);
        assert_eq!(
            parse_records(&command_yaml),
            Ok(vec![
                call("run", args),
                Entry::Result(ResultRecord::Structured {
                    name: "run".into(),
                    ok: true,
                    output: "done".into(),
                }),
            ])
        );

        let invalid = json!("invalid arguments");
        let line = tool_yaml("run", &invalid, false, "invalid", 0);
        let raw: Vec<serde_json::Value> = serde_saphyr::from_str(&line)?;
        assert_eq!(raw[0]["ok"], false);
        assert_eq!(
            parse_records(&line).map(|entries| entries[0].clone()),
            Ok(call("run", json!({"raw": invalid})))
        );
        Ok(())
    }

    #[test]
    fn pairing_name_order_and_nearest_legacy() {
        let entries = vec![
            call("a", json!({})),
            call("b", json!({})),
            call("a", json!({})),
            result("a"),
            Entry::Result(ResultRecord::Legacy("legacy".into())),
            result("missing"),
        ];
        assert_eq!(
            interrupted(&entries),
            vec![Entry::Result(ResultRecord::Structured {
                name: "b".into(),
                ok: false,
                output: "interrupted".into()
            })]
        );
    }
    #[test]
    fn markdown_view_styles_spans_without_changing_the_trace() -> std::io::Result<()> {
        let entry = Entry::Model("# Heading\n**bold** and *italic* with `code`".into());
        let mut plain = Vec::new();
        render(
            std::slice::from_ref(&entry),
            true,
            Palette(false),
            &mut plain,
        )?;
        assert_eq!(
            plain,
            b"## Model\n\n# Heading\n**bold** and *italic* with `code`\n\n"
        );
        let mut styled = Vec::new();
        render(
            std::slice::from_ref(&entry),
            true,
            Palette(true),
            &mut styled,
        )?;
        let styled = String::from_utf8_lossy(&styled);
        for span in [
            "\x1b[1;36m# Heading",
            "\x1b[1m**bold**",
            "\x1b[3m*italic*",
            "\x1b[33m`code`",
        ] {
            assert!(styled.contains(span), "missing style for {span:?}");
        }
        let mut yaml = Vec::new();
        render(
            std::slice::from_ref(&entry),
            false,
            Palette(false),
            &mut yaml,
        )?;
        assert_eq!(yaml, format!("{}\n", entry.yaml()).as_bytes());
        Ok(())
    }

    #[test]
    fn literal_blocks_preserve_indent_and_chomping() {
        let ordinary = yaml::scalar("one\ntwo\n", 4);
        let parsed: Vec<String> = serde_saphyr::from_str(&format!("- {ordinary}\n"))
            .expect("literal block scalar must be valid YAML");
        assert_eq!(parsed, ["one\ntwo\n"]);
        for text in [
            "one\ntwo",
            "one\ntwo\n",
            "one\ntwo\n\n",
            "  one\n two\n",
            "\n\tindented",
            "  \\u0041\n\n",
        ] {
            let entry = Entry::Reasoning(text.into());
            let encoded = format!("{}\n- system: next\n", entry.yaml());
            assert!(!encoded.contains("# uzda-stream"));
            assert_eq!(
                parse_records(&encoded),
                Ok(vec![entry, Entry::System("next".into())]),
                "{encoded}"
            );
        }
    }

    #[test]
    fn hash_at_end_is_not_plain() {
        let encoded = yaml::scalar("a #", 4);
        let parsed: Vec<String> = serde_saphyr::from_str(&format!("- {encoded}\n")).unwrap();
        assert_eq!(parsed, ["a #"]);
    }

    #[test]
    fn view_never_synthesises_interrupted_for_a_live_call() {
        let entries = vec![call("slow", json!({"path": "x"}))];
        let text = format!("{}\n", entries[0].yaml());
        let path = std::env::temp_dir().join(format!(
            "uzda-view-{}-{}.yaml",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        std::fs::write(&path, &text).unwrap();
        let (got, _, _) = read_file(&path, "view").unwrap();
        let _ = std::fs::remove_file(&path);
        assert_eq!(got, entries);
        assert!(!got.iter().any(|e| matches!(e, Entry::Result(_))));
    }
}

pub fn valid_id(id: &str) -> bool {
    id.len() == 8
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[derive(Deserialize)]
#[serde(try_from = "String")]
pub struct TraceId(pub String);

impl TryFrom<String> for TraceId {
    type Error = String;

    fn try_from(s: String) -> Result<Self, String> {
        if valid_id(&s) {
            Ok(Self(s))
        } else {
            Err("id: expected 8 hex chars".to_string())
        }
    }
}

fn fresh_id() -> String {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    use std::time::{SystemTime, UNIX_EPOCH};
    let mut h = RandomState::new().build_hasher();
    h.write_u128(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
    );
    format!("{:08x}", h.finish() as u32)
}

pub fn traces_dir() -> std::io::Result<PathBuf> {
    // Additive override for process runners. HOME remains unchanged because
    // providers and tools may legitimately depend on the user's home.
    if let Some(path) = std::env::var_os("UZDA_TRACE_DIR").filter(|p| !p.is_empty()) {
        return Ok(PathBuf::from(path));
    }
    if let Some(path) = std::env::var_os("UZDA_STATE_DIR") {
        return Ok(PathBuf::from(path).join("traces"));
    }
    if let Some(home) = std::env::var_os("HOME") {
        let path = PathBuf::from(home).join(".uzda");
        if path.is_dir() {
            return Ok(path.join("traces"));
        }
    }
    Ok(std::env::current_dir()?.join(".uzda/traces"))
}

pub fn trace_path(id: &str) -> fail::Result<PathBuf> {
    Ok(traces_dir()?.join(format!("{id}.yaml")))
}

async fn read_raw_entries(id: &str) -> fail::Result<(Vec<Entry>, u64, bool)> {
    let path = trace_path(id)?;
    let id = id.to_owned();
    tokio::task::spawn_blocking(move || read_file(&path, &id))
        .await
        .map_err(|e| Error::Io(std::io::Error::other(format!("trace reader: {e}"))))?
}

/// Read a trace file from disk without synthesising anything. Used by the
/// trace viewer: a call without a recorded result stays unmatched.
fn read_file(path: &std::path::Path, id: &str) -> fail::Result<(Vec<Entry>, u64, bool)> {
    use std::io::Read;
    let file = std::fs::File::open(path)?;
    let mut bytes = Vec::new();
    file.take(MAX_TRACE + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_TRACE {
        return Err(Error::TooLarge);
    }
    let text = String::from_utf8(bytes).map_err(|e| Error::Invalid(format!("trace {id}: {e}")))?;
    let entries = parse_records(&text).map_err(|e| Error::Invalid(format!("trace {id}: {e}")))?;
    let open = text
        .lines()
        .rev()
        .find(|line| line.starts_with("- "))
        .is_some_and(|line| streamed_header(line).is_some());
    Ok((
        entries,
        text.len() as u64,
        open || (!text.is_empty() && !text.ends_with('\n')),
    ))
}

pub async fn read_entries(id: &str) -> fail::Result<Vec<Entry>> {
    Ok(read_raw_entries(id).await?.0)
}

pub struct Trace {
    pub id: String,
    pub file: tokio::fs::File,
    pub entries: Vec<Entry>,
    pub(crate) len: u64,

    pub broken: bool,
    pub(crate) open_scalar: bool,
}

// The separator belongs to the following record, not to model text.
#[derive(Clone, Copy, Default)]
enum StreamedKind {
    #[default]
    Model,
    Reasoning,
}

impl StreamedKind {
    fn header(self) -> &'static str {
        match self {
            Self::Model => "- model: |\n",
            Self::Reasoning => "- reasoning: |\n",
        }
    }

    fn entry(self, text: String) -> Entry {
        match self {
            Self::Model => Entry::Model(text),
            Self::Reasoning => Entry::Reasoning(text),
        }
    }
}

fn streamed_header(line: &str) -> Option<StreamedKind> {
    match line.trim_end() {
        "- model: |2" | "- model: |" | "- model: | # uzda-stream" => Some(StreamedKind::Model),
        "- reasoning: |" | "- reasoning: |2" | "- reasoning: | # uzda-stream" => {
            Some(StreamedKind::Reasoning)
        }
        _ => None,
    }
}

#[derive(Default)]
pub struct ModelScalar {
    kind: StreamedKind,
    open: bool,
    line_start: bool,
    separator: bool,
    buffer: String,
}

impl ModelScalar {
    pub fn streaming(separator: bool) -> Self {
        Self::with_kind(separator, StreamedKind::Model)
    }

    pub fn reasoning(separator: bool) -> Self {
        Self::with_kind(separator, StreamedKind::Reasoning)
    }

    pub fn set_separator(&mut self, separator: bool) {
        if !self.open {
            self.separator = separator;
        }
    }

    fn with_kind(separator: bool, kind: StreamedKind) -> Self {
        Self {
            kind,
            open: false,
            line_start: true,
            separator,
            buffer: String::new(),
        }
    }

    pub fn format(&mut self, text: &str) -> &str {
        use std::fmt::Write as _;
        self.buffer.clear();
        if text.is_empty() {
            return &self.buffer;
        }
        if !self.open {
            if self.separator {
                self.buffer.push('\n');
            }
            self.buffer.push_str(self.kind.header());
            self.line_start = true;
            self.open = true;
        }
        for c in text.chars() {
            if self.line_start && c != '\n' {
                self.buffer.push_str("    ");
            }
            if self.line_start && matches!(c, ' ' | '\t') {
                let _ = write!(self.buffer, "\\u{:04x}", c as u32);
            } else if c == '\\' {
                self.buffer.push_str("\\\\");
            } else if yaml::block_control(c) {
                let _ = write!(self.buffer, "\\u{:04x}", c as u32);
            } else {
                self.buffer.push(c);
            }
            self.line_start = c == '\n';
        }
        &self.buffer
    }

    #[cfg(test)]
    pub async fn append(&mut self, trace: &mut Trace, text: &str) -> std::io::Result<&str> {
        if !self.open {
            self.separator = trace.open_scalar;
        }
        let formatted = self.format(text);
        trace.write(formatted).await?;
        if !text.is_empty() {
            trace.open_scalar = true;
        }
        Ok(&self.buffer)
    }
}

fn streamed_scalar(body: &str, kind: StreamedKind) -> Entry {
    let mut text = String::with_capacity(body.len());
    for line in body.split_inclusive('\n') {
        let mut rest = line.strip_prefix("    ").unwrap_or(line);
        while let Some(i) = rest.find('\\') {
            text.push_str(&rest[..i]);
            let escape = &rest[i + 1..];
            if let Some(tail) = escape.strip_prefix('\\') {
                text.push('\\');
                rest = tail;
            } else if let Some(hex) = escape.strip_prefix('u').and_then(|x| x.get(..4))
                && let Ok(code) = u32::from_str_radix(hex, 16)
                && let Some(c) = char::from_u32(code)
            {
                text.push(c);
                rest = &escape[5..];
            } else {
                // A write can stop inside an escape at EOF. Keep that suffix literal.
                rest = &rest[i..];
                break;
            }
        }
        text.push_str(rest);
    }
    kind.entry(text)
}

impl Trace {
    pub async fn create() -> fail::Result<Trace> {
        let dir = traces_dir()?;
        let mut builder = tokio::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        builder.mode(0o700);
        builder.create(&dir).await?;
        Self::create_in(&dir).await
    }

    async fn create_in(dir: &std::path::Path) -> fail::Result<Trace> {
        for _ in 0..ID_TRIES {
            let id = fresh_id();
            let path = dir.join(format!("{id}.yaml"));
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            options.mode(0o600);
            match options.open(&path).await {
                Ok(file) => {
                    return Ok(Trace {
                        id,
                        file,
                        entries: Vec::new(),
                        len: 0,
                        broken: false,
                        open_scalar: false,
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "cannot allocate a trace id",
        )
        .into())
    }

    pub async fn open(id: String) -> fail::Result<Trace> {
        let (entries, len, open_scalar) = read_raw_entries(&id).await?;
        let file = OpenOptions::new()
            .append(true)
            .open(trace_path(&id)?)
            .await?;
        Ok(Trace {
            id,
            file,
            entries,
            len,
            open_scalar,
            broken: false,
        })
    }

    pub async fn push(&mut self, e: Entry) -> std::io::Result<String> {
        let line = format!("{}\n", e.yaml());
        let line = self.append(line).await?;
        self.entries.push(e);
        Ok(line)
    }

    pub(crate) async fn write_comment(&mut self, comment: &str) -> std::io::Result<()> {
        if comment.contains(['\n', '\r']) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "trace comments must be one line",
            ));
        }
        self.append(format!("# {comment}\n")).await?;
        Ok(())
    }

    pub(crate) async fn rollback_stream(
        &mut self,
        len: u64,
        open_scalar: bool,
    ) -> std::io::Result<()> {
        self.file.set_len(len).await?;
        self.file.seek(std::io::SeekFrom::Start(len)).await?;
        self.len = len;
        self.open_scalar = open_scalar;
        Ok(())
    }

    pub(super) async fn append(&mut self, mut line: String) -> std::io::Result<String> {
        if self.open_scalar {
            line.insert(0, '\n');
        }
        self.write(&line).await?;
        self.open_scalar = false;
        Ok(line)
    }

    pub(crate) async fn write(&mut self, line: &str) -> std::io::Result<()> {
        let bytes = line.len() as u64;
        if self.len.saturating_add(bytes) > MAX_TRACE {
            return Err(std::io::Error::other("trace size limit exceeded"));
        }
        self.file.write_all(line.as_bytes()).await?;
        self.file.flush().await?;
        self.len = self.len.saturating_add(bytes);
        Ok(())
    }
}

pub fn stage(entries: &[Entry], start: &str, exists: impl Fn(&str) -> bool) -> String {
    let mut stage = start;
    let mut pending = std::collections::HashMap::<&str, usize>::new();
    for entry in entries {
        match entry {
            Entry::Stage(name) if exists(name) => stage = name,
            Entry::Call(CallRecord::Structured { name, .. })
                if name.starts_with("transfer_to_") =>
            {
                *pending.entry(name).or_default() += 1;
            }
            Entry::Result(result) => {
                let (name, ok) = match result {
                    ResultRecord::Structured { name, ok, .. } => (name, *ok),
                    ResultRecord::Status { name, status, .. } => (name, status == "ok"),
                    ResultRecord::Legacy(_) => continue,
                };
                if let Some(count) = pending.get_mut(name.as_str()).filter(|n| **n > 0) {
                    *count -= 1;
                    if let Some(target) = name.strip_prefix("transfer_to_")
                        && ok
                        && exists(target)
                    {
                        stage = target;
                    }
                }
            }
            Entry::User(_) | Entry::Model(_) => pending.clear(),
            _ => {}
        }
    }
    stage.to_owned()
}
