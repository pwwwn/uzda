use std::env;
use std::path::PathBuf;

pub enum Command {
    Serve {
        path: PathBuf,
        mode: ServeMode,
    },
    Mcp {
        path: PathBuf,
        transport: McpTransport,
        addr: Option<String>,
    },
    Run {
        manifest: Option<PathBuf>,
        query: Vec<String>,
        json: bool,
        verbose: bool,
        quiet: bool,
        script: bool,
        loop_recovery: bool,
    },
    Chat {
        manifest: Option<PathBuf>,
        resume: Option<crate::trace::TraceId>,
        initial: Option<String>,
        no_color: bool,
        text: bool,
        loop_recovery: bool,
    },
    Validate(Option<PathBuf>),
    Help,
    Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServeMode {
    Api,
    Passthrough,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum McpTransport {
    Stdio,
    StreamableHttp,
    HttpJsonRpc,
    HttpSse,
}

pub fn parse() -> Result<Command, String> {
    parse_args(env::args().skip(1))
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Command, String> {
    let Some(command) = args.next() else {
        return Err(help());
    };
    if command == "-h" || command == "--help" {
        return Ok(Command::Help);
    }
    if command == "-V" || command == "--version" {
        return Ok(Command::Version);
    }
    if command == "serve" {
        let mut mode = ServeMode::Api;
        let mut path = None;
        for arg in args {
            match arg.as_str() {
                "--passthrough" if mode == ServeMode::Api => mode = ServeMode::Passthrough,
                "--passthrough" => return Err("serve modes are mutually exclusive".into()),
                "-h" | "--help" => return Ok(Command::Help),
                _ if path.is_none() => path = Some(PathBuf::from(arg)),
                _ => return Err("usage: uzda serve [--passthrough] MANIFEST|HARNESS_DIR".into()),
            }
        }
        return path
            .map(|path| Command::Serve { path, mode })
            .ok_or_else(|| "serve requires a harness manifest or router directory".to_string());
    }
    if command == "mcp" {
        let mut transport = None;
        let mut addr = None;
        let mut path = None;
        let mut args = args;
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--stdio" if transport.is_none() => transport = Some(McpTransport::Stdio),
                "--streamable-http" if transport.is_none() => {
                    transport = Some(McpTransport::StreamableHttp)
                }
                "--http-json-rpc" if transport.is_none() => {
                    transport = Some(McpTransport::HttpJsonRpc)
                }
                "--http-sse" if transport.is_none() => transport = Some(McpTransport::HttpSse),
                "--stdio" | "--streamable-http" | "--http-json-rpc" | "--http-sse" => {
                    return Err("choose exactly one MCP transport".into());
                }
                "--addr" => {
                    if addr.is_some() {
                        return Err("--addr may only be specified once".into());
                    }
                    addr = Some(args.next().ok_or_else(|| "--addr requires an address".to_string())?);
                }
                "-h" | "--help" => return Ok(Command::Help),
                _ if path.is_none() => path = Some(PathBuf::from(arg)),
                _ => return Err("usage: uzda mcp (--stdio|--streamable-http|--http-sse|--http-json-rpc) [--addr ADDR] MANIFEST|HARNESS_DIR".into()),
            }
        }
        let transport =
            transport.ok_or_else(|| "uzda mcp requires an explicit transport".to_string())?;
        if transport == McpTransport::Stdio && addr.is_some() {
            return Err("--addr is only valid for HTTP MCP transports".into());
        }
        let path = path.ok_or_else(|| {
            "uzda mcp requires a harness manifest or router directory".to_string()
        })?;
        return Ok(Command::Mcp {
            path,
            transport,
            addr,
        });
    }
    if command == "validate" {
        let path = args.next();
        if matches!(path.as_deref(), Some("-h" | "--help")) {
            return Ok(Command::Help);
        }
        if args.next().is_some() {
            return Err("usage: uzda validate [MANIFEST]".into());
        }
        return Ok(Command::Validate(path.map(PathBuf::from)));
    }

    let chat = command == "chat";
    if command != "run" && !chat {
        return Err(format!("unknown command: {command}"));
    }
    let mut manifest = None;
    let mut query = Vec::new();
    let mut initial = None;
    let mut json = false;
    let mut verbose = false;
    let mut quiet = false;
    let mut script = false;
    let mut loop_recovery = true;
    let mut no_color = false;
    let mut text = false;
    let mut resume = None;
    let mut positional = false;
    while let Some(arg) = args.next() {
        if !positional && arg == "--" {
            positional = true;
            continue;
        }
        if !positional && (arg == "-h" || arg == "--help") {
            return Ok(Command::Help);
        }
        if !positional && (arg == "-j" || arg == "--json") {
            json = true;
            continue;
        }
        if !positional && (arg == "-v" || arg == "--verbose") {
            verbose = true;
            continue;
        }
        if !positional && (arg == "-q" || arg == "--quiet") {
            quiet = true;
            continue;
        }
        if !positional && arg == "--script" {
            if chat {
                return Err("--script is only available for run".into());
            }
            script = true;
            continue;
        }
        if !positional && arg == "--loop-recovery" {
            loop_recovery = true;
            continue;
        }
        if !positional && arg == "--no-loop-recovery" {
            loop_recovery = false;
            continue;
        }
        if !positional && (arg == "-m" || arg == "--manifest") {
            manifest = Some(PathBuf::from(
                args.next()
                    .ok_or_else(|| "manifest path required".to_string())?,
            ));
            continue;
        }
        if !positional && arg == "--query" {
            if initial.is_some() {
                return Err("--query may only be specified once".into());
            }
            initial = Some(
                args.next()
                    .ok_or_else(|| "--query requires text".to_string())?,
            );
            continue;
        }
        if !positional && arg == "--no-color" {
            if !chat {
                return Err("--no-color is only available for chat".into());
            }
            no_color = true;
            continue;
        }
        if chat && !positional && arg == "--resume" {
            if resume.is_some() {
                return Err("--resume may only be specified once".into());
            }
            resume = Some(crate::trace::TraceId::try_from(
                args.next().ok_or_else(|| "trace id required".to_string())?,
            )?);
            continue;
        }
        if chat && !positional && arg == "--text" {
            text = true;
            continue;
        }
        query.push(arg);
    }
    if chat {
        if json || script || query.len() > usize::from(manifest.is_none()) {
            return Err(
                "usage: uzda chat [MANIFEST] [--resume TRACE_ID] [--text] [--no-color]".into(),
            );
        }
        return Ok(Command::Chat {
            manifest: manifest.or_else(|| query.pop().map(PathBuf::from)),
            resume,
            initial,
            no_color,
            text,
            loop_recovery,
        });
    }
    if let Some(initial) = initial {
        if manifest.is_none() && query.len() == 1 {
            manifest = query.pop().map(PathBuf::from);
        }
        if !query.is_empty() {
            return Err("usage: uzda run [MANIFEST] --query TEXT".into());
        }
        if initial.trim().is_empty() {
            return Err("--query must not be empty".into());
        }
        query.push(initial);
    } else if manifest.is_none()
        && query
            .first()
            .is_some_and(|s| s.ends_with(".yaml") || s.ends_with(".yml") || s.contains('/'))
    {
        manifest = Some(PathBuf::from(query.remove(0)));
    }
    Ok(Command::Run {
        manifest,
        query,
        json,
        verbose,
        quiet,
        script,
        loop_recovery,
    })
}

#[cfg(test)]
#[test]
fn chat_and_run_parse_as_separate_commands() -> Result<(), String> {
    let parse = |args: &[&str]| parse_args(args.iter().map(|arg| (*arg).to_owned()));
    assert!(matches!(
        parse(&["chat", "--no-color", "-m", "examples/chat/harness.yaml"]),
        Ok(Command::Chat { manifest: Some(path), no_color: true, loop_recovery: true, .. })
            if path == std::path::Path::new("examples/chat/harness.yaml")
    ));
    assert!(matches!(
        parse(&["run"]),
        Ok(Command::Run { query, loop_recovery: true, .. }) if query.is_empty()
    ));
    assert!(
        matches!(parse(&["run", "--json", "-"])?, Command::Run { query, json: true, .. } if query == ["-"])
    );
    assert!(matches!(
        parse(&["chat", "examples/chat/harness.yaml", "--query", "Hello"] )?,
        Command::Chat { manifest: Some(path), initial: Some(query), .. }
            if path == std::path::Path::new("examples/chat/harness.yaml") && query == "Hello"
    ));
    assert!(matches!(
        parse(&["run", "examples/chat/harness.yaml", "--query", "Hello"] )?,
        Command::Run { manifest: Some(path), query, .. }
            if path == std::path::Path::new("examples/chat/harness.yaml") && query == ["Hello"]
    ));
    assert!(matches!(
        parse(&["run", "--script", "examples/chat/harness.yaml"]),
        Ok(Command::Run { manifest: Some(path), script: true, .. })
            if path == std::path::Path::new("examples/chat/harness.yaml")
    ));
    assert!(matches!(
        parse(&["chat", "--loop-recovery", "examples/chat/harness.yaml"]),
        Ok(Command::Chat { manifest: Some(path), loop_recovery: true, .. })
            if path == std::path::Path::new("examples/chat/harness.yaml")
    ));
    assert!(matches!(
        parse(&["run", "--loop-recovery", "examples/chat/harness.yaml"]),
        Ok(Command::Run { manifest: Some(path), loop_recovery: true, .. })
            if path == std::path::Path::new("examples/chat/harness.yaml")
    ));
    assert!(matches!(
        parse(&["chat", "--loop-recovery", "examples/chat/harness.yaml"]),
        Ok(Command::Chat {
            loop_recovery: true,
            ..
        })
    ));
    assert!(matches!(
        parse(&["chat", "--no-loop-recovery", "examples/chat/harness.yaml"]),
        Ok(Command::Chat {
            loop_recovery: false,
            ..
        })
    ));
    assert!(matches!(
        parse(&["run", "--no-loop-recovery", "examples/chat/harness.yaml"]),
        Ok(Command::Run {
            loop_recovery: false,
            ..
        })
    ));
    assert!(matches!(
        parse(&["mcp", "--stdio", "examples"]),
        Ok(Command::Mcp { transport: McpTransport::Stdio, path, addr: None }) if path == std::path::Path::new("examples")
    ));
    assert!(matches!(
        parse(&["mcp", "--streamable-http", "--addr", "127.0.0.1:9000", "examples"]),
        Ok(Command::Mcp { transport: McpTransport::StreamableHttp, path, addr: Some(addr) }) if path == std::path::Path::new("examples") && addr == "127.0.0.1:9000"
    ));
    assert!(matches!(
        parse(&["mcp", "--http-json-rpc", "examples"]),
        Ok(Command::Mcp { transport: McpTransport::HttpJsonRpc, path, addr: None }) if path == std::path::Path::new("examples")
    ));
    assert!(matches!(
        parse(&["mcp", "--http-sse", "examples"]),
        Ok(Command::Mcp { transport: McpTransport::HttpSse, path, addr: None }) if path == std::path::Path::new("examples")
    ));
    assert!(parse(&["mcp", "examples"]).is_err());
    assert!(parse(&["mcp", "--stdio", "--streamable-http", "examples"]).is_err());
    assert!(parse(&["mcp", "--stdio", "--addr", "127.0.0.1:9000", "examples"]).is_err());
    assert!(parse(&["serve", "--mcp", "examples"]).is_err());
    assert!(matches!(
        parse(&["serve", "--passthrough", "examples"]),
        Ok(Command::Serve { mode: ServeMode::Passthrough, path }) if path == std::path::Path::new("examples")
    ));
    assert!(parse(&["serve", "--passthrough", "--passthrough", "examples"]).is_err());
    assert!(matches!(parse(&["--version"]), Ok(Command::Version)));
    assert!(matches!(parse(&["-V"]), Ok(Command::Version)));
    assert!(parse(&["chat", "--json"]).is_err());
    assert!(parse(&["run", "--no-color"]).is_err());
    Ok(())
}

pub fn help() -> String {
    "Usage:\n  uzda --version\n  uzda run [MANIFEST] [--query TEXT]\n  uzda chat [MANIFEST] [--query TEXT] [--resume TRACE_ID] [--text] [--no-color] [--loop-recovery|--no-loop-recovery]\n  uzda validate [MANIFEST]\n  uzda serve [--passthrough] MANIFEST|HARNESS_DIR\n  uzda mcp (--stdio|--streamable-http|--http-sse|--http-json-rpc) [--addr ADDR] MANIFEST|HARNESS_DIR\n\nMCP transports:\n  --stdio             Run newline-delimited JSON-RPC over stdin/stdout\n  --streamable-http   Serve MCP Streamable HTTP at POST /mcp\n  --http-sse          Serve legacy MCP HTTP+SSE at GET /sse and POST /message\n  --http-json-rpc     Serve stateless JSON-RPC over HTTP at POST /mcp\n  --addr ADDR         HTTP bind address (default 127.0.0.1:8080)\n\nServe modes:\n  --passthrough  Proxy OpenAI Chat Completions at /v1/chat/completions\n\nRun reads stdin when --query is omitted with piped input, or set to '-'.\nRun options:\n  -q, --quiet    Hide tool output; keep fatal errors\n  -v, --verbose  Also show stage, call and result events\n  -j, --json     Write the run summary as JSON\n      --script   Read a JSON array of user turns from stdin and keep one session alive\n      --loop-recovery Enable bounded loop recovery (default)\n      --no-loop-recovery Disable automatic loop recovery\nChat options:\n  --no-color     Disable chat colors and Markdown styling\n  --text         Render the reply as plain text\n  --resume ID    Continue an existing trace\n      --loop-recovery Enable bounded loop recovery (default)\n      --no-loop-recovery Disable automatic loop recovery\n\nHTTP dump: GET /dump/{trace_id}?at=N\nChat dump: !dump [PATH]\n".to_string()
}

pub async fn terminal_turn(
    session: crate::session::Session,
    verbose: bool,
    quiet: bool,
    text: Option<crate::session::TextStream>,
) -> Result<(crate::session::RunResult, crate::trace::Trace), tokio::task::JoinError> {
    let (tx, rx) = tokio::sync::mpsc::channel(crate::budget::LIVE_QUEUE);
    let session = session.with_terminal(crate::session::Terminal {
        tools: Some(tx),
        verbose: verbose && !quiet,
        text,
        transcript: None,
    });
    let (turn, rendered) = tokio::join!(session.run_with_trace(), render_tools(rx, quiet));
    rendered?;
    Ok(turn)
}

pub fn use_color(no_color: bool) -> bool {
    !no_color
        && env::var_os("NO_COLOR").is_none()
        && env::var_os("TERM").as_deref() != Some(std::ffi::OsStr::new("dumb"))
}

#[cfg(unix)]
pub mod chat {
    use crate::budget::{LIVE_QUEUE, MAX_QUERY};
    use crate::session::{End, RequestSnapshot, Rig, Session, Terminal, Transcript};
    use crate::trace::{Entry, Palette, Trace};
    use std::collections::VecDeque;
    use std::io::{self, Read, Write};
    use std::process::{Command, Stdio};
    use std::sync::{Arc, Mutex};
    use tokio::signal::unix::{SignalKind, signal};
    use tokio::sync::mpsc;

    const HELP: &str = "Alt+Enter inserts a newline · Enter submits the draft\nDuring a reply: Enter queues, a second Enter makes it next and requests a stop\nLeft/Right moves · Ctrl+Left/Right jumps by word\nShift extends selection · Home/End moves to either end · Up/Down recalls input\nCtrl+A selects all · Alt+C copies · Ctrl+X cuts · Ctrl+Y pastes · Ctrl+U clears\nCtrl+G cancels the turn · Ctrl+C exits at the prompt\n!include PATH sends a file as text (relative to the manifest)\n!dump PATH writes the most recent model request to a new file\n/new starts over · /trace shows the ID · /help shows these keys\n";

    const CHUNK: usize = 256;

    fn stty(args: &[&str]) -> io::Result<String> {
        let output = Command::new("stty")
            .args(args)
            .stdin(Stdio::inherit())
            .output()?;
        if !output.status.success() {
            return Err(io::Error::other(format!(
                "stty: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }
        String::from_utf8(output.stdout).map_err(io::Error::other)
    }

    struct Tty(String);

    impl Tty {
        fn enter() -> io::Result<Self> {
            let tty = Self(stty(&["-g"])?.trim().to_owned());
            stty(&[
                "-icanon", "-echo", "-ixon", "icrnl", "isig", "opost", "onlcr", "min", "1", "time",
                "0",
            ])?;
            Ok(tty)
        }
    }

    impl Drop for Tty {
        fn drop(&mut self) {
            let _ = stty(&[&self.0]);
        }
    }

    struct BracketedPaste;

    impl BracketedPaste {
        fn enable() -> io::Result<Self> {
            let guard = Self;
            crate::write_output(io::stderr().lock(), b"\x1b[?2004h")?;
            Ok(guard)
        }
    }

    impl Drop for BracketedPaste {
        fn drop(&mut self) {
            let _ = crate::write_output(io::stderr().lock(), b"\x1b[?2004l");
        }
    }

    #[derive(Clone, Copy)]
    struct Size {
        rows: usize,
        columns: usize,
    }

    impl Size {
        fn read() -> Self {
            let size = stty(&["size"]).unwrap_or_default();
            let mut dimensions = size
                .split_whitespace()
                .map_while(|n| n.parse::<usize>().ok());
            Self {
                rows: dimensions.next().filter(|&n| n != 0).unwrap_or(24),
                columns: dimensions.next().filter(|&n| n != 0).unwrap_or(80),
            }
        }

        fn position(self, label: &str, text: &str) -> (usize, usize) {
            let mut row = 0;
            let mut col = 0;
            for c in label.chars().chain(text.chars()) {
                if c == '\n' {
                    row += 1;
                    col = 0;
                    continue;
                }
                let width = cells(c).min(self.columns);
                if width != 0 && col + width > self.columns {
                    row += 1;
                    col = 0;
                }
                col += width;
            }
            (row, col.min(self.columns - 1))
        }
    }

    const INPUT_HISTORY: usize = 64;

    #[derive(Default)]
    struct Draft {
        text: String,
        cursor: usize,
        anchor: Option<usize>,

        history: std::collections::VecDeque<String>,
        recall: Option<(usize, String)>,
        clipboard: String,
    }

    impl Draft {
        fn selection(&self) -> Option<std::ops::Range<usize>> {
            let a = self.anchor.filter(|&a| a != self.cursor)?;
            Some(a.min(self.cursor)..a.max(self.cursor))
        }

        fn replace(&mut self, range: std::ops::Range<usize>, text: &str) {
            if self.text.len() - range.len() + text.len() <= MAX_QUERY {
                self.cursor = range.start + text.len();
                self.text.replace_range(range, text);
                self.anchor = None;
            }
        }

        fn insert(&mut self, text: &str) {
            let range = self.selection().unwrap_or(self.cursor..self.cursor);
            self.replace(range, text);
        }

        fn boundary(&self, right: bool, word: bool) -> usize {
            fn word_char(c: char) -> bool {
                c.is_alphanumeric() || c == '_'
            }
            if right {
                let mut chars = self.text[self.cursor..].chars().peekable();
                let mut pos = self.cursor;
                for c in chars.by_ref().take(if word { 0 } else { 1 }) {
                    pos += c.len_utf8();
                }
                if word {
                    for class in [false, true] {
                        while let Some(&c) = chars.peek().filter(|&&c| word_char(c) == class) {
                            pos += c.len_utf8();
                            chars.next();
                        }
                    }
                }
                pos
            } else {
                let mut chars = self.text[..self.cursor].char_indices().rev().peekable();
                if !word {
                    return chars.next().map_or(self.cursor, |(i, _)| i);
                }
                let mut pos = self.cursor;
                for class in [false, true] {
                    while let Some(&(i, _)) = chars.peek().filter(|&&(_, c)| word_char(c) == class)
                    {
                        pos = i;
                        chars.next();
                    }
                }
                pos
            }
        }

        fn move_to(&mut self, pos: usize, extend: bool) {
            if extend {
                self.anchor.get_or_insert(self.cursor);
            } else {
                self.anchor = None;
            }
            self.cursor = pos;
        }

        fn step(&mut self, right: bool, word: bool, extend: bool) {
            let pos = match self.selection().filter(|_| !extend && !word) {
                Some(range) if right => range.end,
                Some(range) => range.start,
                None => self.boundary(right, word),
            };
            self.move_to(pos, extend);
        }

        fn delete(&mut self, right: bool, word: bool) {
            let range = self.selection().unwrap_or_else(|| {
                let end = self.boundary(right, word);
                end.min(self.cursor)..end.max(self.cursor)
            });
            self.replace(range, "");
        }

        fn recall(&mut self, older: bool) {
            let len = self.history.len();
            let position = self.recall.as_ref().map_or(len, |(i, _)| *i);
            let next = if older {
                position.saturating_sub(1)
            } else {
                (position + 1).min(len)
            };
            if position == next {
                return;
            }
            if let Some(line) = self.history.get(next) {
                let original = self
                    .recall
                    .take()
                    .map_or_else(|| std::mem::take(&mut self.text), |(_, text)| text);
                self.recall = Some((next, original));
                self.text.clone_from(line);
            } else if let Some((_, original)) = self.recall.take() {
                self.text = original;
            }
            self.cursor = self.text.len();
            self.anchor = None;
        }

        fn take(&mut self) -> String {
            self.cursor = 0;
            self.anchor = None;
            self.recall = None;
            let text = std::mem::take(&mut self.text);
            if !text.trim().is_empty() && self.history.back() != Some(&text) {
                if self.history.len() == INPUT_HISTORY {
                    self.history.pop_front();
                }
                self.history.push_back(text.clone());
            }
            text
        }
    }

    // Approximate the terminal's cell count without a terminal dependency.
    fn cells(c: char) -> usize {
        match c {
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

    #[derive(Default)]
    struct Decoder {
        utf8: [u8; 4],
        len: usize,
        escape: Vec<u8>,
        paste: bool,
    }

    impl Draft {
        fn copy_selection(&mut self) -> Option<String> {
            let text = self.text[self.selection()?].to_owned();
            self.clipboard.clone_from(&text);
            Some(text)
        }
    }

    impl Decoder {
        fn sequence(&mut self, draft: &mut Draft) {
            let seq = self.escape.get(2..).unwrap_or_default();
            let Some((&end, args)) = seq.split_last() else {
                return;
            };
            if end == b'~' && args == b"200" {
                self.paste = true;
                return;
            }
            if end == b'~' && args == b"201" {
                self.paste = false;
                return;
            }
            if self.paste {
                return;
            }
            if matches!(
                (end, args),
                (b'u', b"13;3" | b"13;3:1") | (b'~', b"27;3;13")
            ) {
                draft.insert("\n");
                return;
            }
            let (code, mods) = args
                .iter()
                .position(|&b| b == b';')
                .map_or((args, &b"1"[..]), |i| (&args[..i], &args[i + 1..]));
            let bits = match mods {
                [n @ b'1'..=b'8'] => n - b'1',
                _ => return,
            };
            let shift = bits & 1 != 0;
            let word = bits & 6 != 0;
            match (end, code) {
                (b'D' | b'C', _) => draft.step(end == b'C', word, shift),
                (b'H', _) | (b'~', b"1" | b"7") => draft.move_to(0, shift),
                (b'F', _) | (b'~', b"4" | b"8") => draft.move_to(draft.text.len(), shift),
                (b'~', b"3") => draft.delete(true, word),
                (b'A' | b'B', _) if bits == 0 => draft.recall(end == b'A'),
                _ => {}
            }
        }

        fn feed(&mut self, draft: &mut Draft, byte: u8) -> Key {
            if byte == 27 {
                self.escape.clear();
                self.escape.push(byte);
                self.len = 0;
                return Key::None;
            }
            if !self.escape.is_empty() {
                self.escape.push(byte);
                if self.escape.len() == 2 {
                    if matches!(byte, b'[' | b'O') {
                        return Key::None;
                    }
                    self.escape.clear();
                    if !self.paste {
                        match byte {
                            b'\r' | b'\n' => draft.insert("\n"),
                            b'b' | b'f' => draft.step(byte == b'f', true, false),
                            b'c' => {
                                if let Some(text) = draft.copy_selection() {
                                    return Key::Copy(text);
                                }
                            }
                            127 => draft.delete(false, true),
                            _ => {}
                        }
                    }
                    return Key::Edit;
                }
                if (0x40..=0x7e).contains(&byte) {
                    self.sequence(draft);
                    self.escape.clear();
                    return Key::Edit;
                }
                if !(0x20..=0x3f).contains(&byte) || self.escape.len() >= 32 {
                    self.escape.clear();
                } else {
                    return Key::None;
                }
            }
            if byte.is_ascii_control() {
                self.len = 0;
                if self.paste {
                    if matches!(byte, b'\r' | b'\n' | b'\t') {
                        draft.insert(" ");
                        return Key::Edit;
                    }
                    return Key::None;
                }
                match byte {
                    b'\r' | b'\n' => return Key::Submit,
                    7 => return Key::Cancel,
                    4 if draft.text.is_empty() => return Key::Eof,
                    1 => {
                        draft.anchor = Some(0);
                        draft.cursor = draft.text.len();
                    }
                    5 => draft.move_to(draft.text.len(), false),
                    2 | 6 => draft.step(byte == 6, false, false),
                    8 | 127 => draft.delete(false, false),
                    4 => draft.delete(true, false),
                    23 => draft.delete(false, true),
                    21 => draft.replace(0..draft.text.len(), ""),
                    11 => draft.replace(draft.cursor..draft.text.len(), ""),
                    24 => {
                        if let Some(range) = draft.selection() {
                            let text = draft.text[range.clone()].to_owned();
                            draft.clipboard.clone_from(&text);
                            draft.replace(range, "");
                            return Key::Cut(text);
                        }
                    }
                    25 => {
                        if !draft.clipboard.is_empty() {
                            let text = std::mem::take(&mut draft.clipboard);
                            draft.insert(&text);
                            draft.clipboard = text;
                        }
                    }
                    _ => return Key::None,
                }
                return Key::Edit;
            }
            if self.len > 0 && !(0x80..=0xbf).contains(&byte) {
                self.len = 0;
            }
            self.utf8[self.len] = byte;
            self.len += 1;
            match std::str::from_utf8(&self.utf8[..self.len]) {
                Ok(text) => {
                    self.len = 0;
                    if !text
                        .chars()
                        .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
                    {
                        draft.insert(text);
                        return Key::Edit;
                    }
                }
                Err(e) if e.error_len().is_none() && self.len < self.utf8.len() => {}
                Err(_) => self.len = 0,
            }
            Key::None
        }
    }

    #[derive(Default)]
    struct LiveReply {
        waiting: bool,
        open: bool,
        star: bool,
        span: Option<&'static str>,
        fence: usize,
        prefix: Option<(usize, bool)>,
        column: usize,
        rendered: String,
        reasoning: bool,
        colored: bool,
    }

    impl LiveReply {
        fn set_reasoning(&mut self, reasoning: bool) {
            self.reasoning = reasoning;
        }

        fn base_style(&self) -> &'static str {
            if self.reasoning { "95" } else { "97" }
        }

        fn begin(&mut self, palette: Palette, out: &mut Vec<u8>) -> io::Result<()> {
            if !self.waiting && !self.open {
                palette.label("  model:", "1;32", &mut *out)?;
                self.waiting = true;
                self.column = "  model:".len();
            }
            Ok(())
        }

        fn append(
            &mut self,
            mut text: &str,
            palette: Palette,
            columns: usize,
            yaml: bool,
            out: &mut Vec<u8>,
        ) -> io::Result<()> {
            if text.is_empty() {
                return Ok(());
            }
            if !self.open {
                if std::mem::take(&mut self.waiting) {
                    out.write_all(b"\r\x1b[K")?;
                }
                self.open = true;
                self.prefix = Some((0, false));
                self.column = 0;
                if yaml && text.starts_with('\n') {
                    out.push(b'\n');
                    text = &text[1..];
                }
                if !yaml {
                    let (label, style) = if self.reasoning {
                        ("reasoning:", "1;35")
                    } else {
                        ("- model:", "1;32")
                    };
                    palette.label(label, style, &mut *out)?;
                    out.push(b'\n');
                } else if let Some((header, rest)) = text.split_once('\n')
                    && let Some((label, style, suffix, reasoning)) = header
                        .strip_prefix("- model:")
                        .map(|suffix| ("- model:", "1;32", suffix, false))
                        .or_else(|| {
                            header
                                .strip_prefix("- reasoning:")
                                .map(|suffix| ("- reasoning:", "1;35", suffix, true))
                        })
                {
                    self.reasoning = reasoning;
                    palette.label(label, style, &mut *out)?;
                    out.write_all(suffix.as_bytes())?;
                    out.push(b'\n');
                    text = rest;
                }
            }
            let color = palette.0 && !self.reasoning;
            self.colored = color;
            if color {
                let style = match self.span {
                    Some("**") => "97;1",
                    Some("*") => "97;3",
                    Some("`") => "33",
                    _ => self.base_style(),
                };
                write!(out, "\x1b[{style}m")?;
            }
            let start = out.len();
            let mut from = 0;
            for (i, c) in text
                .char_indices()
                .filter(|(_, c)| crate::yaml::block_control(*c))
            {
                self.markdown(&text[from..i], Palette(color), out)?;
                self.flush_star(Palette(color), out)?;
                write!(out, "\\u{:04x}", c as u32)?;
                from = i + c.len_utf8();
            }
            self.markdown(&text[from..], Palette(color), out)?;

            let rendered = std::str::from_utf8(&out[start..]).map_err(io::Error::other)?;
            let mut chars = rendered.split('\x1b').enumerate().flat_map(|(i, part)| {
                if i == 0 {
                    part
                } else {
                    part.split_once('m').map_or("", |(_, text)| text)
                }
                .chars()
            });
            // Cursor positioning cancels the terminal's pending wrap at the right edge.
            let first = chars.next();
            let wrap = self.column == columns && first.is_some_and(|c| c != '\n');
            if wrap {
                self.column = 0;
            }
            for c in first.into_iter().chain(chars) {
                if c == '\n' {
                    self.column = 0;
                } else if c == '\t' {
                    self.column = (self.column / 8 * 8 + 8).min(columns - 1);
                } else {
                    let width = cells(c).min(columns);
                    if width != 0 && self.column + width > columns {
                        self.column = 0;
                    }
                    self.column += width;
                }
            }
            if wrap {
                out.splice(start..start, *b"\x1b[E");
            }

            if color {
                out.extend_from_slice(b"\x1b[0m");
            }
            Ok(())
        }

        fn markdown(&mut self, body: &str, palette: Palette, out: &mut Vec<u8>) -> io::Result<()> {
            for line in body.split_inclusive('\n') {
                let mut rest = line.strip_suffix('\n').unwrap_or(line);
                if let Some((mut ticks, padding)) = self.prefix {
                    let original = rest;
                    if ticks == 0 {
                        rest = rest.trim_start_matches([' ', '\t']);
                    }
                    if !padding {
                        let count = rest.bytes().take_while(|&b| b == b'`').count();
                        ticks += count;
                        rest = &rest[count..];
                    }
                    out.write_all(&original.as_bytes()[..original.len() - rest.len()])?;
                    if rest.is_empty() || (self.fence != 0 && rest.trim().is_empty()) {
                        self.prefix = Some((ticks, padding || !rest.is_empty()));
                    } else {
                        self.prefix = None;
                        if self.fence == 0 && ticks >= 3 {
                            self.fence = ticks;
                        } else if self.fence == 0 && ticks == 1 {
                            self.span = Some("`");
                            if palette.0 {
                                out.write_all(b"\x1b[0;33m")?;
                            }
                        }
                    }
                }
                if self.fence == 0 {
                    self.inline(rest, palette, out)?;
                } else {
                    out.write_all(rest.as_bytes())?;
                }
                if line.ends_with('\n') {
                    if let Some((ticks, _)) = self.prefix
                        && ticks >= 3
                        && ticks >= self.fence
                    {
                        self.fence = if self.fence == 0 { ticks } else { 0 };
                    }
                    self.flush_star(palette, out)?;
                    if self.span.take().is_some() && palette.0 {
                        write!(out, "\x1b[0;{}m", self.base_style())?;
                    }
                    self.prefix = Some((0, false));
                    out.push(b'\n');
                }
            }
            Ok(())
        }

        fn inline(&mut self, body: &str, palette: Palette, out: &mut Vec<u8>) -> io::Result<()> {
            let mut start = 0;
            for (i, mark) in body.match_indices(['*', '`']) {
                if i != start {
                    self.flush_star(palette, out)?;
                    out.write_all(&body.as_bytes()[start..i])?;
                }
                if mark == "*" && self.span != Some("`") {
                    if std::mem::take(&mut self.star) {
                        let style = if self.reasoning { "95;1" } else { "97;1" };
                        self.delimiter("**", style, palette, out)?;
                    } else {
                        self.star = true;
                    }
                } else if mark == "`" {
                    self.flush_star(palette, out)?;
                    self.delimiter("`", "33", palette, out)?;
                } else {
                    out.write_all(b"*")?;
                }
                start = i + 1;
            }
            if start < body.len() {
                self.flush_star(palette, out)?;
                out.write_all(&body.as_bytes()[start..])?;
            }
            Ok(())
        }

        fn delimiter(
            &mut self,
            marker: &'static str,
            style: &str,
            palette: Palette,
            out: &mut Vec<u8>,
        ) -> io::Result<()> {
            if self.span == Some(marker) {
                out.write_all(marker.as_bytes())?;
                if palette.0 {
                    write!(out, "\x1b[0;{}m", self.base_style())?;
                }
                self.span = None;
            } else if self.span.is_none() {
                if palette.0 {
                    write!(out, "\x1b[0;{style}m")?;
                }
                out.write_all(marker.as_bytes())?;
                self.span = Some(marker);
            } else {
                out.write_all(marker.as_bytes())?;
            }
            Ok(())
        }

        fn flush_star(&mut self, palette: Palette, out: &mut Vec<u8>) -> io::Result<()> {
            if std::mem::take(&mut self.star) {
                let style = if self.reasoning { "95;3" } else { "97;3" };
                self.delimiter("*", style, palette, out)?;
            }
            Ok(())
        }

        fn finish(&mut self, yaml: bool, out: &mut Vec<u8>) -> io::Result<()> {
            if std::mem::take(&mut self.waiting) {
                out.write_all(b"\r\x1b[K")?;
                self.column = 0;
            }
            if std::mem::take(&mut self.open) {
                if self.star {
                    self.flush_star(Palette(self.colored), out)?;
                    self.column = self.column.max(1);
                }
                if self.span.take().is_some() && self.colored {
                    out.write_all(b"\x1b[0m")?;
                }
                self.fence = 0;
                if std::mem::take(&mut self.column) != 0 && !yaml {
                    out.write_all(b"\n")?;
                }
            }

            Ok(())
        }
    }

    struct Screen {
        palette: Palette,
        size: Size,
        draft: Draft,
        queue: Queue,
        yaml: bool,
        live_terminal: bool,
        status: String,
        separator_displayed: bool,
        reply: LiveReply,
        prompt_row: Option<usize>,
        frame: Vec<u8>,
    }

    impl Screen {
        fn new(color: bool, size: Size) -> Self {
            Self {
                palette: Palette(color),
                size,
                draft: Draft::default(),
                queue: Queue::default(),
                yaml: true,
                live_terminal: false,
                status: String::new(),
                separator_displayed: false,
                reply: LiveReply::default(),
                prompt_row: None,
                frame: Vec::new(),
            }
        }

        fn erase_prompt(&mut self) -> io::Result<()> {
            if let Some(row) = self.prompt_row.take() {
                if row != 0 {
                    write!(self.frame, "\x1b[{row}A")?;
                }
                self.frame.write_all(b"\r\x1b[J")?;
            }
            Ok(())
        }

        const USER: &str = "user: ";

        fn pending_rows(&self, draft_rows: usize) -> usize {
            if self.size.columns <= Self::USER.len() {
                return 0;
            }
            self.queue.messages.len().min(
                self.size
                    .rows
                    .saturating_sub(draft_rows.saturating_add(2 + self.status_rows())),
            )
        }

        fn status_rows(&self) -> usize {
            usize::from(!self.status.is_empty() && self.size.rows > 2 && self.size.columns > 1)
        }

        fn prompt(&mut self) -> io::Result<()> {
            let status_rows = self.status_rows();
            if status_rows != 0 {
                let (status, clipped) = preview_line(&self.status, self.size.columns - 1);
                self.palette.label(status, "2", &mut self.frame)?;
                if clipped {
                    self.frame.extend_from_slice("…".as_bytes());
                }
                self.frame.push(b'\n');
            }
            let draft = &self.draft;
            let (row, column) = self.size.position(Self::USER, &draft.text[..draft.cursor]);
            let (end_row, _) = self.size.position(Self::USER, &draft.text);
            let pending = self.pending_rows(end_row);
            let hidden = self.queue.messages.len() > pending;
            // Leave room for the reply and caret even when the queue is full.
            let shown = pending - usize::from(hidden && pending > 1);
            for message in self.queue.messages.iter().take(shown) {
                let bold = self.palette.0 && message.next;
                if bold {
                    self.frame.extend_from_slice(b"\x1b[1m");
                }
                self.frame.extend_from_slice(Self::USER.as_bytes());
                let width = self.size.columns.saturating_sub(Self::USER.len());
                let (preview, clipped) = preview_line(&message.text, width);
                self.frame.extend_from_slice(preview.as_bytes());
                if clipped && width != 0 {
                    self.frame.extend_from_slice("…".as_bytes());
                }
                if bold {
                    self.frame.extend_from_slice(b"\x1b[0m");
                }
                self.frame.push(b'\n');
            }
            if shown < pending {
                writeln!(self.frame, "… +{}", self.queue.messages.len() - shown)?;
            }
            let selection = draft.selection().unwrap_or(0..0);
            self.palette.label(Self::USER, "36", &mut self.frame)?;
            self.palette
                .label(&draft.text[..selection.start], "97", &mut self.frame)?;
            if !selection.is_empty() {
                let style = if self.palette.0 { "7;97" } else { "7" };
                write!(
                    self.frame,
                    "\x1b[{style}m{}\x1b[0m",
                    &draft.text[selection.clone()]
                )?;
            }
            self.palette
                .label(&draft.text[selection.end..], "97", &mut self.frame)?;

            // The terminal wraps the draft. Width is only needed to return to the caret.
            if draft.cursor != draft.text.len() {
                let up = (end_row - row).min(self.size.rows.saturating_sub(1));
                if up != 0 {
                    write!(self.frame, "\x1b[{up}A")?;
                }
                write!(self.frame, "\x1b[{}G", column + 1)?;
            }
            self.prompt_row = Some(
                (status_rows + pending + end_row)
                    .min(self.size.rows.saturating_sub(1))
                    .saturating_sub((end_row - row).min(self.size.rows.saturating_sub(1))),
            );
            Ok(())
        }

        fn flush(&self, mut out: impl Write) -> io::Result<()> {
            if self.frame.is_empty() {
                return Ok(());
            }
            out.write_all(&self.frame)?;
            out.flush()
        }

        fn update(&mut self, event: Transcript<'_>, out: impl Write) -> io::Result<()> {
            self.frame.clear();
            if self.live_terminal {
                self.update_live(event)?;
                return self.flush(out);
            }
            match event {
                Transcript::Begin
                | Transcript::Waiting
                | Transcript::ToolPending
                | Transcript::ReasoningEnd => {
                    return Ok(());
                }
                Transcript::ReasoningChunk { yaml, .. } => {
                    self.reply.rendered.push_str(yaml);
                }
                Transcript::ModelChunk { yaml, .. } => {
                    self.reply.rendered.push_str(yaml);
                }
                Transcript::Reset => {
                    self.erase_prompt()?;
                    self.prompt()?;
                }
                Transcript::Discard => {
                    self.reply = LiveReply::default();
                    self.erase_prompt()?;
                    self.prompt()?;
                }
                Transcript::Commit => {
                    if !self.reply.rendered.is_empty() {
                        self.frame.extend_from_slice(self.reply.rendered.as_bytes());
                        self.reply.rendered.clear();
                    }
                }
                Transcript::Tools(lines) => self.frame.extend_from_slice(lines.as_bytes()),
                Transcript::Record(_, line) => self.frame.extend_from_slice(line.as_bytes()),
            }
            self.flush(out)
        }

        fn update_live(&mut self, event: Transcript<'_>) -> io::Result<()> {
            match event {
                Transcript::Begin if self.reply.waiting || self.reply.open => {
                    return Ok(());
                }

                Transcript::Reset
                    if !self.reply.waiting
                        && (self.yaml || !self.reply.open)
                        && self.status.is_empty()
                        && self.prompt_row.is_some() =>
                {
                    return Ok(());
                }

                _ => {}
            }
            let prompt_below_reply = self.prompt_row.is_some() && self.reply.column != 0;
            self.erase_prompt()?;
            if prompt_below_reply {
                write!(
                    self.frame,
                    "\x1b[A\x1b[{}G",
                    self.reply.column.saturating_add(1).min(self.size.columns)
                )?;
            }
            self.status.clear();
            match event {
                Transcript::Begin => {
                    self.reply.begin(self.palette, &mut self.frame)?;
                }
                Transcript::Waiting => {}
                Transcript::ReasoningEnd => {
                    self.reply.finish(self.yaml, &mut self.frame)?;
                    let rendered = std::mem::take(&mut self.reply.rendered);
                    self.reply = LiveReply {
                        rendered,
                        ..LiveReply::default()
                    };
                }
                Transcript::ReasoningChunk { yaml, text } => {
                    if self.reply.waiting {
                        self.reply.finish(self.yaml, &mut self.frame)?;
                    }
                    self.reply.set_reasoning(true);
                    let rendered = if self.yaml { yaml } else { text };
                    self.reply.rendered.push_str(rendered);
                    if self.live_terminal {
                        self.reply.append(
                            rendered,
                            self.palette,
                            self.size.columns,
                            self.yaml,
                            &mut self.frame,
                        )?;
                    }
                }
                Transcript::ToolPending => {
                    if !self.yaml || self.reply.waiting {
                        self.reply.finish(self.yaml, &mut self.frame)?;
                    }
                }
                Transcript::ModelChunk { yaml, text } => {
                    self.reply.set_reasoning(false);
                    let rendered = if self.yaml { yaml } else { text };
                    self.reply
                        .rendered
                        .push_str(if self.yaml { rendered } else { text });
                    if self.live_terminal {
                        self.reply.append(
                            rendered,
                            self.palette,
                            self.size.columns,
                            self.yaml,
                            &mut self.frame,
                        )?;
                    }
                }
                Transcript::Reset => {
                    if !self.yaml || self.reply.waiting {
                        self.reply.finish(self.yaml, &mut self.frame)?;
                    }
                }
                Transcript::Commit => {
                    if !self.live_terminal && !self.reply.rendered.is_empty() {
                        let mut stdout = io::stdout().lock();
                        stdout.write_all(self.reply.rendered.as_bytes())?;
                        stdout.flush()?;
                    }
                    self.reply.rendered.clear();
                }
                Transcript::Record(Entry::Model(_), _) => {
                    if !self.live_terminal && !self.reply.rendered.is_empty() {
                        let mut stdout = io::stdout().lock();
                        stdout.write_all(self.reply.rendered.as_bytes())?;
                        stdout.flush()?;
                    }
                    self.reply.rendered.clear();
                }
                Transcript::Discard => {
                    if self.reply.open {
                        let rendered = self.reply.rendered.clone();
                        let rows = crate::session::display_rows(&rendered, self.size.columns);
                        for row in 0..rows {
                            self.frame.extend_from_slice(b"\r\x1b[2K");
                            if row + 1 < rows {
                                self.frame.extend_from_slice(b"\x1b[1A");
                            }
                        }
                    }
                    self.reply = LiveReply::default();
                }
                Transcript::Tools(lines) => {
                    self.reply.finish(self.yaml, &mut self.frame)?;
                    let lines = if std::mem::take(&mut self.separator_displayed) {
                        lines.strip_prefix('\n').unwrap_or(lines)
                    } else {
                        lines
                    };
                    self.palette.tools(lines, &mut self.frame)?;
                }
                Transcript::Record(entry, line) => {
                    self.reply.finish(self.yaml, &mut self.frame)?;
                    let line = if std::mem::take(&mut self.separator_displayed) {
                        line.strip_prefix('\n').unwrap_or(line)
                    } else {
                        line
                    };
                    self.palette.yaml_record(entry, line, &mut self.frame)?;
                    if matches!(entry, Entry::User(_)) {
                        self.reply.begin(self.palette, &mut self.frame)?;
                    }
                }
            }
            if self.reply.column != 0 {
                self.frame.push(b'\n');
            }
            self.prompt()
        }

        fn resize(&mut self, size: Size) -> io::Result<()> {
            self.reply.column = self.reply.column.min(size.columns);
            let previous = self.size;
            self.size = size;
            if let Some(old_row) = self.prompt_row {
                let text = &self.draft.text[..self.draft.cursor];
                let old_draft_row = previous.position(Self::USER, text).0;
                let pending = old_row.saturating_sub(old_draft_row);
                self.prompt_row = Some(
                    (pending + size.position(Self::USER, text).0).min(size.rows.saturating_sub(1)),
                );
                self.input()?;
            }
            Ok(())
        }

        fn input(&mut self) -> io::Result<()> {
            if self.prompt_row.is_none() {
                return Ok(());
            }
            self.frame.clear();
            self.erase_prompt()?;
            self.prompt()?;
            self.flush(io::stderr().lock())
        }

        fn notice(&mut self, text: &str) -> io::Result<()> {
            self.frame.clear();
            self.erase_prompt()?;
            if self.live_terminal && self.yaml && self.reply.open && !text.is_empty() {
                // The prompt already sits on a fresh line. Do not spend the
                // trace's separator a second time after an idle notice.
                self.separator_displayed = self.reply.column != 0;
                self.reply.finish(true, &mut self.frame)?;
            }
            self.frame.write_all(text.as_bytes())?;
            self.prompt()?;
            self.flush(io::stderr().lock())
        }

        fn new_conversation(&mut self) {
            self.reply = LiveReply::default();
            self.status.clear();
            self.separator_displayed = false;
        }
    }

    fn copy_to_terminal(text: &str, mut out: impl Write) -> io::Result<()> {
        let encoded = base64(text.as_bytes());
        write!(out, "\x1b]52;c;{encoded}\x07")?;
        out.flush()
    }

    fn base64(bytes: &[u8]) -> String {
        const TABLE: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
        for chunk in bytes.chunks(3) {
            let a = chunk[0] as usize;
            let b = chunk.get(1).copied().unwrap_or(0) as usize;
            let c = chunk.get(2).copied().unwrap_or(0) as usize;
            out.push(TABLE[a >> 2] as char);
            out.push(TABLE[((a & 3) << 4) | (b >> 4)] as char);
            out.push(if chunk.len() > 1 {
                TABLE[((b & 15) << 2) | (c >> 6)] as char
            } else {
                '='
            });
            out.push(if chunk.len() > 2 {
                TABLE[c & 63] as char
            } else {
                '='
            });
        }
        out
    }

    type Bytes = ([u8; CHUNK], usize);

    struct Input {
        rx: mpsc::Receiver<io::Result<Bytes>>,
        chunk: [u8; CHUNK],
        rest: std::ops::Range<usize>,
        decoder: Decoder,
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Key {
        None,
        Edit,
        Copy(String),
        Cut(String),
        Submit,
        Cancel,
        Eof,
    }

    impl Input {
        fn start() -> io::Result<Self> {
            let (tx, rx) = mpsc::channel(LIVE_QUEUE);
            std::thread::Builder::new()
                .name("chat-input".into())
                .spawn(move || {
                    let mut stdin = io::stdin().lock();
                    loop {
                        let mut chunk = [0; CHUNK];
                        let result = match stdin.read(&mut chunk) {
                            Ok(0) => break,
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                            other => other.map(|len| (chunk, len)),
                        };
                        let failed = result.is_err();
                        if tx.blocking_send(result).is_err() || failed {
                            break;
                        }
                    }
                })?;
            Ok(Self {
                rx,
                chunk: [0; CHUNK],
                rest: 0..0,
                decoder: Decoder::default(),
            })
        }

        async fn next(&mut self, screen: &Mutex<Screen>) -> io::Result<(Key, bool)> {
            if self.rest.is_empty() {
                let Some(chunk) = self.rx.recv().await else {
                    return Ok((Key::Eof, false));
                };
                let (bytes, len) = chunk?;
                self.chunk = bytes;
                self.rest = 0..len;
            }
            let mut screen = crate::lock(screen);
            let mut changed = false;
            let mut key = Key::None;
            for i in self.rest.by_ref() {
                match self.decoder.feed(&mut screen.draft, self.chunk[i]) {
                    Key::None => {}
                    Key::Edit => changed = true,
                    action => {
                        changed |= matches!(action, Key::Cut(_));
                        key = action;
                        break;
                    }
                }
            }
            if changed {
                screen.input()?;
            }
            Ok((key, changed))
        }
    }

    fn preview_line(text: &str, width: usize) -> (&str, bool) {
        let mut used = 0;
        let mut before_ellipsis = 0;
        for (i, c) in text.char_indices() {
            if c.is_control() || crate::yaml::block_control(c) || used + cells(c) > width {
                return (&text[..before_ellipsis], true);
            }
            used += cells(c);
            if used < width {
                before_ellipsis = i + c.len_utf8();
            }
        }
        (text, false)
    }

    struct Pending {
        text: String,
        next: bool,
    }

    #[derive(Default)]
    struct Queue {
        messages: VecDeque<Pending>,
        can_promote: bool,
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Enqueue {
        Unchanged,
        Queued,
        Next,
        Full,
    }

    impl Queue {
        fn reset_repeat(&mut self) {
            self.can_promote = false;
        }

        fn submit(&mut self, draft: &mut Draft) -> Enqueue {
            let can_promote = std::mem::take(&mut self.can_promote);
            if !draft.text.trim().is_empty() {
                if self.messages.len() >= crate::budget::INBOX {
                    return Enqueue::Full;
                }
                self.messages.push_back(Pending {
                    text: draft.take(),
                    next: false,
                });
                self.can_promote = true;
                return Enqueue::Queued;
            }
            if !draft.text.is_empty() {
                return Enqueue::Unchanged;
            }
            if can_promote && let Some(mut message) = self.messages.pop_back() {
                message.next = true;
                self.messages.push_front(message);
                return Enqueue::Next;
            }
            Enqueue::Unchanged
        }

        fn pop(&mut self) -> Option<String> {
            self.reset_repeat();
            self.messages.pop_front().map(|message| message.text)
        }
    }

    fn dump_command(text: &str) -> Option<&str> {
        let rest = text.trim().strip_prefix("!dump")?;
        (rest.is_empty() || rest.starts_with(char::is_whitespace)).then(|| rest.trim())
    }

    async fn dump(snapshot: &RequestSnapshot, path: &str) -> String {
        let Some(bytes) = snapshot.bytes() else {
            return "No model request yet.\n".into();
        };
        write_dump(&bytes, path).await
    }

    async fn reconstruct_request(
        harness: &crate::harness::Harness,
        entries: &[Entry],
    ) -> Result<Vec<u8>, String> {
        let stage = crate::trace::stage(entries, &harness.start, |name| {
            harness.stages.contains_key(name)
        });
        let stage = harness
            .stages
            .get(&stage)
            .ok_or_else(|| format!("unknown stage: {stage}"))?;
        let projection = crate::session::project_request(harness, stage, entries).await?;
        serde_json::to_vec(&projection.request).map_err(|error| error.to_string())
    }

    async fn write_dump(bytes: &[u8], path: &str) -> String {
        if path.is_empty() {
            return format!("{}\n", String::from_utf8_lossy(bytes));
        }
        // Do not truncate an existing trace, manifest, or unrelated file.
        let result = async {
            use tokio::io::AsyncWriteExt as _;
            let mut options = tokio::fs::OpenOptions::new();
            options.write(true).create_new(true).mode(0o600);
            let mut file = options.open(path).await?;
            file.write_all(bytes).await?;
            file.flush().await
        }
        .await;
        match result {
            Ok(()) => "Model request written.\n".into(),
            Err(error) => format!("!dump: {error}\n"),
        }
    }

    pub struct Options {
        pub color: bool,
        pub text: bool,
        pub loop_recovery: bool,
        pub trace_comment: String,
    }

    pub async fn run(
        rig: Rig,
        harness: Arc<crate::harness::Harness>,
        mut trace: Option<Trace>,
        mut initial: Option<String>,
        options: Options,
    ) -> anyhow::Result<i32> {
        let Options {
            color,
            text,
            loop_recovery,
            trace_comment,
        } = options;
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        let mut resize = signal(SignalKind::window_change())?;
        let _tty = Tty::enter()?;
        let _paste = BracketedPaste::enable()?;
        let mut input = Input::start()?;
        let mut screen = Screen::new(color, Size::read());
        screen.yaml = !text;
        screen.live_terminal = std::io::IsTerminal::is_terminal(&io::stdout());
        let screen = Arc::new(Mutex::new(screen));
        let resize_screen = || crate::lock(&screen).resize(Size::read());
        crate::lock(&screen).notice("")?;
        let result = async {
                let mut snapshot = RequestSnapshot::default();
                loop {
                    let queued = initial.take().or_else(|| crate::lock(&screen).queue.pop());
                    let query = if let Some(query) = queued {
                        query
                    } else {
                        let (key, _) = tokio::select! {
                            _ = interrupt.recv() => return Ok(130),
                            _ = terminate.recv() => return Ok(143),
                            _ = resize.recv() => { resize_screen()?; continue; }
                            key = input.next(&screen) => key?,
                        };
                        match key {
                            Key::Eof => return Ok(0),
                            Key::Copy(text) | Key::Cut(text) => {
                                copy_to_terminal(&text, io::stderr().lock())?;
                                continue;
                            }
                            Key::Submit => crate::lock(&screen).draft.take(),
                            _ => continue,
                        }
                    };
                    let notice = |text: &str| crate::lock(&screen).notice(text);
                    if let Some(path) = dump_command(&query) {
                        let report = if snapshot.bytes().is_none() {
                            match &trace {
                                Some(trace) => match reconstruct_request(&harness, &trace.entries).await {
                                    Ok(bytes) => write_dump(&bytes, path).await,
                                    Err(error) => format!("!dump: {error}\n"),
                                },
                                None => dump(&snapshot, path).await,
                            }
                        } else {
                            dump(&snapshot, path).await
                        };
                        notice(&report)?;
                        continue;
                    }
                    match query.trim() {
                        "" => {
                            crate::lock(&screen).input()?;
                            continue;
                        }
                        "/help" => {
                            notice(HELP)?;
                            continue;
                        }
                        "/new" => {
                            trace = None;
                            snapshot = RequestSnapshot::default();
                            crate::lock(&screen).new_conversation();
                            notice("New conversation.\n")?;
                            continue;
                        }
                        "/trace" => {
                            match &trace {
                                Some(trace) => notice(&format!("Trace: {}\n", trace.id))?,
                                None => notice("No trace yet.\n")?,
                            }
                            continue;
                        }
                        _ => {}
                    }
                    let query = if query
                        .trim_start()
                        .strip_prefix("!include")
                        .is_some_and(|tail| {
                            tail.starts_with(char::is_whitespace) || tail.is_empty()
                        }) {
                        match crate::include::chat(query.trim(), &harness.dir) {
                            Ok(text) if !text.trim().is_empty() && text.len() <= MAX_QUERY => text,
                            Ok(_) => {
                                notice("!include: message is empty or too large\n")?;
                                continue;
                            }
                            Err(e) => {
                                notice(&format!("!include: {e}\n"))?;
                                continue;
                            }
                        }
                    } else {
                        query
                    };
                    crate::lock(&screen).input()?;
                    if trace.as_ref().is_some_and(|trace| trace.broken) {
                        notice("Trace is unavailable; use /new to continue.\n")?;
                        continue;
                    }
                    let current = match trace.take() {
                        Some(trace) => trace,
                        None => {
                            let mut trace = Trace::create()
                                .await
                                .map_err(|e| anyhow::anyhow!("trace: {e:?}"))?;
                            trace
                                .write_comment(&format!("harness: {trace_comment}; trace: {}", trace.id))
                                .await?;
                            trace
                                .push(Entry::Meta {
                                    harness_file: trace_comment.clone(),
                                    schema_version: 2,
                                })
                                .await?;
                            trace
                        }
                    };
                    let session = Session::new(rig.clone(), harness.clone(), current, query, None)
                        .map_err(|e| anyhow::anyhow!("session: {e:?}"))?
                        .with_loop_recovery(loop_recovery);
                    let stop = crate::lock(&rig.live)
                        .get(&session.trace.id)
                        .map(|handle| handle.stop.clone())
                        .ok_or_else(|| io::Error::other("chat turn not registered"))?;
                    let view = Arc::clone(&screen);
                    let session = session.with_request_snapshot(snapshot.clone()).with_terminal(Terminal {
                        tools: None,
                        verbose: false,
                        text: None,
                        transcript: Some(Box::new(move |event| {
                            let mut screen = crate::lock(&view);
                            if !screen.live_terminal
                                && matches!(event, Transcript::Record(Entry::User(_), _))
                            {
                                screen.frame.clear();
                                screen.erase_prompt()?;
                                screen.flush(io::stderr().lock())?;
                            }
                            let restore_prompt = !screen.live_terminal && matches!(event, Transcript::Record(Entry::User(_), _));
                            screen.update(event, io::stdout().lock())?;
                            if restore_prompt { screen.notice("")?; }
                            Ok(())
                        })),
                    });
                    let turn = session.run_with_trace();
                    tokio::pin!(turn);
                    let mut exit = None;
                    let (dump_tx, mut dump_rx) = mpsc::channel::<String>(1);
                    let mut dump_task = None::<tokio::task::JoinHandle<()>>;
                    let mut dump_report = None;
                    let (result, current) = loop {
                        tokio::select! {
                            result = &mut turn => break result,
                            _ = interrupt.recv() => { crate::lock(&screen).queue.reset_repeat(); stop.cancel(); }
                            _ = terminate.recv() => { exit = Some(143); stop.cancel(); }
                            _ = resize.recv() => resize_screen()?,
                            Some(report) = dump_rx.recv(), if dump_task.is_some() => {
                                dump_task = None;
                                dump_report = Some(report);
                            }
                            key = input.next(&screen), if exit.is_none() => {
                                let (key, edited) = key?;
                                let mut view = crate::lock(&screen);
                                if edited {
                                    view.queue.reset_repeat();
                                }
                                match key {
                                    Key::Cancel => { view.queue.reset_repeat(); stop.cancel(); }
                                    Key::Copy(text) | Key::Cut(text) => {
                                        copy_to_terminal(&text, io::stderr().lock())?;
                                    }
                                    Key::Eof => { exit = Some(0); stop.cancel(); }
                                    Key::Submit => {
                                        if let Some(path) = dump_command(&view.draft.text).map(str::to_owned) {
                                            view.draft.take();
                                            view.queue.reset_repeat();
                                            if !path.is_empty() && dump_task.is_none() {
                                                let snapshot = snapshot.clone();
                                                let tx = dump_tx.clone();
                                                dump_task = Some(tokio::spawn(async move {
                                                    let _ = tx.send(dump(&snapshot, &path).await).await;
                                                }));
                                                view.input()?;
                                            } else {
                                                dump_report = Some("During generation, use !dump PATH (one write at a time).\n".into());
                                                view.input()?;
                                            }
                                            continue;
                                        }
                                        let Screen { queue, draft, .. } = &mut *view;
                                        match queue.submit(draft) {
                                            Enqueue::Queued => view.input()?,
                                            Enqueue::Next => {
                                                stop.cancel();
                                                view.input()?;
                                            }
                                            Enqueue::Full => crate::write_output(io::stderr().lock(), b"\x07")?,
                                            Enqueue::Unchanged => {}
                                        }
                                    }
                                    Key::None | Key::Edit => {}
                                }
                            },
                        }
                    };
                    if let Some(task) = dump_task {
                        task.await?;
                        if let Ok(report) = dump_rx.try_recv() {
                            dump_report = Some(report);
                        }
                    }
                    result.text_output?;
                    {
                        let mut view = crate::lock(&screen);
                        view.update(Transcript::Reset, io::stderr().lock())?;
                    }
                    if let Some(report) = dump_report {
                        notice(&report)?;
                    }
                    if let Some(code) = exit {
                        return Ok(code);
                    }
                    trace = Some(current);
                    if matches!(result.end, End::TraceError) {
                        notice("Trace is unavailable; use /new to continue.\n")?;
                    } else if matches!(result.end, End::ModelDown) {
                        notice(&format!("{}\n", crate::pretty_model_error(&result.message)))?;
                    }
                }
            }
            .await;
        let mut screen = crate::lock(&screen);
        screen.frame.clear();
        let cleanup = screen
            .erase_prompt()
            .and_then(|()| screen.flush(io::stderr().lock()));
        result.and_then(|code| {
            cleanup?;
            Ok(code)
        })
    }
    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn modified_enter_inserts_newline_without_submitting() {
            for sequence in [
                &b"\x1b\r"[..],
                b"\x1b\n",
                b"\x1b[13;3u",
                b"\x1b[13;3:1u",
                b"\x1b[27;3;13~",
            ] {
                let mut decoder = Decoder::default();
                let mut draft = Draft::default();
                draft.insert("first");
                for &byte in sequence {
                    assert!(matches!(
                        decoder.feed(&mut draft, byte),
                        Key::None | Key::Edit
                    ));
                }
                draft.insert("second");
                assert_eq!(decoder.feed(&mut draft, b'\r'), Key::Submit);
                assert_eq!(draft.take(), "first\nsecond");
            }
        }

        #[tokio::test]
        async fn input_reports_edits_in_same_chunk_as_submit() -> anyhow::Result<()> {
            let (tx, rx) = mpsc::channel(1);
            let mut chunk = [0; CHUNK];
            chunk[..5].copy_from_slice(b"x\x7f\r\r\r");
            tx.send(Ok((chunk, 5))).await?;
            let mut input = Input {
                rx,
                chunk: [0; CHUNK],
                rest: 0..0,
                decoder: Decoder::default(),
            };
            let screen = Mutex::new(Screen::new(
                false,
                Size {
                    rows: 24,
                    columns: 80,
                },
            ));
            assert_eq!(input.next(&screen).await?, (Key::Submit, true));
            assert!(crate::lock(&screen).draft.text.is_empty());
            assert_eq!(input.next(&screen).await?, (Key::Submit, false));
            assert_eq!(input.next(&screen).await?, (Key::Submit, false));
            Ok(())
        }

        #[test]
        fn second_enter_promotes_without_duplicating_messages() {
            let mut queue = Queue::default();
            let mut draft = Draft::default();
            draft.insert("older");
            assert_eq!(queue.submit(&mut draft), Enqueue::Queued);
            draft.insert("first\nsecond");
            assert_eq!(queue.submit(&mut draft), Enqueue::Queued);
            assert_eq!(queue.submit(&mut draft), Enqueue::Next);
            assert_eq!(queue.submit(&mut draft), Enqueue::Unchanged);
            assert_eq!(queue.pop().as_deref(), Some("first\nsecond"));
            assert_eq!(queue.pop().as_deref(), Some("older"));
            assert_eq!(queue.pop(), None);
        }

        #[test]
        fn promotion_does_not_survive_edit_or_dequeue() {
            let mut queue = Queue::default();
            let mut draft = Draft::default();
            draft.insert("first");
            assert_eq!(queue.submit(&mut draft), Enqueue::Queued);
            assert_eq!(queue.submit(&mut draft), Enqueue::Next);
            assert_eq!(queue.submit(&mut draft), Enqueue::Unchanged);
            draft.insert("second");
            assert_eq!(queue.submit(&mut draft), Enqueue::Queued);
            queue.reset_repeat();
            assert_eq!(queue.submit(&mut draft), Enqueue::Unchanged);
            draft.insert("third");
            assert_eq!(queue.submit(&mut draft), Enqueue::Queued);
            assert_eq!(queue.pop().as_deref(), Some("first"));
            assert_eq!(queue.submit(&mut draft), Enqueue::Unchanged);
        }

        #[test]
        fn full_queue_preserves_the_draft() {
            let mut queue = Queue::default();
            let mut draft = Draft::default();
            for _ in 0..crate::budget::INBOX {
                draft.insert("queued");
                assert_eq!(queue.submit(&mut draft), Enqueue::Queued);
            }
            draft.insert("unsent");
            assert_eq!(queue.submit(&mut draft), Enqueue::Full);
            assert_eq!(draft.text, "unsent");
        }

        #[test]
        fn committed_live_reply_is_not_included_in_a_later_discard() -> io::Result<()> {
            let mut screen = Screen::new(
                false,
                Size {
                    rows: 24,
                    columns: 80,
                },
            );
            screen.live_terminal = true;
            screen.yaml = false;
            let mut out = Vec::new();
            screen.update(
                Transcript::ModelChunk {
                    yaml: "- model: first",
                    text: "first",
                },
                &mut out,
            )?;
            screen.update(Transcript::Commit, &mut out)?;
            assert!(screen.reply.rendered.is_empty());

            screen.update(
                Transcript::ModelChunk {
                    yaml: "- model: second",
                    text: "second",
                },
                &mut out,
            )?;
            assert_eq!(screen.reply.rendered, "second");
            screen.update(Transcript::Discard, &mut out)?;
            assert!(screen.reply.rendered.is_empty());
            Ok(())
        }

        #[test]
        fn live_reply_keeps_ordered_queue_and_caret_below_it() -> io::Result<()> {
            let mut screen = Screen::new(
                true,
                Size {
                    rows: 24,
                    columns: 80,
                },
            );
            screen.live_terminal = true;
            screen.draft.insert("ordinary");
            assert_eq!(screen.queue.submit(&mut screen.draft), Enqueue::Queued);
            screen.draft.insert("priority\nsecond line");
            assert_eq!(screen.queue.submit(&mut screen.draft), Enqueue::Queued);
            assert_eq!(screen.queue.submit(&mut screen.draft), Enqueue::Next);
            screen.draft.insert("draft");
            let mut out = Vec::new();
            screen.update(Transcript::Begin, &mut out)?;
            assert_eq!(screen.prompt_row, Some(2));
            out.clear();
            screen.update(
                Transcript::ModelChunk {
                    yaml: "- model: |\n    reply",
                    text: "reply",
                },
                &mut out,
            )?;
            let frame = String::from_utf8_lossy(&out);
            assert!(frame.starts_with("\x1b[2A\r\x1b[J"));
            assert!(frame.contains("reply"));
            assert!(
                frame.contains("\x1b[1muser: priority…\x1b[0m\nuser: ordinary\n\x1b[36muser: ")
            );
            assert!(frame.ends_with("\x1b[97mdraft\x1b[0m"));
            assert_eq!(screen.queue.pop().as_deref(), Some("priority\nsecond line"));
            screen.frame.clear();
            screen.erase_prompt()?;
            screen.prompt()?;
            let frame = String::from_utf8_lossy(&screen.frame);
            assert!(!frame.contains("priority"));
            assert!(frame.contains("user: ordinary"));
            assert_eq!(screen.prompt_row, Some(1));
            Ok(())
        }

        #[test]
        fn pending_preview_reserves_a_cell_for_ellipsis() {
            assert_eq!(preview_line("abcd", 4), ("abcd", false));
            assert_eq!(preview_line("abcd\ne", 4), ("abc", true));
            assert_eq!(preview_line("界界!", 4), ("界", true));
        }

        #[test]
        fn reasoning_yaml_keeps_plain_markdown_text_and_standard_block_header() -> io::Result<()> {
            let mut reply = LiveReply::default();
            let mut out = Vec::new();
            for fragment in [
                "- reasoning: |\n    Some **bo",
                "ld** and `co",
                "de`\n    next line\n",
            ] {
                reply.set_reasoning(true);
                reply.append(fragment, Palette(true), 120, true, &mut out)?;
            }
            reply.finish(true, &mut out)?;
            let styled = String::from_utf8(out).map_err(io::Error::other)?;
            assert!(styled.contains("\x1b[1;35m- reasoning:"));
            assert!(!styled.contains("uzda-stream"));
            assert!(!styled.contains("|2"));
            let without_cursor = styled.replace("\x1b[E", "");
            let plain: String = without_cursor
                .split('\x1b')
                .enumerate()
                .map(|(i, part)| {
                    if i == 0 {
                        part
                    } else {
                        part.split_once('m').map_or("", |(_, text)| text)
                    }
                })
                .collect();
            assert!(
                plain.contains("- reasoning: |\n    Some **bold** and `code`\n    next line\n")
            );
            assert_eq!(styled.matches("\x1b[").count(), 2, "{styled:?}");
            Ok(())
        }

        #[test]
        fn reasoning_text_longer_than_terminal_width_is_not_truncated() -> io::Result<()> {
            let mut reply = LiveReply::default();
            let mut out = Vec::new();
            let text = "abcdefghijklmnopqrstuvwxyz0123456789";
            for fragment in ["abcdefghijk", "lmnopqrstu", "vwxyz0123456789"] {
                reply.set_reasoning(true);
                reply.append(fragment, Palette(true), 8, false, &mut out)?;
            }
            reply.finish(false, &mut out)?;
            let rendered = String::from_utf8(out).map_err(io::Error::other)?;
            assert!(rendered.contains("reasoning:"));
            let plain: String = rendered
                .split('\x1b')
                .enumerate()
                .map(|(i, part)| {
                    if i == 0 {
                        part
                    } else {
                        part.split_once('m').map_or("", |(_, text)| text)
                    }
                })
                .collect();
            assert_eq!(plain.trim_end_matches('\n'), format!("reasoning:\n{text}"));
            assert_eq!(rendered.matches("\x1b[").count(), 2, "{rendered:?}");
            assert!(reply.column < 8);
            Ok(())
        }

        #[test]
        fn live_screen_keeps_long_reasoning_across_prompt_redraws() -> io::Result<()> {
            let mut screen = Screen::new(
                true,
                Size {
                    rows: 24,
                    columns: 20,
                },
            );
            screen.live_terminal = true;
            screen.yaml = false;
            screen.draft.insert("q");
            let mut out = Vec::new();
            screen.update(Transcript::Begin, &mut out)?;
            for text in ["abcdefghijk", "lmnopqrstu", "vwxyz0123456789"] {
                screen.update(Transcript::ReasoningChunk { yaml: "", text }, &mut out)?;
            }
            screen.update(Transcript::ReasoningEnd, &mut out)?;
            screen.update(
                Transcript::ModelChunk {
                    yaml: "",
                    text: "ANSWER",
                },
                &mut out,
            )?;
            let raw = String::from_utf8(out).map_err(io::Error::other)?;
            assert!(raw.contains("ANSWER"));
            assert!(!raw.contains("\x1b[95m"));
            assert!(!raw.contains("\x1b[95;1m"));

            let mut rows = vec![vec![' '; 20]; 32];
            let (mut row, mut column, mut wrap_pending) = (0usize, 0usize, false);
            let mut chars = raw.chars().peekable();
            while let Some(c) = chars.next() {
                if c == '\x1b' {
                    if chars.next() != Some('[') {
                        continue;
                    }
                    let mut sequence = String::new();
                    while let Some(&next) = chars.peek() {
                        chars.next();
                        if next.is_ascii_alphabetic() {
                            let count = sequence
                                .trim_start_matches('?')
                                .parse::<usize>()
                                .unwrap_or(1);
                            match next {
                                'A' => row = row.saturating_sub(count),
                                'E' => {
                                    row = (row + count).min(rows.len() - 1);
                                    column = 0;
                                }
                                'G' => column = count.saturating_sub(1).min(19),
                                'K' => rows[row][column..].fill(' '),
                                'J' => {
                                    rows[row][column..].fill(' ');
                                    for remaining in rows.iter_mut().skip(row + 1) {
                                        remaining.fill(' ');
                                    }
                                }
                                _ => {}
                            }
                            wrap_pending = false;
                            break;
                        }
                        sequence.push(next);
                    }
                } else if c == '\r' {
                    column = 0;
                    wrap_pending = false;
                } else if c == '\n' {
                    row = (row + 1).min(rows.len() - 1);
                    column = 0;
                    wrap_pending = false;
                } else if !c.is_control() {
                    if wrap_pending {
                        row = (row + 1).min(rows.len() - 1);
                        column = 0;
                        wrap_pending = false;
                    }
                    rows[row][column] = c;
                    column += 1;
                    if column == 20 {
                        wrap_pending = true;
                    }
                }
            }
            let visible = rows
                .iter()
                .map(|row| row.iter().collect::<String>())
                .collect::<Vec<_>>();
            let reasoning_row = visible
                .iter()
                .position(|line| line.contains("reasoning:"))
                .unwrap();
            let model_row = visible
                .iter()
                .position(|line| line.contains("- model:"))
                .unwrap();
            let body: String = visible[reasoning_row + 1..model_row]
                .iter()
                .map(|line| line.trim_end())
                .collect();
            assert_eq!(body, "abcdefghijklmnopqrstuvwxyz0123456789", "raw={raw:?}");
            assert!(visible[model_row + 1].contains("ANSWER"));
            Ok(())
        }

        #[test]
        fn reasoning_and_model_streams_are_separate_messages() -> io::Result<()> {
            let mut reply = LiveReply::default();
            let mut out = Vec::new();
            reply.set_reasoning(true);
            reply.append("Thought **bo", Palette(true), 120, false, &mut out)?;
            reply.append("ld**", Palette(true), 120, false, &mut out)?;
            reply.finish(false, &mut out)?;
            reply.set_reasoning(false);
            reply.append("Answer", Palette(true), 120, false, &mut out)?;
            let output = String::from_utf8(out).map_err(io::Error::other)?;
            assert!(output.contains("\x1b[1;35mreasoning:"));
            assert!(!output.contains("\x1b[0;95;1m"));
            assert!(output.contains("\x1b[1;32m- model:"));
            let plain: String = output
                .split('\x1b')
                .enumerate()
                .map(|(i, part)| {
                    if i == 0 {
                        part
                    } else {
                        part.split_once('m').map_or("", |(_, text)| text)
                    }
                })
                .collect();
            assert!(plain.contains("reasoning:\nThought **bold**\n- model:\nAnswer"));
            assert!(!plain.contains("reasoning:\nAnswer"));
            Ok(())
        }

        #[test]
        fn live_yaml_styling_preserves_every_fragment() -> io::Result<()> {
            let mut reply = LiveReply::default();
            let mut out = Vec::new();
            let mut expected = String::new();
            for fragment in [
                "- model: |\n    Some *",
                "*bold*",
                "* and `code`\n    \"quoted\"",
                "\n",
            ] {
                reply.append(fragment, Palette(true), 80, true, &mut out)?;
                expected.push_str(fragment);
                let styled = std::str::from_utf8(&out).map_err(io::Error::other)?;
                let mut parts = styled.split('\x1b');
                let plain: String = parts
                    .next()
                    .into_iter()
                    .chain(parts.filter_map(|part| part.split_once('m').map(|(_, text)| text)))
                    .collect();
                let visible = if reply.star {
                    expected.strip_suffix('*').unwrap_or(&expected)
                } else {
                    &expected
                };
                assert_eq!(plain, visible);
            }
            reply.finish(true, &mut out)?;
            let styled = std::str::from_utf8(&out).map_err(io::Error::other)?;
            let plain: String = styled
                .split('\x1b')
                .enumerate()
                .map(|(i, part)| {
                    if i == 0 {
                        part
                    } else {
                        part.split_once('m').map_or("", |(_, text)| text)
                    }
                })
                .collect();
            assert_eq!(plain, expected);
            Ok(())
        }

        #[test]
        fn live_code_fence_preserves_split_delimiters_and_multiplication() -> io::Result<()> {
            let mut reply = LiveReply::default();
            let mut out = Vec::new();
            let body = "    ```python\n    if op == '*':\n        return x * y\n    ```  \n";
            reply.append("- model: |2\n", Palette(true), 120, true, &mut out)?;
            for c in body.chars() {
                reply.append(
                    c.encode_utf8(&mut [0; 4]),
                    Palette(true),
                    120,
                    true,
                    &mut out,
                )?;
            }
            let styled = std::str::from_utf8(&out).map_err(io::Error::other)?;
            assert!(!styled.contains("\x1b[0;97;3m"));
            let plain: String = styled
                .split('\x1b')
                .enumerate()
                .map(|(i, part)| {
                    if i == 0 {
                        part
                    } else {
                        part.split_once('m').map_or("", |(_, text)| text)
                    }
                })
                .collect();
            assert_eq!(plain, format!("- model: |2\n{body}"));
            assert_eq!(reply.fence, 0);
            out.clear();
            reply.append("    **Done**", Palette(true), 120, true, &mut out)?;
            assert!(String::from_utf8_lossy(&out).contains("\x1b[0;97;1m**Done**"));
            Ok(())
        }

        #[test]
        fn tool_only_reply_replaces_waiting_label() -> io::Result<()> {
            let mut screen = Screen::new(
                false,
                Size {
                    rows: 24,
                    columns: 80,
                },
            );
            screen.yaml = true;
            screen.live_terminal = true;
            let mut out = Vec::new();
            screen.update(Transcript::Begin, &mut out)?;
            assert_eq!(out, b"  model:\nuser: ");
            out.clear();
            screen.update(Transcript::ToolPending, &mut out)?;
            assert_eq!(out, b"\r\x1b[J\x1b[A\x1b[9G\r\x1b[Kuser: ");
            out.clear();
            let tool =
                crate::trace::tool_yaml("print", &serde_json::json!({}), true, "hi\nbye\n", 0);
            screen.update(Transcript::Tools(&tool), &mut out)?;
            assert_eq!(out, format!("\r\x1b[J{tool}user: ").as_bytes());
            out.clear();
            screen.update(Transcript::Begin, &mut out)?;
            assert!(out.ends_with(b"  model:\nuser: "));
            Ok(())
        }

        #[test]
        fn live_yaml_appends_at_terminal_wrap_without_inserting_yaml_newline() -> io::Result<()> {
            let mut screen = Screen::new(
                false,
                Size {
                    rows: 4,
                    columns: 12,
                },
            );
            screen.live_terminal = true;
            let mut out = Vec::new();
            screen.update(Transcript::Begin, &mut out)?;
            assert_eq!(out, b"  model:\nuser: ");
            out.clear();
            screen.update(
                Transcript::ModelChunk {
                    yaml: "- model: |\n    12345678",
                    text: "12345678",
                },
                &mut out,
            )?;
            assert!(out.ends_with(b"- model: |\n    12345678\nuser: "));
            out.clear();
            screen.update(
                Transcript::ModelChunk {
                    yaml: "9",
                    text: "9",
                },
                &mut out,
            )?;
            assert!(out.ends_with(b"\x1b[E9\nuser: "));
            out.clear();
            screen.update(Transcript::Reset, &mut out)?;
            assert!(out.is_empty());
            let user = Entry::User(crate::trace::UserText::Plain("next".into()));
            screen.update(Transcript::Record(&user, "\n- user: next\n"), &mut out)?;
            assert!(out.ends_with(b"\n- user: next\n  model:\nuser: "));
            Ok(())
        }

        #[tokio::test]
        async fn interrupted_chat_reopens_trace_and_dumps_resumed_request() -> anyhow::Result<()> {
            use crate::trace::{TraceId, UserText};
            use axum::extract::{Path, Query, State};
            use serde_json::Value;
            use std::time::Duration;

            struct Remove(std::path::PathBuf);
            impl Drop for Remove {
                fn drop(&mut self) {
                    let _ = std::fs::remove_file(&self.0);
                }
            }

            let rig = crate::make_rig().map_err(|e| anyhow::anyhow!("{e}"))?;
            let trace = Trace::create()
                .await
                .map_err(|e| anyhow::anyhow!("{e:?}"))?;
            let id = trace.id.clone();
            let trace_file =
                Remove(crate::trace::trace_path(&id).map_err(|e| anyhow::anyhow!("{e:?}"))?);
            let manifest = Remove(trace_file.0.with_extension("manifest.yaml"));
            let dump_file = Remove(trace_file.0.with_extension("request.json"));
            let (endpoint, first) = crate::netmock::mock_model_raw(concat!(
                "data: {\"choices\":[{\"delta\":{\"content\":\"  partial\\n世界\\\\\"}}]}\n\n",
                "data: [DONE]\n\n"
            ))
            .await;
            let configure = |endpoint: &str| -> anyhow::Result<_> {
                std::fs::write(
                    &manifest.0,
                    format!(
                        "models: [{{name: default, url: {}}}]\n",
                        endpoint.trim_end_matches("/chat/completions")
                    ),
                )?;
                Ok(Arc::new(crate::harness::compile(&manifest.0)?))
            };
            let output = Arc::new(Mutex::new(Vec::new()));
            let terminal = |stop: Option<crate::session::Stop>| {
                let output = output.clone();
                let mut screen = Screen::new(
                    true,
                    Size {
                        rows: 24,
                        columns: 80,
                    },
                );
                Terminal {
                    tools: None,
                    verbose: false,
                    text: None,
                    transcript: Some(Box::new(move |event| {
                        let started = matches!(event, Transcript::ModelChunk { .. });
                        screen.update(event, &mut *crate::lock(&output))?;
                        if started && let Some(stop) = &stop {
                            stop.cancel();
                        }
                        Ok(())
                    })),
                }
            };
            let harness = configure(&endpoint)?;
            let session = Session::new(rig.clone(), harness, trace, "first\nquestion".into(), None)
                .map_err(|e| anyhow::anyhow!("{e:?}"))?;
            let stop = crate::lock(&rig.live)[&id].stop.clone();
            let (result, trace) = tokio::time::timeout(
                Duration::from_secs(3),
                session.with_terminal(terminal(Some(stop))).run_with_trace(),
            )
            .await?;
            drop(trace);
            assert!(matches!(result.end, End::Stopped | End::Answer));
            first.await?;
            let before = tokio::fs::read(&trace_file.0).await?;
            assert_eq!(*crate::lock(&output), before);

            let (endpoint, second) = crate::netmock::mock_model_raw(concat!(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"next\",\"reasoning_content\":\"reason\"}}]}\n\n",
                    "data: [DONE]\n\n"
                )).await;
            let harness = configure(&endpoint)?;
            let trace = Trace::open(id.clone())
                .await
                .map_err(|e| anyhow::anyhow!("{e:?}"))?;
            assert_eq!(
                trace.entries,
                vec![
                    Entry::User(UserText::Plain("first\nquestion".into())),
                    Entry::Model("  partial\n世界\\".into()),
                ]
            );
            let mut entries = trace.entries.clone();
            entries.push(Entry::User(UserText::Plain("continue".into())));
            let expected = reconstruct_request(&harness, &entries)
                .await
                .map_err(anyhow::Error::msg)?;
            let snapshot = RequestSnapshot::default();
            let session = Session::new(rig, harness.clone(), trace, "continue".into(), None)
                .map_err(|e| anyhow::anyhow!("{e:?}"))?;
            let (result, trace) = tokio::time::timeout(
                Duration::from_secs(3),
                session
                    .with_terminal(terminal(None))
                    .with_request_snapshot(snapshot.clone())
                    .run_with_trace(),
            )
            .await?;
            assert!(matches!(result.end, End::Answer));
            assert_eq!(second.await?, expected);
            assert_eq!(
                dump(
                    &snapshot,
                    dump_file
                        .0
                        .to_str()
                        .ok_or_else(|| anyhow::anyhow!("invalid dump path"))?
                )
                .await,
                "Model request written.\n"
            );
            assert_eq!(tokio::fs::read(&dump_file.0).await?, expected);
            let stored = tokio::fs::read_to_string(&trace_file.0).await?;
            assert_eq!(*crate::lock(&output), stored.as_bytes());
            assert_eq!(crate::trace::parse_records(&stored), Ok(trace.entries));

            let app = crate::api::App::build(&manifest.0, harness)?;
            let query = serde_json::from_value(serde_json::json!({"at": entries.len()}))?;
            let axum::Json(historical) =
                crate::api::dump(State(app), Path(TraceId(id)), Query(query))
                    .await
                    .map_err(|e| anyhow::anyhow!("{e:?}"))?;
            assert_eq!(serde_json::to_vec(&historical["request"])?, expected);
            let request: Value = serde_json::from_slice(&expected)?;
            assert!(
                request["messages"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|message| {
                        message["role"] == "assistant" && message["content"] == "  partial\n世界\\"
                    })
            );
            assert_eq!(tokio::fs::read_to_string(&trace_file.0).await?, stored);
            Ok(())
        }

        #[test]
        fn copy_keeps_selection_and_cut_updates_the_draft() -> io::Result<()> {
            let mut draft = Draft::default();
            let mut decoder = Decoder::default();
            draft.insert("é");
            decoder.feed(&mut draft, 1);
            assert_eq!(decoder.feed(&mut draft, 27), Key::None);
            assert_eq!(decoder.feed(&mut draft, b'c'), Key::Copy("é".into()));
            assert_eq!(draft.selection(), Some(0..2));
            assert_eq!(draft.text, "é");
            let mut out = Vec::new();
            copy_to_terminal(&draft.clipboard, &mut out)?;
            assert_eq!(out, b"\x1b]52;c;w6k=\x07");
            assert_eq!(decoder.feed(&mut draft, 24), Key::Cut("é".into()));
            assert!(draft.text.is_empty());
            decoder.feed(&mut draft, 25);
            assert_eq!(draft.text, "é");
            Ok(())
        }

        #[test]
        fn editor_handles_utf8_backspace_and_arrow_keys() {
            let mut draft = Draft::default();
            let mut decoder = Decoder::default();
            for byte in "aé界\x7f\x1b[Db".bytes() {
                decoder.feed(&mut draft, byte);
            }
            assert_eq!(draft.take(), "abé");
            assert!(draft.text.is_empty());
        }

        #[test]
        fn word_selection_and_replacement_use_utf8_boundaries() {
            let mut draft = Draft::default();
            let mut decoder = Decoder::default();
            for byte in "one café three\x1b[1;5D\x1b[1;6D".bytes() {
                decoder.feed(&mut draft, byte);
            }
            assert_eq!(draft.selection().map(|r| &draft.text[r]), Some("café "));
            for byte in "界 \x1b[F\x1b[1;2D\x18\x19".bytes() {
                decoder.feed(&mut draft, byte);
            }
            assert_eq!(draft.take(), "one 界 three");
        }

        #[test]
        fn history_restores_draft_and_paste_does_not_submit() {
            let mut draft = Draft::default();
            let mut decoder = Decoder::default();
            draft.insert("previous");
            assert_eq!(draft.take(), "previous");
            for byte in b"draft\x1b[A" {
                decoder.feed(&mut draft, *byte);
            }
            assert_eq!(draft.text, "previous");
            for byte in b"\x1b[B\x1b[200~ first\nsecond\x1b[201~" {
                assert!(!matches!(decoder.feed(&mut draft, *byte), Key::Submit));
            }
            assert_eq!(draft.take(), "draft first second");
        }

        #[test]
        fn prompt_keeps_the_caret_and_selection_visible() -> io::Result<()> {
            let mut screen = Screen::new(
                false,
                Size {
                    rows: 24,
                    columns: 13,
                },
            );
            screen.draft.insert("0123456789");
            screen.prompt()?;
            assert_eq!(screen.frame, b"user: 0123456789");
            assert_eq!(screen.prompt_row, Some(1));
            screen.draft.step(false, false, true);
            screen.frame.clear();
            screen.prompt()?;
            assert_eq!(screen.frame, b"user: 012345678\x1b[7m9\x1b[0m\x1b[3G");
            Ok(())
        }

        #[tokio::test]
        async fn cancel_key_leaves_draft_intact() -> io::Result<()> {
            let (_tx, rx) = mpsc::channel(1);
            let mut bytes = [0; CHUNK];
            bytes[0] = 7;
            let mut input = Input {
                rx,
                chunk: bytes,
                rest: 0..1,
                decoder: Decoder::default(),
            };
            let screen = Mutex::new(Screen::new(
                false,
                Size {
                    rows: 24,
                    columns: 80,
                },
            ));
            crate::lock(&screen).draft.insert("keep me");
            assert_eq!(input.next(&screen).await?, (Key::Cancel, false));
            assert_eq!(crate::lock(&screen).draft.text, "keep me");
            Ok(())
        }
    }
}

#[derive(Default)]
struct ToolRenderer {
    calls: std::collections::HashMap<usize, ToolOutput>,
}

#[derive(Default)]
struct ToolOutput {
    prefix: String,
    pending: [Vec<u8>; 2],
    needs_newline: bool,
}

impl ToolOutput {
    fn line(prefix: &str, bytes: &[u8], out: &mut impl std::io::Write) -> std::io::Result<()> {
        out.write_all(prefix.as_bytes())?;
        out.write_all(bytes)?;
        if !bytes.ends_with(b"\n") {
            out.write_all(b"\n")?;
        }
        Ok(())
    }

    fn finish(&mut self, out: &mut impl std::io::Write) -> std::io::Result<()> {
        if self.needs_newline {
            out.write_all(b"\n")?;
        }
        for partial in &mut self.pending {
            if !partial.is_empty() {
                Self::line(&self.prefix, partial, out)?;
                partial.clear();
            }
        }
        Ok(())
    }
}

impl ToolRenderer {
    fn event(
        &mut self,
        event: crate::exec::LiveEvent,
        out: &mut impl std::io::Write,
    ) -> std::io::Result<()> {
        use crate::exec::LiveEvent;
        match event {
            LiveEvent::Detail(line) => {
                // A cancelled tool may not have sent its closing event.
                for call in self.calls.values_mut() {
                    if std::mem::take(&mut call.needs_newline) {
                        out.write_all(b"\n")?;
                    }
                }
                writeln!(out, "{line}")?;
            }
            LiveEvent::Start {
                id,
                name,
                argv,
                parallel,
            } => {
                let prefix = if parallel {
                    format!("[{name}] ")
                } else {
                    String::new()
                };
                let command = argv
                    .iter()
                    .map(|arg| {
                        if !arg.is_empty()
                            && arg
                                .bytes()
                                .all(|b| b.is_ascii_alphanumeric() || b"_./-+:=@".contains(&b))
                        {
                            arg.clone()
                        } else {
                            format!("{arg:?}")
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(" ");
                writeln!(out, "{prefix}▸ {command}")?;
                self.calls.insert(
                    id,
                    ToolOutput {
                        prefix,
                        ..Default::default()
                    },
                );
            }
            LiveEvent::Bytes { id, stream, bytes } => {
                if let Some(call) = self.calls.get_mut(&id) {
                    if call.prefix.is_empty() {
                        out.write_all(&bytes)?;
                        call.needs_newline = !bytes.ends_with(b"\n");
                    } else if let Some(pending) = call.pending.get_mut(stream) {
                        for part in bytes.split_inclusive(|&b| b == b'\n') {
                            pending.extend_from_slice(part);
                            if pending.ends_with(b"\n")
                                || pending.len() >= crate::budget::LIVE_CHUNK
                            {
                                ToolOutput::line(&call.prefix, pending, out)?;
                                pending.clear();
                            }
                        }
                    }
                }
            }
            LiveEvent::End {
                id,
                status,
                elapsed,
            } => {
                if let Some(mut call) = self.calls.remove(&id) {
                    call.finish(out)?;
                    writeln!(
                        out,
                        "{}◂ {status} · {:.1}s",
                        call.prefix,
                        elapsed.as_secs_f64()
                    )?;
                }
            }
        }
        out.flush()
    }
}

#[cfg(test)]
#[test]
fn parallel_calls_dont_interleave() {
    use crate::exec::LiveEvent;
    let mut renderer = ToolRenderer::default();
    let mut output = Vec::new();
    for (id, name) in [(0, "first"), (1, "second")] {
        renderer
            .event(
                LiveEvent::Start {
                    id,
                    name: name.into(),
                    argv: vec!["echo".into(), "a b".into()],
                    parallel: true,
                },
                &mut output,
            )
            .unwrap();
    }
    for (id, stream, bytes) in [
        (0, 0, "hel"),
        (0, 1, "warning\n"),
        (1, 0, "other\n"),
        (0, 0, "lo\n"),
    ] {
        renderer
            .event(
                LiveEvent::Bytes {
                    id,
                    stream,
                    bytes: bytes.as_bytes().into(),
                },
                &mut output,
            )
            .unwrap();
    }
    assert_eq!(
        String::from_utf8(output).unwrap(),
        "[first] ▸ echo \"a b\"\n[second] ▸ echo \"a b\"\n[first] warning\n[second] other\n[first] hello\n"
    );
}

pub async fn render_tools(
    mut rx: tokio::sync::mpsc::Receiver<crate::exec::LiveEvent>,
    quiet: bool,
) -> Result<(), tokio::task::JoinError> {
    if quiet {
        while rx.recv().await.is_some() {}
    } else if let Some(first) = rx.recv().await {
        // Do not start a blocking renderer for text-only replies.
        tokio::task::spawn_blocking(move || {
            let mut renderer = ToolRenderer::default();
            let stderr = std::io::stderr();
            for event in std::iter::once(first).chain(std::iter::from_fn(|| rx.blocking_recv())) {
                if renderer.event(event, &mut stderr.lock()).is_err() {
                    return;
                }
            }
            let mut out = stderr.lock();
            for call in renderer.calls.values_mut() {
                let _ = call.finish(&mut out);
            }
        })
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod benchmark_tests {
    use super::*;
    use std::time::Instant;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires release binaries; see README"]
    async fn benchmark_run_pipeline() -> anyhow::Result<()> {
        use axum::{Json, Router, routing::post};
        use serde_json::{Value, json};
        use std::{
            path::{Path, PathBuf},
            process::Stdio,
            time::Duration,
        };
        use tokio::{io::AsyncWriteExt, process::Command};

        fn event(delta: Value) -> String {
            format!("data: {}\n\n", json!({"choices": [{"delta": delta}]}))
        }
        async fn reply(Json(request): Json<Value>) -> impl axum::response::IntoResponse {
            let messages = request["messages"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default();
            let query = messages
                .iter()
                .find(|m| m["role"] == "user")
                .and_then(|m| m["content"].as_str())
                .unwrap_or_default()
                .trim();
            let mut payload = match query {
                "stream" => event(json!({"content": "x"})).repeat(2048),
                "tool" if !messages.iter().any(|m| m["role"] == "tool") => event(json!({
                    "tool_calls": [{"index": 0, "function": {"name": "print", "arguments": "{}"}}]
                })),
                _ => event(json!({"content": "hello"})),
            };
            payload.push_str("data: [DONE]\n\n");
            ([("content-type", "text/event-stream")], payload)
        }

        let binaries = std::env::var_os("UZDA_BENCH_BEFORE")
            .into_iter()
            .chain([
                std::env::var_os("UZDA_BENCH_BIN").unwrap_or_else(|| "target/release/uzda".into())
            ])
            .map(std::fs::canonicalize)
            .collect::<std::io::Result<Vec<PathBuf>>>()?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let app = Router::new().route("/v1/chat/completions", post(reply));
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        struct Scratch(PathBuf);
        impl Drop for Scratch {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let dir = std::env::temp_dir().join(format!("uzda-bench-{}", std::process::id()));
        std::fs::create_dir(&dir)?;
        let dir = Scratch(dir);
        std::fs::write(
            dir.0.join("harness.yaml"),
            format!(
                "models: [{{name: benchmark, url: http://{address}/v1}}]\ncmds:\n  - name: print\n    run: printf tool-output\n    desc: Print a fixed string.\n"
            ),
        )?;
        async fn sample(
            dir: &Path,
            binary: &Path,
            query: &str,
            flags: &[&str],
        ) -> anyhow::Result<Duration> {
            let start = Instant::now();
            let mut child = Command::new(binary)
                .arg("run")
                .args(flags)
                .current_dir(dir)
                .env("HOME", dir)
                .kill_on_drop(true)
                .env("NO_PROXY", "127.0.0.1")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()?;
            let result = tokio::time::timeout(Duration::from_secs(5), async {
                let mut stdin = child
                    .stdin
                    .take()
                    .ok_or_else(|| std::io::Error::other("missing stdin"))?;
                stdin.write_all(query.as_bytes()).await?;
                stdin.write_all(b"\n").await?;
                drop(stdin);
                child.wait_with_output().await
            })
            .await??;
            let elapsed = start.elapsed();
            anyhow::ensure!(
                result.status.success(),
                "{}: {}",
                result.status,
                String::from_utf8_lossy(&result.stderr)
            );
            let expected = if query == "stream" {
                format!("{}\n", "x".repeat(2048))
            } else {
                "hello\n".into()
            };
            anyhow::ensure!(
                result.stdout == expected.as_bytes(),
                "unexpected stdout for {query}"
            );
            if query == "tool" && !flags.contains(&"--quiet") {
                let stderr = String::from_utf8_lossy(&result.stderr);
                anyhow::ensure!(
                    stderr.lines().any(|line| line == "tool-output"),
                    "missing tool output in stderr: {stderr:?}"
                );
                if flags.contains(&"--verbose") {
                    anyhow::ensure!(
                        stderr.contains("call: \"print\"")
                            && stderr.contains("result: \"print\" · ok"),
                        "missing verbose tool details: {stderr:?}"
                    );
                }
            } else {
                anyhow::ensure!(result.stderr.is_empty(), "unexpected stderr for {query}");
            }
            Ok(elapsed)
        }
        for (query, flags) in [
            ("short", &[][..]),
            ("stream", &[]),
            ("tool", &[]),
            ("tool", &["--quiet"][..]),
            ("tool", &["--verbose"][..]),
        ] {
            let mut samples = vec![Vec::new(); binaries.len()];
            for round in 0..35 {
                for offset in 0..binaries.len() {
                    let i = (round + offset) % binaries.len();
                    let elapsed = sample(&dir.0, &binaries[i], query, flags).await?;
                    if round >= 5 {
                        samples[i].push(elapsed);
                    }
                }
            }
            for (binary, mut times) in binaries.iter().zip(samples) {
                times.sort_unstable();
                let ms = |i: usize| times[i].as_secs_f64() * 1_000.0;
                eprintln!(
                    "{query} {flags:?} {}: p50={:.2} ms p95={:.2} ms (n={})",
                    binary.display(),
                    (ms(14) + ms(15)) / 2.0,
                    ms(28),
                    times.len()
                );
            }
        }
        server.abort();
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "real provider; run with UZDA_E2E=1 cargo test --release --ignored real_provider_tool_trace"]
    async fn real_provider_tool_trace() -> anyhow::Result<()> {
        use crate::trace::{CallRecord, Entry, ResultRecord, UserText, parse_records};
        use std::{fs, path::PathBuf, process::Stdio, time::Duration};
        use tokio::process::Command;

        if std::env::var("UZDA_E2E").as_deref() != Ok("1") {
            eprintln!("skipped: set UZDA_E2E=1 to run against the configured provider");
            return Ok(());
        }
        let binary = std::env::var_os("UZDA_E2E_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("target/release/uzda"));
        anyhow::ensure!(
            binary.is_file(),
            "release binary not found: {}",
            binary.display()
        );

        let root = std::env::temp_dir().join(format!("uzda-real-e2e-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("schemas"))?;
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(root.clone());
        fs::write(
            root.join("harness.yaml"),
            r#"models:
  - name: default
    url: http://localhost:9931/v1
    id: default
    params: {temperature: 0, reasoning: false}
cmds:
  - name: count_terms
    run: python3 -c 'import json,sys; a=json.loads(sys.argv[1]); print(a["text"].casefold().count(a["term"].casefold()))' {args}
    schema: null
  - name: library_evidence
    run: python3 -c 'import json; print(json.dumps([]))' {args}
    schema: null
  - name: check_library
    run: python3 -c 'import json; print(json.dumps({"higher_share":"east"}))' {args}
    schema: null
prompts:
  - name: collect
    text: Use count_terms for the supplied excerpt and report its count.
  - name: verify
    text: Call check_library with the proposed result.
  - name: report
    text: Report the verified result.
stages:
  - name: evidence
    prompt: [collect]
    calls: [count_terms, library_evidence]
    next: [verify]
  - name: verify
    prompt: [verify]
    calls: [check_library]
    next: [report]
  - name: report
    prompt: [report]
budget: {turns: 8, time: 90}
"#,
        )?;
        let child = Command::new(binary)
                .args(["run", "harness.yaml", "--query", "Count the word error in this text: error warning error. Use the tool and report the count."])
                .current_dir(&root)
                .env("HOME", &root)
                .env("NO_PROXY", "127.0.0.1,localhost")
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()?;
        let output =
            tokio::time::timeout(Duration::from_secs(120), child.wait_with_output()).await??;
        anyhow::ensure!(
            output.status.success(),
            "real run failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        anyhow::ensure!(
            String::from_utf8_lossy(&output.stdout).contains('2'),
            "unexpected answer: {}",
            String::from_utf8_lossy(&output.stdout)
        );

        let traces = fs::read_dir(root.join(".uzda/traces"))?.collect::<Result<Vec<_>, _>>()?;
        anyhow::ensure!(
            traces.len() == 1,
            "expected one trace, found {}",
            traces.len()
        );
        let text = fs::read_to_string(traces[0].path())?;
        let entries = parse_records(&text).map_err(|e| anyhow::anyhow!(e))?;
        anyhow::ensure!(entries.iter().any(|entry| matches!(entry, Entry::User(UserText::Plain(text)) if text.contains("Count the word error"))), "trace lacks the user request");
        anyhow::ensure!(
                entries
                    .iter()
                    .any(|entry| matches!(entry, Entry::Call(CallRecord::Structured { name, .. }) if name == "count_terms")),
                "trace lacks the count_terms call: {text}"
            );
        anyhow::ensure!(entries.iter().any(|entry| matches!(entry, Entry::Result(ResultRecord::Structured { ok: true, output, .. }) if output.trim() == "2")), "trace lacks a successful count_terms result: {text}");
        anyhow::ensure!(
            entries
                .iter()
                .any(|entry| matches!(entry, Entry::Model(answer) if answer.contains("2"))),
            "trace lacks the final model answer: {text}"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "long real provider session; run with UZDA_E2E=1"]
    async fn real_provider_builds_and_tests_rust_project() -> anyhow::Result<()> {
        use crate::trace::{CallRecord, Entry, ResultRecord, UserText, parse_records};
        use std::{fs, path::PathBuf, process::Stdio, time::Duration};
        use tokio::process::Command;

        if std::env::var("UZDA_E2E").as_deref() != Ok("1") {
            eprintln!("skipped: set UZDA_E2E=1 to run the long real-provider session");
            return Ok(());
        }
        let binary = std::env::var_os("UZDA_E2E_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("target/release/uzda"));
        anyhow::ensure!(
            binary.is_file(),
            "release binary not found: {}",
            binary.display()
        );

        let root = std::env::temp_dir().join(format!("uzda-rust-e2e-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("schemas"))?;
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(root.clone());
        let schema = |name: &str, body: &str| -> anyhow::Result<()> {
            let lines = body.lines().collect::<Vec<_>>();
            let indent = lines
                .iter()
                .skip(1)
                .filter(|line| !line.trim().is_empty())
                .map(|line| line.len() - line.trim_start().len())
                .min()
                .unwrap_or(0);
            let normalized = lines
                .iter()
                .enumerate()
                .map(|(index, line)| {
                    if index == 0 {
                        (*line).to_owned()
                    } else {
                        line.get(indent..).unwrap_or("").to_owned()
                    }
                })
                .collect::<Vec<_>>()
                .join("\n");
            fs::write(root.join("schemas").join(name), normalized)?;
            Ok(())
        };
        schema(
            "write.yaml",
            r#"$schema: https://json-schema.org/draft/2020-12/schema
                type: object
                additionalProperties: false
                required:
                  - path
                  - content
                properties:
                  path:
                    type: string
                    enum:
                      - Cargo.toml
                      - src/lib.rs
                      - src/main.rs
                      - tests/cli.rs
                  content:
                    type: string
                    maxLength: 20000
            "#,
        )?;
        schema(
            "manifest.yaml",
            r#"$schema: https://json-schema.org/draft/2020-12/schema
                type: object
                additionalProperties: false
                required:
                  - manifest
                properties:
                  manifest:
                    type: string
                    pattern: '^project/Cargo.toml$'
            "#,
        )?;
        let helper = r#"import pathlib, sys

root = pathlib.Path('.')
command, relative = sys.argv[1], sys.argv[2]
path = (root / relative).resolve()
if not relative.startswith('project/'):
    relative = 'project/' + relative
path = (root / relative).resolve()
if root.resolve() not in path.parents and path != root.resolve():
    raise SystemExit('path escapes workspace')
if command == 'write':
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(sys.argv[3], encoding='utf-8')
    print(f'wrote {relative}')
else:
    raise SystemExit('unknown command')
"#;
        fs::write(root.join("e2e_tools.py"), helper)?;
        fs::write(
            root.join("harness.yaml"),
            r#"models:
  - name: default
    url: http://localhost:9931/v1
    id: default
    params: {temperature: 0, reasoning: false}
cmds:
  - name: write_file
    run: python3 e2e_tools.py write {path} {content}
    desc: Write one project file in the workspace. Use this to create or repair Rust source.
    schema: !include schemas/write.yaml
    timeout: 10s
  - name: cargo_check
    run: sh -c 'cd project && cargo check'
    desc: Run cargo check for the generated project and report compiler diagnostics.
    schema: null
    timeout: 60s
  - name: cargo_test
    run: sh -c 'cd project && cargo test'
    desc: Run the generated project's tests. This is the final acceptance check.
    schema: null
    timeout: 60s
prompts:
  - name: build
    text: |
      You are operating a real Rust workspace through tools. Build a small useful Rust CLI project named rust-e2e in project/.
      The program reads one line from stdin, counts whitespace-separated words, and prints exactly `words: N`.
      Implement count_words(text: &str) -> usize as `text.split_whitespace().count()`. No third-party crates.
      Files to create with write_file, passing path and content, one call per file:
      - project/Cargo.toml with [package] name = "rust-e2e", edition = "2021", and both a lib and a bin.
      - project/src/lib.rs: pub fn count_words(text: &str) -> usize { text.split_whitespace().count() }
      - project/src/main.rs: read stdin with std::io::read_to_string(std::io::stdin()).unwrap_or_default(), call count_words, print "words: {n}".
      - project/tests/cli.rs: #[test] fn test_count_words() that asserts count_words("hello there world") == 3.
      Then run cargo_check. If it reports an error, read the diagnostics and repair files with write_file.
      When cargo_check succeeds, run cargo_test and repair any failing test. cargo_test must exit 0.
      Do not claim success from your own reasoning; rely on the cargo_test result. Keep it minimal and dependency-free.
stages:
  - name: build
    desc: Build and verify a Rust CLI in the workspace.
    model: default
    prompt: [build]
    calls: [write_file, cargo_check, cargo_test]
    history: {percent: 30}
    finish: true
budget: {turns: 30, time: 300}
"#,
        )?;
        let query = "Create and verify the Rust CLI now. Use all required tools and keep iterating on failures.";
        let child = Command::new(binary)
            .args(["run", "harness.yaml", "--query", query])
            .current_dir(&root)
            .env("HOME", &root)
            .env("NO_PROXY", "127.0.0.1,localhost")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let output =
            tokio::time::timeout(Duration::from_secs(360), child.wait_with_output()).await??;
        anyhow::ensure!(
            output.status.success(),
            "long run failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let project = root.join("project");
        anyhow::ensure!(
            project.join("Cargo.toml").is_file(),
            "Cargo.toml was not created"
        );
        anyhow::ensure!(
            project.join("src/lib.rs").is_file(),
            "lib.rs was not created"
        );
        anyhow::ensure!(
            project.join("src/main.rs").is_file(),
            "main.rs was not created"
        );
        anyhow::ensure!(
            project.join("tests/cli.rs").is_file(),
            "integration test was not created"
        );
        let check = Command::new("cargo")
            .args(["test", "--manifest-path", "project/Cargo.toml"])
            .current_dir(&root)
            .output()
            .await?;
        anyhow::ensure!(
            check.status.success(),
            "generated project fails independently: {}",
            String::from_utf8_lossy(&check.stderr)
        );
        let run = Command::new("cargo")
            .args(["run", "--quiet", "--manifest-path", "project/Cargo.toml"])
            .current_dir(&root)
            .env("UZDA_E2E_INPUT", "hello world")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let mut run = run;
        if let Some(mut stdin) = run.stdin.take() {
            use tokio::io::AsyncWriteExt;
            stdin.write_all(b"hello world\\n").await?;
        }
        let run = run.wait_with_output().await?;
        anyhow::ensure!(
            run.status.success() && String::from_utf8_lossy(&run.stdout).trim() == "words: 2",
            "generated binary produced unexpected output: {}\\nstderr: {}",
            String::from_utf8_lossy(&run.stdout),
            String::from_utf8_lossy(&run.stderr)
        );

        let traces = fs::read_dir(root.join(".uzda/traces"))?.collect::<Result<Vec<_>, _>>()?;
        anyhow::ensure!(
            traces.len() == 1,
            "expected one long-session trace, found {}",
            traces.len()
        );
        let text = fs::read_to_string(traces[0].path())?;
        let entries = parse_records(&text).map_err(|e| anyhow::anyhow!(e))?;
        let calls = entries
            .iter()
            .filter_map(|entry| match entry {
                Entry::Call(CallRecord::Structured { name, .. }) => Some(name.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>();
        anyhow::ensure!(
            calls.contains(&"write_file"),
            "long session never wrote a file: {text}"
        );
        anyhow::ensure!(
            calls.contains(&"cargo_check"),
            "long session never ran cargo check: {text}"
        );
        anyhow::ensure!(
            calls.contains(&"cargo_test"),
            "long session never ran cargo test: {text}"
        );
        anyhow::ensure!(entries.iter().any(|entry| matches!(entry, Entry::Result(ResultRecord::Structured { name, ok: true, output, .. }) if name == "cargo_test" && output.contains("test result: ok"))), "trace lacks successful cargo_test output: {text}");
        anyhow::ensure!(entries.iter().any(|entry| matches!(entry, Entry::Model(answer) if answer.to_ascii_lowercase().contains("cargo_test") || answer.to_ascii_lowercase().contains("created"))), "trace lacks a final model summary: {text}");
        anyhow::ensure!(entries.iter().any(|entry| matches!(entry, Entry::User(UserText::Plain(text)) if text.contains("Create and verify the Rust CLI"))), "trace lacks the initial request");
        Ok(())
    }

    #[test]
    #[ignore = "manual release benchmark"]
    fn benchmark_terminal_renderer() {
        let started = Instant::now();
        let mut renderer = ToolRenderer::default();
        let mut sink = std::io::sink();
        for id in 0..10_000 {
            renderer
                .event(
                    crate::exec::LiveEvent::Start {
                        id,
                        name: "run".into(),
                        argv: vec!["printf".into(), "hello world".into()],
                        parallel: true,
                    },
                    &mut sink,
                )
                .unwrap();
            renderer
                .event(
                    crate::exec::LiveEvent::Bytes {
                        id,
                        stream: 0,
                        bytes: b"hello\n".to_vec(),
                    },
                    &mut sink,
                )
                .unwrap();
            renderer
                .event(
                    crate::exec::LiveEvent::End {
                        id,
                        status: "exit 0".into(),
                        elapsed: std::time::Duration::from_millis(1),
                    },
                    &mut sink,
                )
                .unwrap();
        }
        eprintln!("terminal_renderer: 10000 calls in {:?}", started.elapsed());
    }
}
