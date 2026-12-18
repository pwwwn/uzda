fn plain_ok(s: &str) -> bool {
    if s.is_empty() || s.trim() != s || s.contains('\n') {
        return false;
    }
    if s.chars().any(|c| c.is_control() || block_control(c)) {
        return false;
    }
    if s.starts_with([
        '-', '?', ':', ',', '[', ']', '{', '}', '#', '&', '*', '!', '|', '>', '\'', '"', '%', '@',
        '`', '.', '=',
    ]) {
        return false;
    }
    if s.contains(": ") || s.ends_with(':') || s.contains(" #") {
        return false;
    }
    if s.as_bytes()
        .windows(2)
        .any(|w| w[0] == b':' && w[1].is_ascii_digit())
    {
        return false;
    }
    let low = s.to_ascii_lowercase();
    if matches!(
        low.as_str(),
        "true"
            | "false"
            | "null"
            | "yes"
            | "no"
            | "on"
            | "off"
            | "y"
            | "n"
            | "~"
            | ".inf"
            | "-.inf"
            | ".nan"
    ) {
        return false;
    }
    if low.starts_with("0x") || low.starts_with("0o") || low.starts_with("0b") {
        return false;
    }
    if s.parse::<f64>().is_ok() || s.chars().all(|c| c.is_ascii_digit() || c == '_') {
        return false;
    }
    true
}

pub fn quote(s: &str) -> String {
    let j = serde_json::to_string(s).expect("a string always serializes");
    escape_separators(&j)
}

pub fn escape_separators(j: &str) -> String {
    let special = |c: char| {
        matches!(
            c,
            '\u{7f}'..='\u{9f}' | '\u{2028}' | '\u{2029}' | '\u{feff}' | '\u{fffe}' | '\u{ffff}'
        )
    };
    if !j.chars().any(special) {
        return j.to_owned();
    }
    let mut out = String::with_capacity(j.len());
    for c in j.chars() {
        if special(c) {
            out.push_str(&format!("\\u{:04x}", c as u32));
        } else {
            out.push(c);
        }
    }
    out
}

pub fn block_control(c: char) -> bool {
    (c.is_control() && !matches!(c, '\n' | '\t'))
        || matches!(
            c,
            '\u{2028}' | '\u{2029}' | '\u{feff}' | '\u{fffe}' | '\u{ffff}'
        )
}

pub fn key(s: &str) -> std::borrow::Cow<'_, str> {
    if s.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        && plain_ok(s)
    {
        s.into()
    } else {
        quote(s).into()
    }
}

pub fn scalar(s: &str, indent: usize) -> String {
    let long = s.len() > crate::budget::TRACE_INLINE_CHARS
        && s.chars().nth(crate::budget::TRACE_INLINE_CHARS).is_some();
    if !long && plain_ok(s) {
        return s.to_owned();
    }
    if (long || s.contains('\n')) && !s.chars().any(block_control) && s.bytes().any(|b| b != b'\n')
    {
        let (head, body) = match s.strip_suffix('\n') {
            Some(b) if b.ends_with('\n') => ("|+", b),
            Some(b) => ("|", b),
            None => ("|-", s),
        };
        let pad = " ".repeat(indent);
        let mut out = head.to_owned();
        if s.starts_with([' ', '\t', '\n']) {
            // Trace keys are indented two columns less than their block contents.
            out.push('2');
        }
        for line in body.split('\n') {
            out.push('\n');
            out.push_str(&pad);
            out.push_str(line);
        }
        out
    } else {
        quote(s)
    }
}
