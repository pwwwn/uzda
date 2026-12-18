use serde_json::{Map, Value};
use std::str::Chars;

pub fn val_str(v: &Value) -> String {
    v.as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| v.to_string())
}

pub fn args_line(args: &Map<String, Value>) -> Result<String, String> {
    let v = if let Some(v) = args.get("args") {
        Some(v)
    } else if args.len() == 1 {
        args.values().next()
    } else if args.is_empty() {
        None
    } else {
        return Err("expected args: a single argument string".to_string());
    };
    match v {
        None => Ok(String::new()),
        Some(Value::String(s)) => Ok(s.clone()),
        Some(v @ (Value::Number(_) | Value::Bool(_))) => Ok(v.to_string()),
        Some(_) => Err("args: expected a string".to_string()),
    }
}

fn quoted(it: &mut Chars<'_>, delim: char) -> Result<String, String> {
    let mut out = String::new();
    while let Some(c) = it.next() {
        if c == delim {
            return Ok(out);
        }
        if c == '\\' && delim == '"' {
            match it.next() {
                Some(e @ ('"' | '\\')) => out.push(e),
                Some(e) => {
                    out.push('\\');
                    out.push(e);
                }
                None => break,
            }
        } else {
            out.push(c);
        }
    }
    Err(format!("unterminated {delim} quote in args"))
}

pub fn split_args(s: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut has = false;
    let mut it = s.chars();
    while let Some(c) = it.next() {
        match c {
            ' ' | '\t' | '\n' | '\r' => {
                if has {
                    out.push(std::mem::take(&mut cur));
                    has = false;
                }
            }
            '\'' | '"' => {
                has = true;
                cur.push_str(&quoted(&mut it, c)?);
            }
            '\\' => {
                has = true;
                cur.push(
                    it.next()
                        .ok_or_else(|| "trailing backslash in args".to_string())?,
                );
            }
            c => {
                has = true;
                cur.push(c);
            }
        }
    }
    if has {
        out.push(cur);
    }
    Ok(out)
}
