use crate::budget::MAX_OUTPUT;
use crate::manifest::{Kind, Param, ReqDef, SchemaSpec, valid_name};
use anyhow::{Context, bail};
use reqwest::{Method, Url};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::time::Duration;

const MAX_RAW_BODY: usize = 1024 * 1024;

#[derive(Clone)]
pub struct Req {
    method: Method,
    url: String,
    headers: BTreeMap<String, String>,
    body: Option<Map<String, Value>>,
    text: Option<String>,
    rows: Option<String>,
    pick: BTreeMap<String, String>,
    limit: Option<usize>,
    truncate: Option<usize>,
    pub timeout: Duration,
    pub params: Vec<Param>,
    pub desc: String,
}

pub struct Result {
    pub status: String,
    pub output: String,
}

pub fn compile(def: &ReqDef, dir: &Path) -> anyhow::Result<Req> {
    let methods = [
        ("get", &def.get, Method::GET),
        ("post", &def.post, Method::POST),
        ("put", &def.put, Method::PUT),
        ("patch", &def.patch, Method::PATCH),
        ("delete", &def.delete, Method::DELETE),
    ];
    let methods: Vec<_> = methods
        .into_iter()
        .filter(|(_, url, _)| url.is_some())
        .collect();
    if methods.len() != 1 {
        bail!(
            "reqs[{}]: specify exactly one of get/post/put/patch/delete",
            def.name
        );
    }
    if def.body.is_some() && def.text.is_some() {
        bail!("reqs[{}]: body and text are mutually exclusive", def.name);
    }
    let (method_name, url, method) = methods.into_iter().next().expect("one method");
    let url = url.as_ref().expect("selected URL").clone();

    validate_template_braces(&url).with_context(|| format!("reqs[{}].{method_name}", def.name))?;
    validate_url_template(&url).with_context(|| format!("reqs[{}].{method_name}", def.name))?;
    if let Some(rows) = &def.rows {
        validate_path(rows).with_context(|| format!("reqs[{}].rows", def.name))?;
    }
    let mut outputs = HashSet::new();
    for (name, path) in &def.pick {
        if !valid_name(name) || !outputs.insert(name) {
            bail!(
                "reqs[{}].pick: invalid or duplicate output name {name:?}",
                def.name
            );
        }
        validate_path(path).with_context(|| format!("reqs[{}].pick[{name}]", def.name))?;
    }
    if def.pick.contains_key("name") {
        bail!("reqs[{}].pick: output name `name` is reserved", def.name);
    }
    if def.limit == Some(0) || def.truncate == Some(0) || def.timeout.is_zero() {
        bail!(
            "reqs[{}]: limit, truncate, and timeout must be positive",
            def.name
        );
    }
    for template in request_templates(&url, def) {
        if placeholders(template).any(|p| p.starts_with("env:")) {
            bail!(
                "reqs[{}]: environment placeholders are only allowed in headers",
                def.name
            );
        }
    }
    for (name, value) in &def.headers {
        validate_template_braces(value)
            .with_context(|| format!("reqs[{}].headers[{name}]", def.name))?;
        if name.is_empty() || name.bytes().any(|c| c <= b' ' || c == b':' || c >= 127) {
            bail!("reqs[{}].headers: invalid header name", def.name);
        }
        if def
            .headers
            .keys()
            .any(|other| other != name && other.eq_ignore_ascii_case(name))
        {
            bail!(
                "reqs[{}].headers: duplicate header name ignoring case",
                def.name
            );
        }
        if placeholders(value).any(|p| !p.starts_with("env:")) {
            bail!(
                "reqs[{}].headers[{name}]: only environment placeholders are allowed",
                def.name
            );
        }
        for env in placeholders(value).filter(|p| p.starts_with("env:")) {
            let key = env.strip_prefix("env:").unwrap_or_default();
            if !key.starts_with("UZDA_REQ_") || key.len() <= "UZDA_REQ_".len() || !valid_name(key) {
                bail!(
                    "reqs[{}].headers[{name}]: environment names must use UZDA_REQ_*",
                    def.name
                );
            }
        }
        if value.contains("{env:") && !placeholders(value).any(|p| p.starts_with("env:")) {
            bail!(
                "reqs[{}].headers[{name}]: malformed environment placeholder",
                def.name
            );
        }
    }
    let params = match &def.schema {
        Some(SchemaSpec::Inline(schema)) => {
            crate::harness::validate_req_schema(schema.clone(), &def.name)?
        }
        Some(SchemaSpec::Path(path)) => {
            let file = crate::include::read_ref(dir, path)?;
            let file = file
                .canonicalize()
                .with_context(|| file.display().to_string())?;
            let text = crate::include::read(&file, crate::budget::MAX_INCLUDES)?;
            let root = file.parent().context("schema has no parent directory")?;
            let schema: crate::manifest::ObjectSchema = crate::include::parse(&text, root, &file)?;
            crate::harness::validate_req_schema(schema, &def.name)?
        }
        None => {
            let mut names = HashSet::new();
            for template in request_templates(&url, def) {
                for name in placeholders(template) {
                    if name.starts_with("env:") {
                        continue;
                    }
                    if !valid_name(name) {
                        bail!("reqs[{}]: invalid placeholder {{{name}}}", def.name);
                    }
                    names.insert(name.to_owned());
                }
            }
            let mut names: Vec<_> = names.into_iter().collect();
            names.sort();
            names
                .into_iter()
                .map(|name| Param {
                    name,
                    desc: String::new(),
                    kind: Kind::Str,
                    required: true,
                    default: None,
                    enum_values: None,
                    pattern: None,
                    max_length: None,
                })
                .collect()
        }
    };
    let param_names: HashSet<_> = params.iter().map(|p| p.name.as_str()).collect();
    for template in request_templates(&url, def) {
        for name in placeholders(template).filter(|p| !p.starts_with("env:")) {
            if !param_names.contains(name) {
                bail!("reqs[{}]: unknown placeholder {{{name}}}", def.name);
            }
        }
    }
    crate::harness::validate_req_params(&params, &def.name)?;
    let mut headers = def.headers.clone();
    if (def.body.is_some() || def.text.is_some())
        && !headers
            .keys()
            .any(|name| name.eq_ignore_ascii_case("content-type"))
    {
        headers.insert(
            "Content-Type".into(),
            if def.body.is_some() {
                "application/json"
            } else {
                "text/plain"
            }
            .into(),
        );
    }
    Ok(Req {
        method,
        url,
        headers,
        body: def.body.clone(),
        text: def.text.clone(),
        rows: def.rows.clone(),
        pick: def.pick.clone(),
        limit: def.limit,
        truncate: def.truncate,
        timeout: def.timeout,
        params,
        desc: def.desc.clone(),
    })
}

fn request_templates<'a>(url: &'a str, def: &'a ReqDef) -> Vec<&'a str> {
    let mut out = vec![url];

    if let Some(text) = &def.text {
        out.push(text);
    }
    if let Some(body) = &def.body {
        fn collect<'a>(value: &'a Value, out: &mut Vec<&'a str>) {
            match value {
                Value::String(s) => out.push(s),
                Value::Array(a) => a.iter().for_each(|v| collect(v, out)),
                Value::Object(m) => m.values().for_each(|v| collect(v, out)),
                _ => {}
            }
        }
        body.values().for_each(|v| collect(v, &mut out));
    }
    out
}

fn validate_template_braces(template: &str) -> anyhow::Result<()> {
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        if rest[..open].contains('}') {
            bail!("unmatched closing brace in template");
        }
        let after = &rest[open + 1..];
        let close = after.find('}').context("unclosed placeholder")?;
        let name = &after[..close];
        if name.is_empty() || name.contains('{') {
            bail!("invalid placeholder {{{name}}}");
        }
        rest = &after[close + 1..];
    }
    if rest.contains('}') {
        bail!("unmatched closing brace in template");
    }
    Ok(())
}

fn placeholders(s: &str) -> impl Iterator<Item = &str> {
    let mut rest = s;
    std::iter::from_fn(move || {
        loop {
            let open = rest.find('{')?;
            let after = &rest[open + 1..];
            let close = after.find('}')?;
            let name = &after[..close];
            rest = &after[close + 1..];
            if valid_name(name) || name.starts_with("env:") {
                return Some(name);
            }
        }
    })
}

fn validate_url_template(template: &str) -> anyhow::Result<()> {
    if template.contains("{env:") {
        bail!("environment placeholders are only allowed in headers");
    }
    let scheme_end = template
        .find("://")
        .context("URL must have a literal scheme and host")?
        + 3;
    let authority_end = template[scheme_end..]
        .find(['/', '?', '#'])
        .map_or(template.len(), |n| scheme_end + n);
    if template[scheme_end..authority_end].contains(['{', '}']) {
        bail!("URL scheme and host must be literals");
    }
    let sanitized = replace_holes(template, |_| Ok("uzda-placeholder".to_owned()), false)?;
    let parsed = Url::parse(&sanitized)?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host().is_none()
        || parsed.username() != ""
        || parsed.password().is_some()
    {
        bail!("URL must be an HTTP(S) URL with a literal host and no userinfo");
    }
    Ok(())
}

fn encode_component(s: &str) -> String {
    let mut out = String::new();
    for byte in s.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn replace_holes<F>(template: &str, mut value: F, url: bool) -> anyhow::Result<String>
where
    F: FnMut(&str) -> anyhow::Result<String>,
{
    let mut out = String::new();
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        out.push_str(&rest[..open]);
        let after = &rest[open + 1..];
        let Some(close) = after.find('}') else {
            out.push_str(&rest[open..]);
            return Ok(out);
        };
        let name = &after[..close];
        if !valid_name(name) && !name.starts_with("env:") {
            out.push('{');
            rest = after;
            continue;
        }
        let replacement = value(name)?;
        if url {
            let prefix = &out;
            let authority_end = prefix
                .find("://")
                .map(|i| i + 3)
                .and_then(|i| prefix[i..].find(['/', '?', '#']).map(|n| i + n));
            if authority_end.is_none() {
                bail!("placeholder in URL host is forbidden");
            }
            out.push_str(&encode_component(&replacement));
        } else {
            out.push_str(&replacement);
        }
        rest = &after[close + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

fn arg_string(args: &Map<String, Value>, name: &str, param: &Param) -> anyhow::Result<String> {
    let value = args
        .get(name)
        .or(param.default.as_ref())
        .with_context(|| format!("missing required argument {name:?}"))?;
    if !param.kind.matches(value) {
        bail!("argument {name:?}: expected {}", param.kind.label());
    }
    Ok(match value {
        Value::String(s) => s.clone(),
        _ => value.to_string(),
    })
}

fn fill_json(
    value: &mut Value,
    args: &Map<String, Value>,
    params: &[Param],
    raw: &str,
) -> anyhow::Result<()> {
    match value {
        Value::String(text) => {
            if let Some(name) = exact_placeholder(text).map(str::to_owned)
                && let Some(param) = params.iter().find(|p| p.name == name)
            {
                let replacement = args
                    .get(&name)
                    .or(param.default.as_ref())
                    .cloned()
                    .with_context(|| format!("missing required argument {name:?}"))?;
                if !param.kind.matches(&replacement) {
                    bail!("argument {name:?}: expected {}", param.kind.label());
                }
                *value = replacement;
                return Ok(());
            }
            *text = interpolate(text, args, params, raw)?;
        }
        Value::Array(values) => {
            for value in values {
                fill_json(value, args, params, raw)?;
            }
        }
        Value::Object(values) => {
            for value in values.values_mut() {
                fill_json(value, args, params, raw)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn exact_placeholder(s: &str) -> Option<&str> {
    s.strip_prefix('{')?.strip_suffix('}')
}
fn interpolate(
    s: &str,
    args: &Map<String, Value>,
    params: &[Param],
    _raw: &str,
) -> anyhow::Result<String> {
    replace_holes(
        s,
        |name| {
            let param = params
                .iter()
                .find(|p| p.name == name)
                .with_context(|| format!("unknown placeholder {{{name}}}"))?;
            arg_string(args, name, param)
        },
        false,
    )
}

fn validate_args(args: &Map<String, Value>, params: &[Param]) -> anyhow::Result<()> {
    for key in args.keys() {
        if !params.iter().any(|p| p.name == key.as_str()) {
            bail!("unknown argument {key:?}");
        }
    }
    for param in params {
        if param.required && param.default.is_none() && !args.contains_key(&param.name) {
            bail!("missing required argument {:?}", param.name);
        }
        if let Some(value) = args.get(&param.name) {
            if !param.kind.matches(value) {
                bail!("argument {:?}: expected {}", param.name, param.kind.label());
            }
            if let Some(values) = &param.enum_values
                && !values.contains(value)
            {
                bail!("argument {:?}: value is not in enum", param.name);
            }
            if let Some(max) = param.max_length
                && value.as_str().is_some_and(|s| s.chars().count() > max)
            {
                bail!("argument {:?}: exceeds maxLength {max}", param.name);
            }
            if let (Some(pattern), Some(text)) = (&param.pattern, value.as_str()) {
                let pattern = crate::pattern::compile(pattern)
                    .map_err(|e| anyhow::anyhow!("argument {:?}: {e}", param.name))?;
                if !pattern.is_match(text).unwrap_or(false) {
                    bail!("argument {:?}: does not match pattern", param.name);
                }
            }
        }
    }
    Ok(())
}

fn resolve_env_headers(
    headers: &BTreeMap<String, String>,
) -> anyhow::Result<reqwest::header::HeaderMap> {
    let mut out = reqwest::header::HeaderMap::new();
    for (name, template) in headers {
        let value = replace_holes(
            template,
            |hole| {
                let env = hole
                    .strip_prefix("env:")
                    .context("only env placeholders are allowed in headers")?;
                std::env::var(env)
                    .with_context(|| format!("required environment variable {env} is not set"))
            },
            false,
        )?;
        for env in placeholders(template).filter_map(|p| p.strip_prefix("env:")) {
            if std::env::var_os(env).is_none() {
                bail!("required environment variable {env} is not set");
            }
        }
        let name = reqwest::header::HeaderName::from_bytes(name.as_bytes())?;
        let value = reqwest::header::HeaderValue::from_str(&value)?;
        out.insert(name, value);
    }
    Ok(out)
}

impl Req {
    pub async fn execute(&self, client: &reqwest::Client, args: &Map<String, Value>) -> Result {
        match self.execute_inner(client, args).await {
            Ok(result) => result,
            Err((status, message)) => Result {
                status,
                output: message,
            },
        }
    }

    async fn execute_inner(
        &self,
        client: &reqwest::Client,
        args: &Map<String, Value>,
    ) -> std::result::Result<Result, (String, String)> {
        validate_args(args, &self.params).map_err(|e| ("warn".into(), e.to_string()))?;
        let built =
            (|| -> anyhow::Result<(String, reqwest::header::HeaderMap, Option<Vec<u8>>)> {
                let url = replace_holes(
                    &self.url,
                    |name| {
                        let param = self
                            .params
                            .iter()
                            .find(|p| p.name == name)
                            .with_context(|| format!("unknown placeholder {{{name}}}"))?;
                        arg_string(args, name, param)
                    },
                    true,
                )?;
                let headers = resolve_env_headers(&self.headers)?;
                let body = if let Some(body) = &self.body {
                    let mut value = Value::Object(body.clone());
                    fill_json(&mut value, args, &self.params, "")?;
                    Some(serde_json::to_vec(&value)?)
                } else {
                    self.text
                        .as_ref()
                        .map(|text| {
                            interpolate(text, args, &self.params, "").map(String::into_bytes)
                        })
                        .transpose()?
                };
                Ok((url, headers, body))
            })()
            .map_err(|e| ("warn".into(), e.to_string()))?;
        let (mut url, headers, body) = built;
        let initial = Url::parse(&url).map_err(|e| ("warn".into(), e.to_string()))?;
        let initial_host = initial.host_str().unwrap_or_default().to_ascii_lowercase();
        let started = std::time::Instant::now();
        for redirect in 0..=3 {
            let remaining = self.timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(("timeout".into(), "request timed out".into()));
            }
            let mut request = client
                .request(self.method.clone(), &url)
                .headers(headers.clone())
                .timeout(remaining);
            if let Some(body) = &body {
                request = request.body(body.clone());
            }
            let response = request.send().await.map_err(|e| {
                if e.is_timeout() {
                    ("timeout".into(), "request timed out".into())
                } else if e.is_connect() && format!("{e:#}").to_ascii_lowercase().contains("dns") {
                    (
                        "dns_error".into(),
                        format!("request DNS lookup failed: {e}"),
                    )
                } else {
                    ("warn".into(), format!("request failed: {e}"))
                }
            })?;
            let status = response.status();
            if status.is_redirection()
                && let Some(location) = response
                    .headers()
                    .get(reqwest::header::LOCATION)
                    .and_then(|v| v.to_str().ok())
            {
                if redirect == 3 {
                    return Err(("redirect_blocked".into(), "redirect limit exceeded".into()));
                }
                let next = response
                    .url()
                    .join(location)
                    .map_err(|e| ("redirect_blocked".into(), e.to_string()))?;
                if next.host_str().unwrap_or_default().to_ascii_lowercase() != initial_host {
                    return Err((
                        "redirect_blocked".into(),
                        "cross-origin redirect blocked".into(),
                    ));
                }
                url = next.to_string();
                continue;
            }
            let mut response = response;
            let mut bytes = Vec::with_capacity(MAX_RAW_BODY.min(16 * 1024));
            while let Some(chunk) = response.chunk().await.map_err(|e| {
                if e.is_timeout() {
                    ("timeout".into(), "response read timed out".into())
                } else {
                    ("warn".into(), format!("response read failed: {e}"))
                }
            })? {
                let remaining = MAX_RAW_BODY.saturating_add(1).saturating_sub(bytes.len());
                bytes.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
                if bytes.len() > MAX_RAW_BODY {
                    return Err(("warn".into(), "response body exceeds 1 MiB limit".into()));
                }
            }
            let output = if self.pick.is_empty() && self.rows.is_none() {
                String::from_utf8_lossy(&bytes).into_owned()
            } else {
                project(&bytes, self.rows.as_deref(), &self.pick, self.limit).map_err(|e| {
                    let status = if e == "rows_not_array" {
                        "warn"
                    } else {
                        "not_json"
                    };
                    (status.into(), e)
                })?
            };

            let output =
                truncate_chars(output, self.truncate.unwrap_or(MAX_OUTPUT).min(MAX_OUTPUT));
            return Ok(Result {
                status: status.as_u16().to_string(),
                output,
            });
        }
        Err(("redirect_blocked".into(), "redirect limit exceeded".into()))
    }
}

fn truncate_chars(mut text: String, max: usize) -> String {
    if text.len() <= max {
        return text;
    }
    let marker = "…[truncated]";
    if max <= marker.len() {
        let mut end = max.min(text.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
        return text;
    }
    let mut end = max - marker.len();
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text.push_str(marker);
    text
}

#[derive(Clone)]
enum Step {
    Key(String),
    Index(usize),
    Each,
}
fn validate_path(path: &str) -> anyhow::Result<()> {
    if path.is_empty() || path.contains(['$', '*', '?']) || path.contains("..") {
        bail!("unsupported structural path {path:?}");
    }
    parse_path(path).map(|_| ())
}
fn parse_path(path: &str) -> anyhow::Result<Vec<Step>> {
    let chars: Vec<char> = path.chars().collect();
    let mut steps = Vec::new();
    let mut i = 0;
    loop {
        let start = i;
        while i < chars.len()
            && (chars[i].is_ascii_alphanumeric() || chars[i] == '_' || chars[i] == '-')
        {
            i += 1;
        }
        if i == start {
            bail!("invalid path {path:?}");
        }
        steps.push(Step::Key(chars[start..i].iter().collect()));
        while i < chars.len() && chars[i] == '[' {
            let end = chars[i + 1..]
                .iter()
                .position(|c| *c == ']')
                .map(|n| i + 1 + n)
                .context("unclosed path index")?;
            let index: String = chars[i + 1..end].iter().collect();
            if index.is_empty() {
                steps.push(Step::Each);
            } else {
                steps.push(Step::Index(
                    index
                        .parse()
                        .context("path index must be nonnegative integer")?,
                ));
            }
            i = end + 1;
        }
        if i == chars.len() {
            break;
        }
        if chars[i] != '.' {
            bail!("invalid path {path:?}");
        }
        i += 1;
        if i == chars.len() {
            bail!("invalid path {path:?}");
        }
    }
    Ok(steps)
}
fn select(value: &Value, steps: &[Step]) -> Value {
    if steps.is_empty() {
        return value.clone();
    }
    match &steps[0] {
        Step::Key(key) => value
            .get(key)
            .map(|v| select(v, &steps[1..]))
            .unwrap_or(Value::Null),
        Step::Index(index) => value
            .get(*index)
            .map(|v| select(v, &steps[1..]))
            .unwrap_or(Value::Null),
        Step::Each => match value.as_array() {
            Some(items) => Value::Array(items.iter().map(|v| select(v, &steps[1..])).collect()),
            None => Value::Null,
        },
    }
}
fn project(
    bytes: &[u8],
    rows: Option<&str>,
    pick: &BTreeMap<String, String>,
    limit: Option<usize>,
) -> std::result::Result<String, String> {
    let root: Value =
        serde_json::from_slice(bytes).map_err(|_| "response is not valid JSON".to_owned())?;
    let paths: Vec<_> = pick
        .iter()
        .map(|(name, path)| Ok((name, parse_path(path).map_err(|e| e.to_string())?)))
        .collect::<std::result::Result<_, String>>()?;
    let result = if let Some(rows_path) = rows {
        let records = select(&root, &parse_path(rows_path).map_err(|e| e.to_string())?);
        let Some(records) = records.as_array() else {
            return Err("rows_not_array".into());
        };
        let records = &records[..records.len().min(limit.unwrap_or(usize::MAX))];
        Value::Array(
            records
                .iter()
                .map(|record| {
                    if paths.is_empty() {
                        return record.clone();
                    }
                    let mut row = Map::new();
                    for (name, path) in &paths {
                        let mut value = select(record, path);
                        apply_limit(&mut value, limit.unwrap_or(usize::MAX));
                        row.insert((*name).clone(), value);
                    }
                    Value::Object(row)
                })
                .collect(),
        )
    } else {
        let mut map = Map::new();
        for (name, path) in &paths {
            let mut value = select(&root, path);
            apply_limit(&mut value, limit.unwrap_or(usize::MAX));
            map.insert((*name).clone(), value);
        }
        Value::Object(map)
    };
    serde_json::to_string(&result).map_err(|e| e.to_string())
}
fn apply_limit(value: &mut Value, limit: usize) {
    match value {
        Value::Array(items) => {
            items.truncate(limit);
            for item in items {
                apply_limit(item, limit);
            }
        }
        Value::Object(map) => {
            for child in map.values_mut() {
                apply_limit(child, limit);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    pub(crate) fn for_test(method: Method, url: String, params: Vec<Param>) -> Req {
        Req {
            method,
            url,
            headers: BTreeMap::new(),
            body: None,
            text: None,
            rows: None,
            pick: BTreeMap::new(),
            limit: None,
            truncate: None,
            timeout: Duration::from_secs(2),
            params,
            desc: String::new(),
        }
    }

    #[test]
    fn structural_projection_has_no_zip_and_limits_arrays() {
        let mut pick = BTreeMap::new();
        pick.insert("total".into(), "total".into());
        pick.insert("names".into(), "items[].name".into());
        let output = project(
            br#"{"total":2,"items":[{"name":"uzda"},{"name":"other"}]}"#,
            None,
            &pick,
            Some(1),
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&output).unwrap(),
            json!({"total":2,"names":["uzda"]})
        );
    }

    #[test]
    fn rows_projection_is_records_with_null_for_missing_keys() {
        let mut pick = BTreeMap::new();
        pick.insert("name".into(), "name".into());
        pick.insert("desc".into(), "description".into());
        let output = project(
            br#"{"items":[{"name":"uzda"}]}"#,
            Some("items"),
            &pick,
            None,
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&output).unwrap(),
            json!([{"name":"uzda","desc":null}])
        );
    }

    #[tokio::test]
    async fn local_http_execution_preserves_http_error_status_and_projection() {
        use axum::{
            Router,
            body::Bytes,
            http::{HeaderMap, StatusCode},
            routing::post,
        };
        use std::sync::{Arc, Mutex};
        let seen = Arc::new(Mutex::new(None::<(HeaderMap, Vec<u8>)>));
        let state = seen.clone();
        let app = Router::new().route(
            "/search",
            post(move |headers: HeaderMap, body: Bytes| {
                let state = state.clone();
                async move {
                    *crate::lock(&state) = Some((headers, body.to_vec()));
                    (
                        StatusCode::NOT_FOUND,
                        r#"{"items":[{"name":"uzda"},{"name":"other"}]}"#,
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/search?q={{query}}",
            listener.local_addr().unwrap()
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut pick = BTreeMap::new();
        pick.insert("repo".into(), "name".into());
        let req = Req {
            method: Method::POST,
            url,
            headers: BTreeMap::new(),
            body: Some(Map::from_iter([(
                "q".into(),
                Value::String("{query}".into()),
            )])),
            text: None,
            rows: Some("items".into()),
            pick,
            limit: Some(1),
            truncate: None,
            timeout: Duration::from_secs(2),
            params: vec![Param {
                name: "query".into(),
                desc: String::new(),
                kind: Kind::Str,
                required: true,
                default: None,
                enum_values: None,
                pattern: None,
                max_length: None,
            }],
            desc: String::new(),
        };

        crate::install_ring_provider();
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let result = req
            .execute(
                &client,
                &Map::from_iter([("query".into(), Value::String("a b&c".into()))]),
            )
            .await;

        assert_eq!(result.status, "404");
        let entry = crate::trace::ResultRecord::from_status(
            "lookup".into(),
            result.status.clone(),
            result.output.clone(),
        );
        let trace_line = crate::trace::tool_yaml(
            "lookup",
            &json!({"query":"a b&c"}),
            &result.status,
            &result.output,
            0,
        );
        let records = crate::trace::parse_records(&trace_line).unwrap();
        assert!(
            matches!(records.as_slice(), [crate::trace::Entry::Call(_), crate::trace::Entry::Result(crate::trace::ResultRecord::Status { status, .. })] if status == "404")
        );
        assert!(
            matches!(entry, crate::trace::ResultRecord::Status { status, .. } if status == "404")
        );
        assert_eq!(
            serde_json::from_str::<Value>(&result.output).unwrap(),
            json!([{"repo":"uzda"}])
        );
        let seen = crate::lock(&seen).take().unwrap();

        let body: Value = serde_json::from_slice(&seen.1).unwrap();
        assert_eq!(body["q"], "a b&c");
        server.abort();
    }

    #[tokio::test]
    async fn raw_body_limit_is_enforced_before_projection() {
        crate::install_ring_provider();
        use axum::{Router, body::Body, http::StatusCode, routing::get};
        let app = Router::new().route(
            "/large",
            get(|| async { (StatusCode::OK, Body::from(vec![b'x'; MAX_RAW_BODY + 1])) }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/large", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let req = Req {
            method: Method::GET,
            url,
            headers: BTreeMap::new(),
            body: None,
            text: None,
            rows: None,
            pick: BTreeMap::new(),
            limit: None,
            truncate: None,
            timeout: Duration::from_secs(2),
            params: vec![],
            desc: String::new(),
        };
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let result = req.execute(&client, &Map::new()).await;
        assert_eq!(result.status, "warn");
        assert!(result.output.contains("exceeds 1 MiB"));
        server.abort();
    }

    #[tokio::test]
    async fn request_timeout_is_distinct_from_http_status() {
        crate::install_ring_provider();
        use axum::{Router, routing::get};
        let app = Router::new().route(
            "/slow",
            get(|| async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                "late"
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/slow", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let req = Req {
            method: Method::GET,
            url,
            headers: BTreeMap::new(),
            body: None,
            text: None,
            rows: None,
            pick: BTreeMap::new(),
            limit: None,
            truncate: None,
            timeout: Duration::from_millis(10),
            params: vec![],
            desc: String::new(),
        };
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let result = req.execute(&client, &Map::new()).await;
        assert_eq!(result.status, "timeout");
        server.abort();
    }

    #[tokio::test]
    async fn redirect_guard_rejects_cross_origin() {
        crate::install_ring_provider();
        use axum::{
            Router,
            http::{HeaderValue, StatusCode, header::LOCATION},
            routing::get,
        };
        let app = Router::new().route(
            "/",
            get(|| async {
                (
                    StatusCode::FOUND,
                    [(
                        LOCATION,
                        HeaderValue::from_static("http://example.invalid/"),
                    )],
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let req = Req {
            method: Method::GET,
            url,
            headers: BTreeMap::new(),
            body: None,
            text: None,
            rows: None,
            pick: BTreeMap::new(),
            limit: None,
            truncate: None,
            timeout: Duration::from_secs(2),
            params: vec![],
            desc: String::new(),
        };
        crate::install_ring_provider();
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let result = req.execute(&client, &Map::new()).await;
        assert_eq!(result.status, "redirect_blocked");
        server.abort();
    }

    #[test]
    fn placeholders_validate_templates_and_encode_url_components() {
        validate_template_braces("https://example.test/p/{id}?q={query}#f={frag}").unwrap();
        assert!(validate_template_braces("https://example.test/{broken").is_err());
        assert!(validate_template_braces("https://example.test/stray}").is_err());
        assert!(validate_url_template("https://{host}/items").is_err());
        assert_eq!(
            encode_component("a b&c/世界"),
            "a%20b%26c%2F%E4%B8%96%E7%95%8C"
        );
        assert_eq!(truncate_chars("abcdef".into(), 3), "abc");
        assert_eq!(truncate_chars("abcdefghijklmno".into(), 14).len(), 14);
    }

    #[test]
    fn typed_json_substitution_and_url_encoding_are_structural() {
        let params = [Param {
            name: "count".into(),
            desc: String::new(),
            kind: Kind::Integer,
            required: true,
            default: None,
            enum_values: None,
            pattern: None,
            max_length: None,
        }];
        let args = Map::from_iter([("count".into(), json!(3))]);
        let mut body = json!({"count":"{count}", "label":"n={count}"});
        fill_json(&mut body, &args, &params, "").unwrap();
        assert_eq!(body, json!({"count":3,"label":"n=3"}));
        let url = replace_holes(
            "https://example.test/items/{id}?q={query}",
            |name| Ok(if name == "id" { "a/b" } else { "a b&c" }.into()),
            true,
        )
        .unwrap();
        assert_eq!(url, "https://example.test/items/a%2Fb?q=a%20b%26c");
    }

    #[test]
    fn environment_header_requires_value_and_never_returns_it_in_error() {
        let headers = BTreeMap::from([(
            "Authorization".into(),
            "Bearer {env:UZDA_REQ_TEST_MISSING_7E0D}".into(),
        )]);
        let error = resolve_env_headers(&headers).unwrap_err().to_string();
        assert!(error.contains("UZDA_REQ_TEST_MISSING_7E0D"));
        assert!(!error.contains("Bearer"));
    }

    #[test]
    fn projection_handles_nested_arrays_and_empty_picks() {
        let mut pick = BTreeMap::new();
        pick.insert("names".into(), "groups[].members[].name".into());
        let output = project(
            br#"{"groups":[{"members":[{"name":"a"},{"name":"b"}]},{"members":[{"name":"c"}]}]}"#,
            None,
            &pick,
            None,
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&output).unwrap(),
            json!({"names":[["a","b"],["c"]]})
        );
        let rows = project(br#"{"items":[1,2]}"#, Some("items"), &BTreeMap::new(), None).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&rows).unwrap(), json!([1, 2]));
        assert_eq!(
            project(br#"{"items":{}}"#, Some("items"), &BTreeMap::new(), None),
            Err("rows_not_array".into())
        );
    }

    #[test]
    fn url_placeholders_are_encoded_and_host_must_be_literal() {
        validate_url_template("https://example.test/items/{id}?q={query}").unwrap();
        assert!(validate_url_template("https://{host}/items").is_err());
        assert_eq!(encode_component("a b&c"), "a%20b%26c");
    }
}
