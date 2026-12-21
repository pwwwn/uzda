use crate::budget::{BRIEF_TURNS, CONTEXT_CHARS, REASON, STAGE_NAME};
use crate::manifest::{
    HistorySpec, HistoryUse, Manifest, MessageSource, ModelParams, ObjectSchema, Param, ParamsSpec,
    SchemaSpec, StageDef, refs, uniq, valid_name,
};
use crate::trace::Entry;
use anyhow::{Context, bail};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub struct Harness {
    pub dir: PathBuf,
    pub endpoint: String,
    pub model: String,
    pub key: String,
    #[allow(dead_code)]
    pub params: ModelParams,
    pub loop_normalization: bool,
    pub budget: crate::manifest::Limits,
    pub start: String,
    pub stages: HashMap<String, Stage>,
}

pub struct Stage {
    pub system: String,
    pub schemas: Vec<Value>,
    pub tools: HashMap<String, Tool>,
    pub reqs: HashMap<String, crate::req::Req>,
    pub skills: HashMap<String, PathBuf>,
    pub next: Vec<String>,
    pub history: History,
    pub model: Option<String>,
    pub endpoint: String,
    pub params: ModelParams,
}

#[derive(Clone)]
pub struct Tool {
    pub run: Vec<String>,
    pub timeout: Duration,
    pub shell: bool,
    pub params: Option<Vec<Param>>,
    pub argv: Option<Vec<String>>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
}

#[derive(Default)]
pub struct History {
    base: Vec<Entry>,
    replace: bool,
    turns: Option<usize>,
    percent: Option<usize>,
    since_user: bool,
}

pub struct HistoryWindow<'a> {
    base: &'a [Entry],
    live: &'a [Entry],
    available: usize,
}

impl<'a> HistoryWindow<'a> {
    pub fn iter(&self) -> impl Iterator<Item = &'a Entry> + Clone {
        self.base.iter().chain(self.live)
    }
}

impl History {
    pub fn metadata(&self, window: &HistoryWindow<'_>) -> Value {
        let kept = window.base.len() + window.live.len();
        json!({
            "mode": if self.replace { "replace" } else { "overlay" },
            "turns": self.turns,
            "percent": self.percent,
            "since_user": self.since_user,
            "kept": kept,
            "dropped": window.available - kept,
        })
    }

    pub fn window<'a>(&'a self, live: &'a [Entry]) -> HistoryWindow<'a> {
        let live = if self.replace { &[][..] } else { live };
        let available = self.base.len() + live.len();
        let mut kept = self.turns.unwrap_or(available).min(available);
        if self.percent.is_some() || self.since_user {
            let mut suffix = self.base.iter().chain(live).rev().peekable();
            let cap = self.percent.map(|p| CONTEXT_CHARS * p / 100);
            let mut used = 0;
            let mut found_user = false;
            let mut accepted = 0;
            while accepted < kept {
                let Some(&entry) = suffix.peek() else { break };
                if let Some(cap) = cap {
                    let len = entry.text().chars().count();
                    if accepted != 0 && used + len > cap {
                        break;
                    }
                    used += len;
                }
                suffix.next();
                accepted += 1;
                if self.since_user && matches!(entry, Entry::User(_)) {
                    found_user = true;
                    break;
                }
            }
            kept = accepted;
            // A user outside the size/window cut still qualifies this suffix.
            if self.since_user && !found_user && !suffix.any(|e| matches!(e, Entry::User(_))) {
                kept = 0;
            }
        }
        let start = available - kept;
        HistoryWindow {
            base: &self.base[start.min(self.base.len())..],
            live: &live[start.saturating_sub(self.base.len())..],
            available,
        }
    }
}

const ARGS_HINT: &str = "Command line arguments as a single string, like in a terminal. Quotes preserve spaces; * and variables are not expanded.";
const SHELL_HINT: &str =
    "A shell command line. Pipes, globs and redirects are interpreted by the shell.";
const ANSWER_RULE: &str = "Send the final answer as plain text.";
const FACTS_RULE: &str = "Report only what tools actually returned; never invent output.";

pub fn compile(path: &Path) -> anyhow::Result<Harness> {
    compile_for_mode(path, false, false, None)
}

pub fn compile_for_mcp(path: &Path) -> anyhow::Result<Harness> {
    compile_for_mode(path, true, true, None)
}

pub fn compile_for_mcp_stage(path: &Path, stage: &str) -> anyhow::Result<Harness> {
    compile_for_mode(path, true, false, Some(stage))
}

fn compile_for_mode(
    path: &Path,
    allow_missing_provider: bool,
    catalog_only: bool,
    selected_stage: Option<&str>,
) -> anyhow::Result<Harness> {
    let file = std::fs::canonicalize(path).with_context(|| path.display().to_string())?;
    let dir = file
        .parent()
        .context("manifest has no parent directory")?
        .to_path_buf();
    let text = crate::include::read(&file, crate::budget::MAX_INCLUDES)?;
    let m = crate::include::parse_manifest(&text, &dir, &file)
        .with_context(|| file.display().to_string())?;
    build_mode(m, dir, allow_missing_provider, catalog_only, selected_stage)
        .with_context(|| file.display().to_string())
}

fn provider_endpoint(url: &str, label: &str) -> anyhow::Result<String> {
    let url = reqwest::Url::parse(url).with_context(|| label.to_owned())?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        bail!("{label}: expected an HTTP(S) base URL without a query or fragment");
    }
    Ok(format!(
        "{}/chat/completions",
        url.as_str().trim_end_matches('/')
    ))
}

#[cfg(test)]
fn build(m: Manifest, dir: PathBuf) -> anyhow::Result<Harness> {
    build_mode(m, dir, false, false, None)
}

fn build_mode(
    m: Manifest,
    dir: PathBuf,
    allow_missing_provider: bool,
    catalog_only: bool,
    selected_stage: Option<&str>,
) -> anyhow::Result<Harness> {
    let fallback_id = "default";
    if m.models.is_empty() && !allow_missing_provider {
        bail!("models: at least one provider profile is required");
    }
    let prompts = uniq(&m.prompts, |p| p.name.as_str(), "prompts")?;
    uniq(&m.messages, |x| x.name.as_str(), "messages")?;
    let skills = uniq(&m.skills, |s| s.name.as_str(), "skills")?;
    let tools = uniq(&m.cmds, |t| t.name.as_str(), "cmds")?;
    let req_defs = uniq(&m.reqs, |r| r.name.as_str(), "reqs")?;
    for name in tools.keys() {
        if req_defs.contains_key(name) {
            bail!("name {name:?} is used by both cmds and reqs");
        }
    }
    let stage_index = uniq(&m.stages, |s| s.name.as_str(), "stages")?;
    for n in stage_index.keys() {
        if n.len() > STAGE_NAME {
            bail!(
                "stages: name \"{n}\" exceeds {STAGE_NAME} chars (transfer_to_ prefix is reserved)"
            );
        }
    }
    for p in &m.prompts {
        if p.policy != "pin" {
            bail!("prompts[{}].policy: only pin is supported", p.name);
        }
    }
    for n in tools.keys().chain(req_defs.keys()).chain(skills.keys()) {
        if n.starts_with("transfer_to_") || *n == "finish" {
            bail!("name \"{n}\" is reserved");
        }
    }
    for n in tools.keys().chain(req_defs.keys()) {
        if skills.contains_key(n) {
            bail!("name \"{n}\" is used by both a tool and a skill");
        }
    }

    let mut prompt_text = HashMap::new();
    if !catalog_only {
        let selected_prompts =
            selected_stage
                .and_then(|stage| stage_index.get(stage))
                .map(|stage| {
                    stage
                        .prompt
                        .iter()
                        .map(String::as_str)
                        .collect::<std::collections::HashSet<_>>()
                });
        for (n, p) in &prompts {
            if selected_prompts
                .as_ref()
                .is_some_and(|selected| !selected.contains(n))
            {
                continue;
            }
            let text = match (&p.path, &p.text) {
                (Some(path), None) => path
                    .resolve(&dir)
                    .and_then(|path| crate::include::read(&path, crate::budget::MAX_INCLUDES))
                    .with_context(|| format!("prompts[{n}].path"))?,
                (None, Some(text)) => text.clone(),
                _ => bail!("prompts[{n}]: specify exactly one of path or text"),
            };
            prompt_text.insert(*n, text);
        }
    }
    let mut message_entries = HashMap::new();
    for x in m.messages {
        if catalog_only || selected_stage.is_some() {
            continue;
        }
        let entries = match x.source {
            MessageSource::File(path) => {
                crate::include::read_ref(&dir, &path).and_then(|p| load_entries(&p))
            }
            MessageSource::Inline(records) => {
                crate::trace::decode_records(records).map_err(anyhow::Error::msg)
            }
        }
        .with_context(|| format!("messages[{}]", x.name))?;
        if !catalog_only {
            message_entries.insert(x.name, entries);
        }
    }
    let mut skill_paths = HashMap::new();
    if !catalog_only {
        for (n, s) in &skills {
            let p = s
                .instr
                .resolve(&dir)
                .with_context(|| format!("skills[{n}].instr"))?;
            skill_paths.insert(*n, p);
        }
    }
    #[cfg(not(unix))]
    for (n, t) in &tools {
        if t.uid.is_some() || t.gid.is_some() {
            bail!("cmds[{n}]: uid and gid are only supported on Unix");
        }
    }
    let mut tool_defs = HashMap::new();
    for (n, t) in &tools {
        let run = crate::argv::split_args(&t.run)
            .map_err(|error| anyhow::anyhow!("cmds[{n}].run: {error}"))?;
        if run.first().is_none_or(String::is_empty) {
            bail!("cmds[{n}].run: empty command");
        }
        if t.shell && t.schema.is_some() {
            bail!("cmds[{n}]: shell and schema are mutually exclusive");
        }
        let params = t
            .schema
            .as_ref()
            .map(|spec| match spec {
                SchemaSpec::Inline(schema) => validate_tool_schema(schema.clone(), n),
                SchemaSpec::Path(path) => {
                    let path = crate::include::read_ref(&dir, path)
                        .with_context(|| format!("cmds[{n}].schema"))?;
                    load_tool_schema(&path, n)
                }
            })
            .transpose()?;

        if params.is_none() && t.argv.is_some() {
            // Without a schema the only interpreted hole is {args}, filled with
            // the model's single argument string. Every other {..} stays literal
            // (e.g. shell or Python braces). Typed {param} holes need a schema.
            bail!("cmds[{n}]: argv requires a schema");
        }
        let mut argv = t.argv.clone();
        let mut run = run;
        if let Some(params) = &params {
            if placeholders(&run[0]).next().is_some() {
                bail!("cmds[{n}].run: executable cannot contain placeholders");
            }
            let inline = run[1..]
                .iter()
                .any(|token| placeholders(token).next().is_some());
            if inline && argv.is_some() {
                bail!("cmds[{n}]: put placeholders in run or argv, not both");
            }
            if inline {
                argv = Some(run.split_off(1));
            }
            for name in argv.iter().flatten().flat_map(|token| placeholders(token)) {
                if !params.iter().any(|param| param.name == name) {
                    bail!("cmds[{n}]: unknown parameter {{{name}}} in run or argv");
                }
            }
        }
        tool_defs.insert(
            (*n).to_owned(),
            Tool {
                run,
                timeout: t.timeout,
                shell: t.shell,
                params,
                argv,
                uid: t.uid,
                gid: t.gid,
            },
        );
    }

    let mut req_tools = HashMap::new();
    for (n, req) in &req_defs {
        req_tools.insert((*n).to_owned(), crate::req::compile(req, &dir)?);
    }

    for sd in &m.stages {
        refs(&sd.prompt, &prompts, &format!("stages[{}].prompt", sd.name))?;
        let available_calls: HashMap<_, ()> = tools
            .keys()
            .chain(req_defs.keys())
            .map(|n| (*n, ()))
            .collect();
        refs(
            &sd.calls,
            &available_calls,
            &format!("stages[{}].calls", sd.name),
        )?;
        refs(&sd.skills, &skills, &format!("stages[{}].skills", sd.name))?;
        refs(&sd.next, &stage_index, &format!("stages[{}].next", sd.name))?;
    }

    let synth;
    let list: &[StageDef] = if m.stages.is_empty() {
        synth = StageDef {
            name: "default".to_string(),
            desc: "Single stage.".to_string(),
            prompt: m.prompts.iter().map(|p| p.name.clone()).collect(),
            calls: m
                .cmds
                .iter()
                .map(|t| t.name.clone())
                .chain(m.reqs.iter().map(|r| r.name.clone()))
                .collect(),
            skills: m.skills.iter().map(|s| s.name.clone()).collect(),
            next: Vec::new(),
            history: None,
            model: None,
            params: None,
            finish: false,
        };
        std::slice::from_ref(&synth)
    } else {
        &m.stages
    };

    let defaults = load_params(m.params.as_ref(), &dir, "params")?;
    uniq(&m.models, |p| p.name.as_str(), "models")?;
    let mut profiles = HashMap::new();
    for profile in &m.models {
        let id = profile.id.as_deref().unwrap_or(profile.name.as_str());
        if id.trim().is_empty() {
            bail!("models[{}].name: must not be empty", profile.name);
        }
        let endpoint = profile
            .url
            .as_deref()
            .map(|url| provider_endpoint(url, &format!("models[{}].url", profile.name)))
            .transpose()?
            .or_else(|| {
                allow_missing_provider.then(|| "http://127.0.0.1:9/v1/chat/completions".to_owned())
            })
            .with_context(|| format!("models[{}].url: missing provider base URL", profile.name))?;
        let label = format!("models[{}].params", profile.name);
        let params = load_params(profile.params.as_ref(), &dir, &label)?;
        profiles.insert(
            profile.name.as_str(),
            (id, params.over(&defaults), endpoint),
        );
    }
    let (default_id, default_params, default_endpoint) = m
        .models
        .first()
        .map(|p| {
            let (id, params, endpoint) = &profiles[p.name.as_str()];
            (*id, params, endpoint.as_str())
        })
        .unwrap_or((fallback_id, &defaults, ""));

    let mut stages = HashMap::new();
    for sd in list {
        if selected_stage.is_some_and(|selected| selected != sd.name) {
            continue;
        }
        let mut parts: Vec<String> = if catalog_only {
            Vec::new()
        } else {
            sd.prompt
                .iter()
                .map(|n| prompt_text[n.as_str()].clone())
                .collect()
        };
        if !catalog_only {
            parts.push(format!("Current stage: {}. {}", sd.name, sd.desc));
            parts.push(if sd.finish {
                format!("{ANSWER_RULE} Use finish only to signal completion with a short note.")
            } else {
                ANSWER_RULE.to_string()
            });
            if !sd.calls.is_empty() {
                parts.push(FACTS_RULE.to_string());
            }
        }
        let mut schemas = Vec::new();
        let targets = if catalog_only {
            stage_index.keys().copied().collect::<Vec<_>>()
        } else if selected_stage.is_some() {
            Vec::new()
        } else {
            sd.next.iter().map(String::as_str).collect::<Vec<_>>()
        };
        for next in targets {
            schemas.push(schema(
                &format!("transfer_to_{next}"),
                &stage_index[next].desc,
                json!({
                    "type":"object",
                    "properties":{"query":{"type":"string","description":"Task for this stage."}},
                    "required":["query"],
                    "additionalProperties":false
                }),
            ));
        }
        for n in &sd.calls {
            if let Some(def) = tools.get(n.as_str()) {
                let params = tool_defs[n.as_str()]
                    .params
                    .as_ref()
                    .map(|params| tool_params_from_params(params))
                    .unwrap_or_else(|| {
                        let hint = if def.shell { SHELL_HINT } else { ARGS_HINT };
                        json!({
                            "type":"object",
                            "properties":{"args":{"type":"string","description":hint}},
                            "additionalProperties":false
                        })
                    });
                let desc = format!("{}\nCommand: {}.", def.desc, def.run);
                schemas.push(schema(n, &desc, params));
            } else if let Some(req) = req_tools.get(n) {
                schemas.push(schema(n, &req.desc, tool_params_from_params(&req.params)));
            }
        }
        for n in &sd.skills {
            if catalog_only {
                continue;
            }
            schemas.push(schema(
                n,
                &skills[n.as_str()].desc,
                json!({"type": "object", "properties": {}, "additionalProperties": false}),
            ));
        }

        if sd.finish && !catalog_only {
            schemas.push(schema(
                    "finish",
                    "Signal completion with an optional short note.",
                    json!({"type": "object", "properties": {"reason": {"type": "string", "maxLength": REASON}}, "additionalProperties": false}),
                ));
        }

        let history = if catalog_only {
            History::default()
        } else {
            resolve_history(&sd.history, &message_entries, &dir, &sd.name)?
        };
        let (id, base, endpoint) = if catalog_only {
            (default_id, default_params, default_endpoint)
        } else if let Some(name) = &sd.model {
            let (id, params, endpoint) = profiles
                .get(name.as_str())
                .with_context(|| format!("stages[{}].model: unknown profile {name:?}", sd.name))?;
            (*id, params, endpoint.as_str())
        } else {
            (default_id, default_params, default_endpoint)
        };
        let label = format!("stages[{}].params", sd.name);
        let params = load_params(sd.params.as_ref(), &dir, &label)?.over(base);
        let stage = Stage {
            system: parts.join("\n\n"),
            schemas,
            tools: sd
                .calls
                .iter()
                .filter_map(|n| {
                    tool_defs
                        .get(n.as_str())
                        .map(|tool| (n.clone(), tool.clone()))
                })
                .collect(),
            reqs: sd
                .calls
                .iter()
                .filter_map(|n| {
                    req_tools
                        .get(n.as_str())
                        .map(|req| (n.clone(), req.clone()))
                })
                .collect(),
            skills: if catalog_only {
                HashMap::new()
            } else {
                sd.skills
                    .iter()
                    .map(|n| (n.clone(), skill_paths[n.as_str()].clone()))
                    .collect()
            },
            next: if selected_stage.is_some() {
                Vec::new()
            } else {
                sd.next.clone()
            },
            history,
            model: Some(id.to_owned()),
            endpoint: endpoint.to_owned(),
            params,
        };
        stages.insert(sd.name.clone(), stage);
    }

    Ok(Harness {
        dir,
        endpoint: default_endpoint.to_owned(),
        model: default_id.to_owned(),
        key: std::env::var("UZDA_API_KEY").unwrap_or_default(),
        params: default_params.clone(),
        loop_normalization: m.loop_normalization,
        budget: m.budget,
        start: selected_stage.unwrap_or(&list[0].name).to_owned(),
        stages,
    })
}

fn schema(name: &str, desc: &str, params: Value) -> Value {
    let strict = params.get("additionalProperties") == Some(&json!(false))
        && params
            .get("required")
            .and_then(Value::as_array)
            .is_some_and(|required| {
                params
                    .get("properties")
                    .and_then(Value::as_object)
                    .is_some_and(|properties| {
                        required.len() == properties.len()
                            && properties
                                .keys()
                                .all(|key| required.iter().any(|v| v.as_str() == Some(key)))
                    })
            })
        && params
            .get("properties")
            .and_then(Value::as_object)
            .is_some_and(|properties| {
                properties.values().all(|property| {
                    property.as_object().is_some_and(|fields| {
                        fields.len() == 1
                            && matches!(
                                fields.get("type").and_then(Value::as_str),
                                Some("string" | "integer" | "number" | "boolean" | "null")
                            )
                    })
                })
            });
    let mut function = json!({"name": name, "description": desc, "parameters": params});
    if strict {
        function["strict"] = json!(true);
    }
    json!({"type": "function", "function": function})
}

fn load_params(spec: Option<&ParamsSpec>, dir: &Path, label: &str) -> anyhow::Result<ModelParams> {
    let load = || -> anyhow::Result<_> {
        let params = match spec {
            None => ModelParams::default(),
            Some(ParamsSpec::Inline(params)) => params.clone(),
            Some(ParamsSpec::Path(path)) => {
                let file = crate::include::read_ref(dir, path)?;
                let text = crate::include::read(&file, crate::budget::MAX_INCLUDES)?;
                let root = file
                    .parent()
                    .context("params file has no parent directory")?;
                crate::include::parse(&text, root, &file)
                    .with_context(|| file.display().to_string())?
            }
        };
        validate_params(&params)?;
        Ok(params)
    };
    load().with_context(|| label.to_owned())
}

fn validate_params(p: &ModelParams) -> anyhow::Result<()> {
    if let Some(t) = p.temperature
        && !(0.0..=2.0).contains(&t)
    {
        bail!("params.temperature: must be 0.0..=2.0");
    }
    if let Some(v) = p.top_p
        && !(0.0..=1.0).contains(&v)
    {
        bail!("params.top_p: must be 0.0..=1.0");
    }
    if let Some(v) = p.frequency_penalty
        && !(-2.0..=2.0).contains(&v)
    {
        bail!("params.frequency_penalty: must be -2.0..=2.0");
    }
    if let Some(m) = p.max_tokens
        && m == 0
    {
        bail!("params.max_tokens: must be at least 1");
    }
    Ok(())
}

fn tool_params_from_params(params: &[Param]) -> Value {
    let mut props = Map::new();
    let mut required = Vec::new();
    for p in params {
        let mut spec = json!({"type": p.kind.label()});
        if !p.desc.is_empty() {
            spec["description"] = json!(p.desc);
        }
        if let Some(d) = &p.default {
            spec["default"] = d.clone();
        }
        if let Some(e) = &p.enum_values {
            spec["enum"] = json!(e);
        }
        if let Some(pat) = &p.pattern {
            spec["pattern"] = json!(pat);
        }
        if let Some(m) = p.max_length {
            spec["maxLength"] = json!(m);
        }
        props.insert(p.name.clone(), spec);
        if p.required && p.default.is_none() {
            required.push(p.name.clone());
        }
    }
    json!({"type": "object", "properties": props, "required": required, "additionalProperties": false})
}

fn load_tool_schema(p: &Path, tool: &str) -> anyhow::Result<Vec<Param>> {
    let at = || format!("cmds[{tool}].schema: {}", p.display());
    let file = p.canonicalize().with_context(at)?;
    let text = crate::include::read(&file, crate::budget::MAX_INCLUDES).with_context(at)?;
    let root = file.parent().context("schema has no parent directory")?;
    let schema: ObjectSchema = crate::include::parse(&text, root, &file).with_context(at)?;
    validate_tool_schema(schema, tool).with_context(at)
}

pub(crate) fn validate_req_schema(schema: ObjectSchema, tool: &str) -> anyhow::Result<Vec<Param>> {
    validate_tool_schema(schema, tool)
}

pub(crate) fn validate_req_params(params: &[Param], tool: &str) -> anyhow::Result<()> {
    validate_params_list(params, tool, "reqs")
}

fn validate_tool_schema(schema: ObjectSchema, tool: &str) -> anyhow::Result<Vec<Param>> {
    let params = schema.into_params()?;
    validate_params_list(&params, tool, "cmds")?;
    Ok(params)
}

fn validate_params_list(params: &[Param], tool: &str, section: &str) -> anyhow::Result<()> {
    for param in params {
        if !valid_name(&param.name) {
            bail!(
                "{section}[{tool}].schema: params[{}].name: ascii letters, digits, _ or - only",
                param.name
            );
        }

        if let Some(d) = &param.default
            && !param.kind.matches(d)
        {
            bail!(
                "{section}[{tool}].schema: params[{}].default: expected {}",
                param.name,
                param.kind.label()
            );
        }
        if let Some(vals) = &param.enum_values {
            if vals.is_empty() || vals.iter().any(|v| !param.kind.matches(v)) {
                bail!(
                    "{section}[{tool}].schema: params[{}].enum: expected a non-empty list of {} values",
                    param.name,
                    param.kind.label()
                );
            }
            if let Some(default) = &param.default
                && !vals.contains(default)
            {
                bail!(
                    "{section}[{tool}].schema: params[{}].default: not in enum",
                    param.name
                );
            }
        }
        if !matches!(param.kind, crate::manifest::Kind::Str)
            && (param.pattern.is_some() || param.max_length.is_some())
        {
            bail!(
                "{section}[{tool}].schema: params[{}]: pattern and maxLength require type string",
                param.name
            );
        }
        if let (Some(max), Some(default)) = (
            param.max_length,
            param.default.as_ref().and_then(Value::as_str),
        ) && default.chars().count() > max
        {
            bail!(
                "{section}[{tool}].schema: params[{}].default: exceeds maxLength {max}",
                param.name
            );
        }
        if let Some(pat) = &param.pattern {
            let pattern = crate::pattern::compile(pat).map_err(|e| {
                anyhow::anyhow!(
                    "{section}[{tool}].schema: params[{}].pattern: {e}",
                    param.name
                )
            })?;
            if let Some(default) = param.default.as_ref().and_then(Value::as_str)
                && !pattern.is_match(default).unwrap_or(false)
            {
                bail!(
                    "{section}[{tool}].schema: params[{}].default: does not match pattern",
                    param.name
                );
            }
        }
    }
    Ok(())
}

pub(crate) fn placeholders(t: &str) -> impl Iterator<Item = &str> {
    let mut rest = t;
    std::iter::from_fn(move || {
        let (name, tail) = rest.split_once('{')?.1.split_once('}')?;
        rest = tail;
        Some(name)
    })
    .filter(|name| valid_name(name))
}

fn resolve_history(
    spec: &Option<HistorySpec>,
    messages: &HashMap<String, Vec<Entry>>,
    dir: &Path,
    stage: &str,
) -> anyhow::Result<History> {
    let field = format!("stages[{stage}].history");
    let mut h = History::default();
    let Some(spec) = spec else { return Ok(h) };
    let (source, mode, turns, percent) = match spec {
        HistorySpec::Alias(a) => match a.as_str() {
            "full" => (None, None, None, None),
            "brief" => (None, None, Some(BRIEF_TURNS), None),
            "none" => {
                h.since_user = true;
                (None, None, None, None)
            }
            _ => bail!("{field}: unknown mode \"{a}\""),
        },
        HistorySpec::Policy {
            r#use,
            mode,
            turns,
            percent,
        } => (r#use.as_ref(), mode.as_deref(), *turns, *percent),
    };
    if let Some(p) = percent
        && !(1..=100).contains(&p)
    {
        bail!("{field}.percent: must be 1..100");
    }
    match mode.unwrap_or("overlay") {
        "overlay" => {}
        "replace" => h.replace = true,
        other => bail!("{field}.mode: unknown mode \"{other}\""),
    }
    if h.replace && source.is_none() {
        bail!("{field}.mode: replace requires use");
    }
    h.turns = turns;
    h.percent = percent;
    if let Some(u) = source {
        h.base = match u {
            HistoryUse::Alias(name) => match messages.get(name) {
                Some(entries) => entries.clone(),
                None => crate::include::read_ref(dir, name)
                    .and_then(|path| load_entries(&path))
                    .with_context(|| format!("{field}.use"))?,
            },
            HistoryUse::Inline(records) => crate::trace::decode_records(records.clone())
                .map_err(anyhow::Error::msg)
                .with_context(|| format!("{field}.use"))?,
        };
        if h.replace && h.base.is_empty() {
            bail!("{field}.use: empty history for replace");
        }
    }
    Ok(h)
}

fn load_entries(p: &Path) -> anyhow::Result<Vec<Entry>> {
    let file = p.canonicalize().with_context(|| p.display().to_string())?;
    let text = crate::include::read(&file, crate::budget::MAX_TRACE)?;
    if text.trim().is_empty() {
        return Ok(Vec::new());
    }
    let root = file.parent().context("history has no parent directory")?;
    let records =
        crate::include::parse(&text, root, &file).with_context(|| p.display().to_string())?;
    crate::trace::decode_records(records)
        .map_err(anyhow::Error::msg)
        .with_context(|| p.display().to_string())
}
#[cfg(test)]
mod history_tests {
    use super::*;
    use crate::trace::UserText;

    #[test]
    fn manifest_defaults_and_named_overrides() -> anyhow::Result<()> {
        let minimal = build(
            serde_saphyr::from_str("models: [{name: default, url: http://localhost/v1}]\n")?,
            PathBuf::new(),
        )?;
        assert_eq!(minimal.start, "default");
        assert_eq!(minimal.model, "default");
        assert_eq!(minimal.params.reasoning, None);
        assert!(minimal.params.temperature.is_none());
        assert_eq!(minimal.budget.turns, 30);
        assert_eq!(minimal.budget.time, None);
        let default = &minimal.stages["default"];
        assert_eq!(default.schemas.len(), 0);
        assert!(default.tools.is_empty() && default.skills.is_empty() && default.next.is_empty());

        let h = build(
            serde_saphyr::from_str(
                "models: [{name: local, url: 'https://localhost/v1/'}]\nparams: {temperature: 1.5, top_p: 0.5, frequency_penalty: 0.4, seed: -2, max_tokens: 32, reasoning: false}\nprompts:\n  - {name: z, text: First prompt.}\n  - {name: a, text: Second prompt., policy: pin}\ncmds:\n  - {name: z, run: 'printf hello'}\n  - {name: a, run: sh, timeout: 500ms, shell: true}\nbudget: {turns: 4, time: 12}\n",
            )?,
            PathBuf::new(),
        )?;
        let stage = &h.stages[&h.start];
        assert!(stage.system.starts_with("First prompt.\n\nSecond prompt."));
        assert_eq!(stage.schemas[0]["function"]["name"], "z");
        assert_eq!(stage.schemas[1]["function"]["name"], "a");
        let plain = &stage.tools["z"];
        assert_eq!(plain.run, ["printf", "hello"]);
        assert_eq!(plain.timeout, Duration::from_secs(30));
        assert!(!plain.shell && plain.params.is_none() && plain.argv.is_none());
        assert!(plain.uid.is_none() && plain.gid.is_none());
        assert!(stage.tools["a"].shell);
        assert_eq!(stage.tools["a"].timeout, Duration::from_millis(500));
        assert_eq!(h.endpoint, "https://localhost/v1/chat/completions");
        assert_eq!(h.model, "local");
        assert_eq!(h.params.reasoning, Some(false));
        assert_eq!(h.params.temperature, Some(1.5));
        assert_eq!(h.params.top_p, Some(0.5));
        assert_eq!(h.params.frequency_penalty, Some(0.4));
        assert_eq!(h.params.seed, Some(-2));
        assert_eq!(h.params.max_tokens, Some(32));
        assert_eq!(h.budget.turns, 4);
        assert_eq!(h.budget.time, Some(12));
        Ok(())
    }

    #[test]
    fn model_profiles_select_provider_urls() -> anyhow::Result<()> {
        let profiles: Manifest = serde_saphyr::from_str(
            "models:\n  - {name: local, id: local-id, url: http://localhost:8000/v1}\n  - {name: remote, id: remote-id, url: https://example.com/api}\nstages:\n  - {name: start, desc: Start, model: remote}\n  - {name: local_stage, desc: Local, model: local}\n",
        )?;
        let harness = build(profiles, PathBuf::new())?;
        assert_eq!(
            harness.endpoint,
            "http://localhost:8000/v1/chat/completions"
        );
        assert_eq!(harness.model, "local-id");
        assert_eq!(
            harness.stages["start"].endpoint,
            "https://example.com/api/chat/completions"
        );
        assert_eq!(harness.stages["start"].model.as_deref(), Some("remote-id"));
        assert_eq!(
            harness.stages["local_stage"].endpoint,
            "http://localhost:8000/v1/chat/completions"
        );

        Ok(())
    }

    #[test]
    fn rejects_unreleased_legacy_provider_fields() {
        for yaml in [
            "url: http://localhost/v1\nmodels: [{name: default}]",
            "model: {url: http://localhost/v1}",
        ] {
            assert!(
                serde_saphyr::from_str::<Manifest>(yaml).is_err(),
                "accepted {yaml}"
            );
        }
        let missing_url: Manifest = serde_saphyr::from_str("models: [{name: default}]").unwrap();
        assert!(build(missing_url, PathBuf::new()).is_err());
    }

    #[test]
    fn profiles_require_valid_provider_urls() {
        for (yaml, expected) in [
            ("models: [{name: default}]\n", "models[default].url"),
            (
                "models: [{name: default, url: ftp://example.com/v1}]\n",
                "HTTP(S)",
            ),
        ] {
            let result = serde_saphyr::from_str(yaml)
                .map_err(anyhow::Error::from)
                .and_then(|manifest| build(manifest, PathBuf::new()));
            assert!(
                result
                    .err()
                    .is_some_and(|error| format!("{error:#}").contains(expected)),
                "expected {expected} for {yaml}"
            );
        }
    }

    #[test]
    fn manifest_rejects_bad_fields_and_references() {
        for (extra, expected) in [
            ("  reasoningg: false\n", "reasoningg"),
            ("params: {path: params.yaml, seed: 1}\n", "params"),
            ("params: {top_p: 1.1}\n", "params.top_p"),
            (
                "params: {frequency_penalty: 2.1}\n",
                "params.frequency_penalty",
            ),
            ("unknown_field: true\n", "unknown_field"),
            (
                "messages: [{name: missing, path: no-such-source.yaml}]\n",
                "messages[missing]",
            ),
            (
                "messages: [{name: broken, val: [{user: [bad]}]}]\n",
                "messages",
            ),
            (
                "messages: [{name: empty, val: []}]\nstages: [{name: first, desc: text, history: {use: empty, mode: replace}}]\n",
                "empty history for replace",
            ),
            ("cmds: {one: {run: cat, name: two}}\n", "sequence"),
            (
                "cmds:\n  - {name: one, run: cat}\n  - {name: one, run: printf}\n",
                "duplicate",
            ),
            (
                "prompts: [{name: p, text: Text, policy: unknown}]\n",
                "prompts[p].policy",
            ),
            (
                "skills: [{name: s, instr: no-such-skill.md}]\n",
                "skills[s].instr",
            ),
            ("cmds: [{name: t, run: ' '}]\n", "cmds[t].run"),
            (
                "cmds: [{name: t, run: sh, shell: true, schema: args.yaml}]\n",
                "mutually exclusive",
            ),
            (
                "stages: [{name: a, desc: Here, next: [missing]}]\n",
                "stages[a].next",
            ),
            (
                "stages: [{name: a, desc: Here, history: {percent: 101}}]\n",
                "stages[a].history.percent",
            ),
            ("budget: {time: forever}\n", "time"),
        ] {
            let manifest =
                format!("models: [{{name: default, url: http://localhost/v1}}]\n{extra}");
            let result = serde_saphyr::from_str(&manifest)
                .map_err(anyhow::Error::from)
                .and_then(|m| build(m, PathBuf::new()));
            assert!(
                result
                    .err()
                    .is_some_and(|e| format!("{e:#}").to_lowercase().contains(expected)),
                "expected {expected}: {manifest}"
            );
        }
    }

    #[test]
    fn none_keeps_latest_user_and_following_entries() {
        let history = resolve_history(
            &Some(HistorySpec::Alias("none".into())),
            &HashMap::new(),
            Path::new("."),
            "test",
        )
        .unwrap();
        let entries = vec![
            Entry::User(UserText::Plain("old".into())),
            Entry::Model("old answer".into()),
            Entry::User(UserText::Plain("new".into())),
            Entry::System("done: turn_limit".into()),
        ];
        let texts: Vec<_> = history.window(&entries).iter().map(|e| e.text()).collect();
        assert_eq!(texts, ["new", "done: turn_limit"]);
        assert!(history.window(&entries[1..2]).iter().next().is_none());
    }

    #[test]
    fn borrowed_window_matches_previous_selection_and_counts() {
        let records = [
            Entry::User(UserText::Plain("first".into())),
            Entry::Model("é".repeat(CONTEXT_CHARS / 100)),
            Entry::User(UserText::Plain("second".into())),
            Entry::Model("界".repeat(CONTEXT_CHARS / 100 + 1)),
            Entry::Model(String::new()),
        ];
        for split in 0..=records.len() {
            for end in split..=records.len() {
                for replace in [false, true] {
                    for since_user in [false, true] {
                        for turns in [None, Some(0), Some(1), Some(3), Some(9)] {
                            for percent in [None, Some(0), Some(1), Some(100)] {
                                let h = History {
                                    base: records[..split].to_vec(),
                                    replace,
                                    turns,
                                    percent,
                                    since_user,
                                };
                                let live = &records[split..end];
                                let all: Vec<_> = h
                                    .base
                                    .iter()
                                    .chain(if replace { &[][..] } else { live })
                                    .collect();
                                // Apply the original policy in three separate cuts.
                                let mut expected = all.clone();
                                if since_user {
                                    expected = match expected
                                        .iter()
                                        .rposition(|e| matches!(e, Entry::User(_)))
                                    {
                                        Some(i) => expected.split_off(i),
                                        None => Vec::new(),
                                    };
                                }
                                if let Some(n) = turns {
                                    expected = expected.split_off(expected.len().saturating_sub(n));
                                }
                                if let Some(p) = percent {
                                    let cap = CONTEXT_CHARS * p / 100;
                                    let (mut start, mut used) = (expected.len(), 0);
                                    for e in expected.iter().rev() {
                                        let len = e.text().chars().count();
                                        if start < expected.len() && used + len > cap {
                                            break;
                                        }
                                        used += len;
                                        start -= 1;
                                    }
                                    expected = expected.split_off(start);
                                }
                                let window = h.window(live);
                                assert_eq!(window.iter().collect::<Vec<_>>(), expected);
                                let meta = h.metadata(&window);
                                assert_eq!(meta["kept"], expected.len());
                                assert_eq!(meta["dropped"], all.len() - expected.len());
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn percent_counts_unicode_characters_not_bytes() {
        let history = History {
            percent: Some(1),
            ..Default::default()
        };
        let entries = vec![Entry::Model("é".repeat(600)), Entry::Model("é".repeat(600))];
        assert_eq!(history.window(&entries).iter().count(), 2);
    }
}

#[cfg(test)]
mod schema_tests {
    use super::*;
    use crate::manifest::{Limits, ObjectSchema, PromptDef, SkillDef, ToolDef};

    #[test]
    fn req_placeholders_are_inferred_as_required_strings_and_validated() -> anyhow::Result<()> {
        let manifest: Manifest = serde_saphyr::from_str(
            "models: [{name: default, url: http://localhost/v1}]\nreqs:\n  - name: fetch\n    get: https://example.test/items/{id}?q={query}\n    headers:\n      Authorization: 'Bearer {env:UZDA_REQ_TOKEN}'\nstages:\n  - name: default\n    desc: Fetch an item.\n    calls: [fetch]\n",
        )?;
        let harness = build(manifest, PathBuf::new())?;
        let req = &harness.stages["default"].reqs["fetch"];
        assert_eq!(req.params.len(), 2);
        assert!(req.params.iter().all(|param| param.required));
        assert!(
            req.params
                .iter()
                .all(|param| matches!(param.kind, crate::manifest::Kind::Str))
        );

        let invalid: Manifest = serde_saphyr::from_str(
            "models: [{name: default, url: http://localhost/v1}]\nreqs:\n  - name: fetch\n    get: https://example.test/{missing}\n    text: '{env:UZDA_REQ_TOKEN}'\n",
        )?;
        assert!(build(invalid, PathBuf::new()).is_err());

        let invalid: Manifest = serde_saphyr::from_str(
            "models: [{name: default, url: http://localhost/v1}]\nreqs:\n  - name: fetch\n    get: https://example.test/{missing}\n    schema:\n      properties:\n        other:\n          type: integer\n",
        )?;
        assert!(build(invalid, PathBuf::new()).is_err());
        Ok(())
    }

    #[test]
    fn minimal_tool_schema_defaults_to_required_string_properties() -> anyhow::Result<()> {
        let schema: ObjectSchema =
            serde_saphyr::from_str("properties:\n  path:\n    description: Local file path.\n")?;
        let params = validate_tool_schema(schema, "read_file")?;

        assert_eq!(params.len(), 1);
        assert_eq!(params[0].name, "path");
        assert!(matches!(params[0].kind, crate::manifest::Kind::Str));
        assert!(params[0].required);
        assert_eq!(params[0].desc, "Local file path.");
        Ok(())
    }

    #[test]
    fn defaults_and_empty_required_list_make_schema_properties_optional() -> anyhow::Result<()> {
        let with_default: ObjectSchema =
            serde_saphyr::from_str("properties:\n  limit:\n    type: integer\n    default: 10\n")?;
        let explicit_optional: ObjectSchema =
            serde_saphyr::from_str("properties:\n  query:\n    type: string\nrequired: []\n")?;

        assert!(!validate_tool_schema(with_default, "tool")?[0].required);
        assert!(!validate_tool_schema(explicit_optional, "tool")?[0].required);
        Ok(())
    }

    #[test]
    fn finish_can_be_omitted_from_a_text_only_stage() -> anyhow::Result<()> {
        let manifest: Manifest = serde_saphyr::from_str(
            "models: [{name: default, url: http://localhost/v1}]\nstages:\n  - name: text\n    desc: Text only.\n  - name: normal\n    desc: Explicit finish.\n    finish: true\n",
        )?;
        let harness = build(manifest, PathBuf::new())?;
        assert!(harness.stages["text"].schemas.is_empty());
        assert!(!harness.stages["text"].system.contains("Use finish"));
        assert_eq!(
            harness.stages["normal"].schemas[0]["function"]["name"],
            "finish"
        );
        Ok(())
    }

    #[test]
    fn every_generated_object_schema_forbids_extra_keys() {
        let dir = std::env::temp_dir().join(format!(
            "uzda-schema-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("p.md"), "You are a test.").unwrap();
        std::fs::write(dir.join("s.md"), "Do the thing.").unwrap();
        let manifest = Manifest {
            models: vec![crate::manifest::ModelProfile {
                name: "m".into(),
                id: None,
                url: Some("http://127.0.0.1:1/v1".into()),
                params: None,
            }],
            prompts: vec![PromptDef {
                name: "p".into(),
                path: Some("p.md".into()),
                text: None,
                policy: "pin".into(),
            }],
            messages: vec![],
            skills: vec![SkillDef {
                name: "s".into(),
                instr: "s.md".into(),
                desc: "skill".into(),
            }],
            reqs: vec![],
            cmds: vec![ToolDef {
                name: "t".into(),
                run: "echo hi".into(),
                argv: None,
                desc: "tool".into(),
                timeout: Duration::from_secs(30),
                schema: None,
                shell: false,
                uid: None,
                gid: None,
            }],
            params: None,
            stages: vec![
                StageDef {
                    name: "a".into(),
                    desc: "A".into(),
                    prompt: vec!["p".into()],
                    calls: vec!["t".into()],
                    skills: vec!["s".into()],
                    next: vec!["b".into()],
                    history: None,
                    model: None,
                    params: None,
                    finish: true,
                },
                StageDef {
                    name: "b".into(),
                    desc: "B".into(),
                    prompt: vec!["p".into()],
                    calls: vec![],
                    skills: vec![],
                    next: vec![],
                    history: None,
                    model: None,
                    params: None,
                    finish: true,
                },
            ],
            budget: Limits::default(),
            loop_normalization: true,
        };
        let h = build(manifest, dir.clone()).unwrap();
        for stage in h.stages.values() {
            for schema in &stage.schemas {
                let params = &schema["function"]["parameters"];
                assert_eq!(params["type"], json!("object"));
                assert_eq!(
                    params["additionalProperties"],
                    json!(false),
                    "schema {:?} must forbid extra keys",
                    schema["function"]["name"]
                );
                let strict = schema["function"].get("strict").and_then(Value::as_bool);
                let properties = params["properties"].as_object().expect("properties");
                let required = params.get("required").and_then(Value::as_array);
                let eligible = required.is_some_and(|required| {
                    properties.values().all(|property| {
                        property
                            .as_object()
                            .is_some_and(|fields| fields.len() == 1 && fields.contains_key("type"))
                    }) && required.len() == properties.len()
                });
                assert_eq!(strict, eligible.then_some(true));
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
