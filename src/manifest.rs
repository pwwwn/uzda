use crate::budget::NAME;
use anyhow::bail;
use serde::Deserialize;
use std::collections::HashMap;
use std::time::Duration;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    #[serde(default)]
    pub model: Option<Model>,
    #[serde(default)]
    pub prompts: Vec<PromptDef>,
    #[serde(default)]
    pub messages: Vec<MessageDef>,
    #[serde(default)]
    pub skills: Vec<SkillDef>,
    #[serde(default)]
    pub cmds: Vec<ToolDef>,
    #[serde(default)]
    pub reqs: Vec<ReqDef>,

    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub models: Vec<ModelProfile>,
    #[serde(default)]
    pub stages: Vec<StageDef>,

    #[serde(default)]
    pub budget: Limits,
    #[serde(default)]
    pub params: Option<ParamsSpec>,
    #[serde(default = "default_loop_normalization")]
    pub loop_normalization: bool,
}

fn default_loop_normalization() -> bool {
    true
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Model {
    #[serde(default)]
    pub url: String,
    #[serde(default = "default_name")]
    pub name: String,
    #[serde(default)]
    pub reasoning: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelProfile {
    pub name: String,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    pub params: Option<ParamsSpec>,
}

/// Generation parameters. Every field is optional; `temperature` defaults to
/// 0.0 at request time for reproducible runs on small models.
#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelParams {
    #[serde(default)]
    pub temperature: Option<f64>,
    #[serde(default)]
    pub seed: Option<i64>,
    #[serde(default)]
    pub top_p: Option<f64>,
    #[serde(default)]
    pub frequency_penalty: Option<f64>,
    #[serde(default)]
    pub max_tokens: Option<u64>,
    #[serde(default)]
    pub reasoning: Option<bool>,
    #[serde(default)]
    pub stream: Option<bool>,
}

impl ModelParams {
    pub fn over(self, base: &Self) -> Self {
        Self {
            temperature: self.temperature.or(base.temperature),
            seed: self.seed.or(base.seed),
            top_p: self.top_p.or(base.top_p),
            frequency_penalty: self.frequency_penalty.or(base.frequency_penalty),
            max_tokens: self.max_tokens.or(base.max_tokens),
            reasoning: self.reasoning.or(base.reasoning),
            stream: self.stream.or(base.stream),
        }
    }
}

/// A text reference is resolved when the harness is loaded, not while parsing YAML.
pub struct FileRef {
    path: String,
}

impl FileRef {
    fn tagged(path: String) -> Self {
        Self { path }
    }

    fn legacy(path: String) -> Self {
        Self { path }
    }

    pub fn resolve(&self, root: &std::path::Path) -> anyhow::Result<std::path::PathBuf> {
        crate::include::read_ref(root, &self.path)
    }
}

impl From<&str> for FileRef {
    fn from(path: &str) -> Self {
        Self::legacy(path.into())
    }
}

#[derive(Deserialize)]
enum FileTag {
    #[serde(rename = "file")]
    File(String),
}

impl<'de> Deserialize<'de> for FileRef {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Repr {
            Tagged(FileTag),
            Legacy(String),
        }
        Ok(match Repr::deserialize(d)? {
            Repr::Tagged(FileTag::File(path)) => Self::tagged(path),
            Repr::Legacy(path) => Self::legacy(path),
        })
    }
}

pub enum ParamsSpec {
    Inline(ModelParams),
    Path(String),
}

impl<'de> Deserialize<'de> for ParamsSpec {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged, deny_unknown_fields)]
        enum Repr {
            Inline(ModelParams),
            Legacy { path: String },
        }
        Ok(match Repr::deserialize(d)? {
            Repr::Legacy { path } => Self::Path(path),
            Repr::Inline(params) => Self::Inline(params),
        })
    }
}

fn default_name() -> String {
    "default".to_string()
}

pub struct PromptDef {
    pub name: String,
    pub path: Option<FileRef>,
    pub text: Option<String>,
    pub policy: String,
}

impl<'de> Deserialize<'de> for PromptDef {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Text {
            File(FileTag),
            Inline(String),
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Fields {
            name: String,
            path: Option<String>,
            #[serde(alias = "val")]
            text: Option<Text>,
            #[serde(default = "pin")]
            policy: String,
        }
        let f = Fields::deserialize(d)?;
        let (path, text) = match (f.path, f.text) {
            (Some(path), None) => (Some(FileRef::legacy(path)), None),
            (None, Some(Text::File(FileTag::File(path)))) => (Some(FileRef::tagged(path)), None),
            (None, Some(Text::Inline(text))) => (None, Some(text)),
            _ => {
                return Err(serde::de::Error::custom(
                    "specify exactly one of path or text",
                ));
            }
        };
        Ok(Self {
            name: f.name,
            path,
            text,
            policy: f.policy,
        })
    }
}

fn pin() -> String {
    "pin".to_string()
}

pub struct MessageDef {
    pub name: String,
    pub source: MessageSource,
}

pub enum MessageSource {
    File(String),
    Inline(Vec<crate::trace::StoredEntry>),
}

impl<'de> Deserialize<'de> for MessageDef {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged, deny_unknown_fields)]
        enum Repr {
            File {
                name: String,
                path: String,
            },
            Value {
                name: String,
                val: Vec<crate::trace::StoredEntry>,
            },
        }
        let (name, source) = match Repr::deserialize(d)? {
            Repr::File { name, path } => (name, MessageSource::File(path)),
            Repr::Value { name, val } => (name, MessageSource::Inline(val)),
        };
        Ok(Self { name, source })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillDef {
    #[serde(default)]
    pub name: String,
    pub instr: FileRef,
    #[serde(default)]
    pub desc: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolDef {
    #[serde(default)]
    pub name: String,
    pub run: String,
    #[serde(default, deserialize_with = "argv_template")]
    pub argv: Option<Vec<String>>,
    #[serde(default)]
    pub desc: String,
    #[serde(default = "default_timeout", deserialize_with = "de_timeout")]
    pub timeout: Duration,
    #[serde(default)]
    pub schema: Option<SchemaSpec>,
    #[serde(default)]
    pub shell: bool,
    #[serde(default)]
    pub uid: Option<u32>,
    #[serde(default)]
    pub gid: Option<u32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReqDef {
    pub name: String,
    #[serde(default)]
    pub get: Option<String>,
    #[serde(default)]
    pub post: Option<String>,
    #[serde(default)]
    pub put: Option<String>,
    #[serde(default)]
    pub patch: Option<String>,
    #[serde(default)]
    pub delete: Option<String>,
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub body: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub rows: Option<String>,
    #[serde(default)]
    pub pick: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub truncate: Option<usize>,
    #[serde(default = "default_timeout", deserialize_with = "de_req_timeout")]
    pub timeout: Duration,
    #[serde(default)]
    pub schema: Option<SchemaSpec>,
    #[serde(default)]
    pub desc: String,
}

fn default_timeout() -> Duration {
    Duration::from_secs(30)
}

fn de_req_timeout<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
    let seconds = f64::deserialize(d)?;
    if !seconds.is_finite() || seconds <= 0.0 {
        return Err(serde::de::Error::custom(
            "timeout must be a positive finite number",
        ));
    }
    Duration::try_from_secs_f64(seconds).map_err(serde::de::Error::custom)
}

pub enum SchemaSpec {
    Inline(ObjectSchema),
    Path(String),
}

impl<'de> Deserialize<'de> for SchemaSpec {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Repr {
            Inline(ObjectSchema),
            Path(String),
        }
        Ok(match Repr::deserialize(d)? {
            Repr::Inline(schema) => Self::Inline(schema),
            Repr::Path(path) => Self::Path(path),
        })
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum TimeoutRepr {
    Secs(u64),
    Text(String),
}

fn de_timeout<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
    let text = match TimeoutRepr::deserialize(d)? {
        TimeoutRepr::Secs(n) => return Ok(Duration::from_secs(n)),
        TimeoutRepr::Text(s) => s,
    };
    parse_dur(&text).map_err(serde::de::Error::custom)
}

fn parse_dur(s: &str) -> Result<Duration, String> {
    let s = s.trim();
    let (num, mul) = if let Some(n) = s.strip_suffix("ms") {
        (n, 1)
    } else if let Some(n) = s.strip_suffix('s') {
        (n, 1000)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60_000)
    } else {
        (s, 1000)
    };
    num.trim()
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(mul))
        .map(Duration::from_millis)
        .ok_or_else(|| format!("invalid duration \"{s}\""))
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    #[default]
    #[serde(rename = "string")]
    Str,
    Number,
    Integer,
    Boolean,
}

impl Kind {
    pub fn label(self) -> &'static str {
        match self {
            Self::Str => "string",
            Self::Number => "number",
            Self::Integer => "integer",
            Self::Boolean => "boolean",
        }
    }

    pub fn matches(self, v: &serde_json::Value) -> bool {
        match self {
            Self::Str => v.is_string(),
            Self::Number => v.is_number(),
            Self::Integer => v.as_i64().is_some() || v.as_u64().is_some(),
            Self::Boolean => v.is_boolean(),
        }
    }
}

#[derive(Clone)]
pub struct Param {
    pub name: String,
    pub desc: String,
    pub kind: Kind,
    pub required: bool,
    pub default: Option<serde_json::Value>,
    pub enum_values: Option<Vec<serde_json::Value>>,
    pub pattern: Option<String>,
    pub max_length: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[derive(Clone)]
pub struct ObjectSchema {
    #[serde(default, rename = "type")]
    object: ObjectType,
    #[serde(default)]
    properties: std::collections::BTreeMap<String, Property>,
    #[serde(default)]
    required: Option<Vec<String>>,
    #[serde(default)]
    additional_properties: bool,
    #[serde(rename = "$schema")]
    dialect: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "lowercase")]
#[derive(Clone)]
enum ObjectType {
    #[default]
    Object,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[derive(Clone)]
struct Property {
    #[serde(default, rename = "type")]
    kind: Kind,
    #[serde(default)]
    description: String,
    default: Option<serde_json::Value>,
    #[serde(rename = "enum")]
    enum_values: Option<Vec<serde_json::Value>>,
    pattern: Option<String>,
    max_length: Option<usize>,
}

impl ObjectSchema {
    pub fn into_params(self) -> anyhow::Result<Vec<Param>> {
        let ObjectType::Object = self.object;
        if self
            .dialect
            .as_deref()
            .is_some_and(|d| d != "https://json-schema.org/draft/2020-12/schema")
        {
            bail!("unsupported JSON Schema dialect");
        }
        if self.additional_properties {
            bail!("additionalProperties must be false");
        }
        let mut required = std::collections::HashSet::new();
        if let Some(names) = self.required {
            for name in names {
                if !self.properties.contains_key(&name) || !required.insert(name.clone()) {
                    bail!("required: unknown or duplicate property {name:?}");
                }
            }
        } else {
            required.extend(
                self.properties
                    .iter()
                    .filter(|(_, property)| property.default.is_none())
                    .map(|(name, _)| name.clone()),
            );
        }
        Ok(self
            .properties
            .into_iter()
            .map(|(name, p)| Param {
                required: required.contains(name.as_str()),
                name,
                desc: p.description,
                kind: p.kind,
                default: p.default,
                enum_values: p.enum_values,
                pattern: p.pattern,
                max_length: p.max_length,
            })
            .collect())
    }
}

fn argv_template<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Vec<String>>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Template {
        Line(String),
        Tokens(Vec<String>),
    }
    Option::<Template>::deserialize(d)?
        .map(|template| match template {
            Template::Line(line) => {
                crate::argv::split_args(&line).map_err(serde::de::Error::custom)
            }
            Template::Tokens(tokens) => Ok(tokens),
        })
        .transpose()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageDef {
    #[serde(default)]
    pub name: String,
    pub desc: String,
    #[serde(default)]
    pub prompt: Vec<String>,
    #[serde(default)]
    pub calls: Vec<String>,
    #[serde(default)]
    pub skills: Vec<String>,
    #[serde(default)]
    pub next: Vec<String>,
    #[serde(default)]
    pub history: Option<HistorySpec>,
    #[serde(default)]
    pub params: Option<ParamsSpec>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default = "default_finish")]
    pub finish: bool,
}

fn default_finish() -> bool {
    false
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum HistorySpec {
    Alias(String),
    Policy {
        #[serde(default)]
        r#use: Option<HistoryUse>,
        #[serde(default)]
        mode: Option<String>,
        #[serde(default)]
        turns: Option<usize>,
        #[serde(default)]
        percent: Option<usize>,
    },
}

#[derive(Deserialize)]
#[serde(untagged)]
pub enum HistoryUse {
    Alias(String),
    Inline(Vec<crate::trace::StoredEntry>),
}

#[derive(Deserialize, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    #[serde(default = "default_turns")]
    pub turns: u64,
    #[serde(default)]
    pub time: Option<u64>,
}

fn default_turns() -> u64 {
    30
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            turns: default_turns(),
            time: None,
        }
    }
}

pub fn valid_name(n: &str) -> bool {
    !n.is_empty()
        && n.len() <= NAME
        && n.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

pub fn uniq<'a, T>(
    items: &'a [T],
    name: impl Fn(&'a T) -> &'a str,
    section: &str,
) -> anyhow::Result<HashMap<&'a str, &'a T>> {
    let mut map = HashMap::new();
    for it in items {
        let n = name(it);
        if !valid_name(n) {
            bail!("{section}: name \"{n}\" must be ascii letters, digits, _ or - (1..{NAME})");
        }
        if map.insert(n, it).is_some() {
            bail!("{section}: duplicate name \"{n}\"");
        }
    }
    Ok(map)
}

pub fn refs<V>(names: &[String], known: &HashMap<&str, V>, field: &str) -> anyhow::Result<()> {
    for n in names {
        if !known.contains_key(n.as_str()) {
            bail!("{field}: unknown name \"{n}\"");
        }
    }
    Ok(())
}
