use anyhow::{Result, bail};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub struct PatchInstance {
    pub name: String,
    pub bindings: BTreeMap<String, Value>,
    pub fields: BTreeMap<String, Value>,
}

pub fn expand(
    name: &str,
    patch: &BTreeMap<String, String>,
    values: &[Value],
) -> Result<Vec<PatchInstance>> {
    let placeholders = patch
        .values()
        .flat_map(|v| placeholders(v))
        .collect::<Vec<_>>();
    let mut out = Vec::with_capacity(values.len());
    for value in values {
        let bindings = if placeholders.len() == 1 {
            let mut b = BTreeMap::new();
            b.insert(placeholders[0].clone(), value.clone());
            b
        } else {
            let object = value.as_object().ok_or_else(|| {
                anyhow::anyhow!("sweep {name} has multiple placeholders; value must be an object")
            })?;
            let mut b = BTreeMap::new();
            for key in &placeholders {
                b.insert(
                    key.clone(),
                    object
                        .get(key)
                        .cloned()
                        .ok_or_else(|| anyhow::anyhow!("sweep {name} value missing {key}"))?,
                );
            }
            b
        };
        let mut fields = BTreeMap::new();
        for (path, template) in patch {
            fields.insert(path.clone(), substitute(template, &bindings)?);
        }
        out.push(PatchInstance {
            name: name.to_owned(),
            bindings,
            fields,
        });
    }
    Ok(out)
}

fn placeholders(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = s;
    while let Some(start) = rest.find("{{") {
        let after = &rest[start + 2..];
        let Some(end) = after.find("}}") else { break };
        let key = after[..end].trim();
        if !key.is_empty() && !out.iter().any(|x| x == key) {
            out.push(key.to_owned())
        };
        rest = &after[end + 2..];
    }
    out
}
fn substitute(template: &str, bindings: &BTreeMap<String, Value>) -> Result<Value> {
    let names = placeholders(template);
    if names.len() == 1 && template.trim() == format!("{{{{{}}}}}", names[0]) {
        return Ok(bindings[&names[0]].clone());
    }
    let mut text = template.to_owned();
    for name in names {
        let Some(value) = bindings.get(&name) else {
            bail!("missing sweep binding {name}")
        };
        text = text.replace(&format!("{{{{{name}}}}}"), &scalar(value)?);
    }
    Ok(Value::String(text))
}
fn scalar(value: &Value) -> Result<String> {
    match value {
        Value::String(s) => Ok(s.clone()),
        Value::Number(n) => Ok(n.to_string()),
        Value::Bool(b) => Ok(b.to_string()),
        Value::Null => Ok("null".into()),
        Value::Array(_) | Value::Object(_) => bail!("embedded sweep placeholder must be scalar"),
    }
}

pub fn apply(root: &mut Value, fields: &BTreeMap<String, Value>) -> Result<()> {
    for (path, value) in fields {
        let mut node = &mut *root;
        let parts = parse_path(path)?;
        for (index, part) in parts.iter().enumerate() {
            let last = index + 1 == parts.len();
            node = step(node, part, last, value)?;
        }
    }
    Ok(())
}
#[derive(Debug)]
enum Part {
    Key(String),
    Index(usize),
    Select(String, String),
}
fn parse_path(path: &str) -> Result<Vec<Part>> {
    let mut out = Vec::new();
    for raw in path.split('.') {
        if let Some(open) = raw.find("[name=") {
            let name = &raw[..open];
            let val = raw[open + 6..]
                .strip_suffix(']')
                .ok_or_else(|| anyhow::anyhow!("invalid selector {raw}"))?
                .trim_matches(['\"', '\'']);
            if !name.is_empty() {
                out.push(Part::Key(name.into()));
            }
            out.push(Part::Select("name".into(), val.into()));
        } else if let Ok(i) = raw.parse() {
            out.push(Part::Index(i));
        } else if !raw.is_empty() {
            out.push(Part::Key(raw.into()));
        }
    }
    if out.is_empty() {
        bail!("empty patch path")
    }
    Ok(out)
}
fn step<'a>(node: &'a mut Value, part: &Part, last: bool, value: &Value) -> Result<&'a mut Value> {
    match part {
        Part::Key(key) => {
            let obj = node
                .as_object_mut()
                .ok_or_else(|| anyhow::anyhow!("path expects object at {key}"))?;
            if last {
                obj.insert(key.clone(), value.clone());
                return Ok(obj.get_mut(key).unwrap());
            }
            Ok(obj
                .entry(key.clone())
                .or_insert(Value::Object(Default::default())))
        }
        Part::Index(i) => {
            let arr = node
                .as_array_mut()
                .ok_or_else(|| anyhow::anyhow!("path expects array"))?;
            if *i >= arr.len() {
                bail!("array index out of bounds")
            };
            if last {
                arr[*i] = value.clone();
            }
            Ok(&mut arr[*i])
        }
        Part::Select(key, want) => {
            let arr = node
                .as_array_mut()
                .ok_or_else(|| anyhow::anyhow!("selector expects array"))?;
            let item = arr
                .iter_mut()
                .find(|v| v.get(key).and_then(Value::as_str) == Some(want))
                .ok_or_else(|| anyhow::anyhow!("selector {key}={want} not found"))?;
            if last {
                *item = value.clone();
            }
            Ok(item)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scalar_and_combined_are_deterministic() {
        let mut p = BTreeMap::new();
        p.insert("model.temperature".into(), "{{value}}".into());
        assert_eq!(
            expand("t", &p, &[Value::from(0), Value::from(0.3)])
                .unwrap()
                .len(),
            2
        );
        let mut q = BTreeMap::new();
        q.insert("model.temperature".into(), "{{temp}}".into());
        q.insert("prompts[name=base].path".into(), "{{prompt}}".into());
        let v = serde_json::json!({"temp":0,"prompt":"strict.md"});
        assert_eq!(
            expand("x", &q, &[v]).unwrap()[0].fields["model.temperature"],
            Value::from(0)
        );
    }
    #[test]
    fn expansion_scales_linearly() {
        let mut patch = BTreeMap::new();
        patch.insert("model.temperature".into(), "{{value}}".into());
        let values = (0..1000).map(Value::from).collect::<Vec<_>>();
        let start = std::time::Instant::now();
        assert_eq!(expand("bench", &patch, &values).unwrap().len(), 1000);
        assert!(start.elapsed() < std::time::Duration::from_secs(1));
    }
    #[test]
    fn selector_patch() {
        let mut root = serde_json::json!({"prompts":[{"name":"base","path":"old"}]});
        let mut f = BTreeMap::new();
        f.insert("prompts[name=base].path".into(), Value::from("new"));
        apply(&mut root, &f).unwrap();
        assert_eq!(root["prompts"][0]["path"], "new");
    }
}
