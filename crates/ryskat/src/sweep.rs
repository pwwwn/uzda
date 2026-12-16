use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

use crate::{Candidate, Sweep};

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Part<'a> {
    Key(&'a str),
    Named(&'a str),
}

struct Field<'a> {
    path: &'a str,
    parts: Vec<Part<'a>>,
    choices: &'a [Value],
}

pub(super) fn candidate_count(sweeps: &[Sweep], bases: usize) -> Result<usize> {
    Ok(dimensions(sweeps, bases)?.1)
}

pub(super) fn expand(name: &str, harness: Value, sweeps: &[Sweep]) -> Result<Vec<Candidate>> {
    let count = candidate_count(sweeps, 1)?;
    expand_ordinals(name, harness, sweeps, &(0..count).collect::<Vec<_>>())
}

pub(super) fn expand_ordinals(
    name: &str,
    harness: Value,
    sweeps: &[Sweep],
    ordinals: &[usize],
) -> Result<Vec<Candidate>> {
    ensure!(valid_name(name), "invalid harness name {name:?}");
    let (dimensions, count) = dimensions(sweeps, 1)?;
    ensure!(
        ordinals.iter().all(|&ordinal| ordinal < count),
        "sweep candidate index out of range"
    );
    if sweeps.is_empty() {
        return Ok(vec![Candidate {
            id: name.to_owned(),
            display_name: name.to_owned(),
            harness_name: name.to_owned(),
            values: BTreeMap::new(),
            sweep_labels: BTreeMap::new(),
            harness,
            replay: None,
        }]);
    }

    // Resolve against the original harness: sweeping an item's name must not
    // redirect another field's selector in the same candidate.
    let pointers = dimensions
        .iter()
        .map(|fields| {
            fields
                .iter()
                .map(|field| {
                    resolve(&harness, &field.parts)
                        .with_context(|| format!("invalid sweep path {:?}", field.path))
                })
                .collect::<Result<Vec<_>>>()
        })
        .collect::<Result<Vec<_>>>()?;
    let labels: Vec<_> = dimensions
        .iter()
        .map(|fields| match fields.as_slice() {
            [field] => choice_labels(field.choices),
            _ => Vec::new(),
        })
        .collect();
    let groups: Vec<_> = sweeps
        .iter()
        .zip(&dimensions)
        .zip(pointers)
        .zip(labels)
        .collect();

    let mut candidates = Vec::new();
    candidates
        .try_reserve_exact(ordinals.len())
        .context("reserve sweep candidates")?;
    for &ordinal in ordinals {
        let mut harness = harness.clone();
        let mut values = BTreeMap::new();
        let mut sweep_labels = BTreeMap::new();
        let mut segments = Vec::with_capacity(groups.len());

        let mut remainder = ordinal;
        // Decode in manifest order: the first sweep and field vary fastest.
        for (((sweep, fields), pointers), id_labels) in &groups {
            let start = remainder;
            let mut selected = serde_json::Map::new();
            let mut single = None;
            for (field, pointer) in fields.iter().zip(pointers) {
                let index = remainder % field.choices.len();
                remainder /= field.choices.len();
                let value = &field.choices[index];
                *harness
                    .pointer_mut(pointer)
                    .context("resolved sweep path disappeared")? = value.clone();

                if fields.len() == 1 {
                    single = Some((index, value.clone()));
                } else {
                    selected.insert(field.path.to_owned(), value.clone());
                }
            }
            let (segment, display_label, value) = match single {
                Some((index, value)) => (
                    format!(".{}-{}", sweep.name, id_labels[index]),
                    display_label(index, &value),
                    value,
                ),
                None => {
                    let size: usize = fields.iter().map(|field| field.choices.len()).product();
                    let ordinal = start % size + 1;
                    (
                        format!(".{}-{ordinal}", sweep.name),
                        ordinal.to_string(),
                        Value::Object(selected),
                    )
                }
            };
            segments.push(segment);
            sweep_labels.insert(sweep.name.clone(), display_label);
            values.insert(sweep.name.clone(), value);
        }
        let mut id = name.to_owned();
        for segment in &segments {
            id.push_str(segment);
        }
        // Keep the visible identifier compact. The full sweep assignment is
        // emitted in the report legend rather than duplicated in every row.
        let display_name = format!("{name}-{}", ordinal + 1);
        candidates.push(Candidate {
            id,
            display_name,
            harness_name: name.to_owned(),
            values,
            sweep_labels,
            harness,
            replay: None,
        });
    }
    Ok(candidates)
}

fn dimensions(sweeps: &[Sweep], bases: usize) -> Result<(Vec<Vec<Field<'_>>>, usize)> {
    let mut names = BTreeSet::new();
    let mut paths = BTreeMap::new();
    let mut count = bases;
    let mut groups = Vec::with_capacity(sweeps.len());
    for sweep in sweeps {
        ensure!(
            valid_name(&sweep.name),
            "invalid sweep name {:?}",
            sweep.name
        );
        ensure!(
            names.insert(&sweep.name),
            "duplicate sweep name {:?}",
            sweep.name
        );
        ensure!(
            !sweep.fields.is_empty(),
            "sweep {:?} has no fields",
            sweep.name
        );
        let mut fields = Vec::with_capacity(sweep.fields.len());
        for (path, choices) in &sweep.fields {
            ensure!(
                !matches!(path.as_str(), "patch" | "values"),
                "legacy sweep field {path:?}; specify direct paths instead"
            );
            ensure!(!choices.is_empty(), "empty sweep list at {path:?}");
            let parts = parse_path(path)?;
            ensure!(
                paths.insert(parts.clone(), path).is_none(),
                "duplicate sweep path {path:?}"
            );
            count = count
                .checked_mul(choices.len())
                .context("candidate count overflow")?;
            fields.push(Field {
                path,
                parts,
                choices,
            });
        }
        groups.push(fields);
    }
    // In sorted token order, any descendant follows its ancestor contiguously.
    let mut paths = paths.iter().peekable();
    while let Some((parts, path)) = paths.next() {
        if let Some((next, other)) = paths.peek() {
            ensure!(
                !next.starts_with(parts),
                "overlapping sweep paths {path:?} and {other:?}"
            );
        }
    }
    Ok((groups, count))
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

pub(super) fn resolve_prompt_text_path(root: &Value, path: &str) -> Result<String> {
    let parts = parse_path(path)?;
    ensure!(
        matches!(
            parts.as_slice(),
            [Part::Key("prompts"), Part::Named(_), Part::Key("text")]
        ),
        "smith paths must select a named prompt text, for example prompts[research].text"
    );
    let pointer = resolve(root, &parts)?;
    ensure!(
        root.pointer(&pointer).is_some_and(Value::is_string),
        "smith path {path:?} must point to prompt text"
    );
    Ok(pointer)
}

fn parse_path(path: &str) -> Result<Vec<Part<'_>>> {
    fn valid_token(token: &str) -> bool {
        !token.is_empty()
            && !token
                .chars()
                .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '[' | ']' | '{' | '}'))
    }

    let mut parts = Vec::new();
    for segment in path.split('.') {
        if let Some((key, selector)) = segment.split_once('[') {
            let selector = selector
                .strip_suffix(']')
                .with_context(|| format!("invalid sweep path {path:?}"))?;
            ensure!(
                valid_token(key) && valid_token(selector) && !selector.contains(['=', '\'', '"']),
                "invalid named selector in sweep path {path:?}; use field[name]"
            );
            parts.push(Part::Key(key));
            parts.push(Part::Named(selector));
        } else {
            ensure!(valid_token(segment), "invalid sweep path {path:?}");
            parts.push(Part::Key(segment));
        }
    }
    Ok(parts)
}

fn resolve(root: &Value, parts: &[Part<'_>]) -> Result<String> {
    let mut node = root;
    let mut pointer = String::new();
    for part in parts {
        pointer.push('/');
        match part {
            Part::Key(key) => {
                node = node
                    .as_object()
                    .context("expected an object")?
                    .get(*key)
                    .with_context(|| format!("missing field {key:?}"))?;
                pointer.push_str(&key.replace('~', "~0").replace('/', "~1"));
            }
            Part::Named(name) => {
                let mut matches = node
                    .as_array()
                    .context("named selector expects an array")?
                    .iter()
                    .enumerate()
                    .filter(|(_, item)| item.get("name").and_then(Value::as_str) == Some(*name));
                let (index, item) = matches
                    .next()
                    .with_context(|| format!("selector [{name}] not found"))?;
                ensure!(matches.next().is_none(), "ambiguous selector [{name}]");
                node = item;
                pointer.push_str(&index.to_string());
            }
        }
    }
    Ok(pointer)
}

fn display_label(index: usize, value: &Value) -> String {
    match value {
        Value::Number(_) | Value::Bool(_) | Value::Null => value.to_string(),
        // A one-based index points to the manifest choice without printing its body.
        _ => (index + 1).to_string(),
    }
}

fn choice_labels(choices: &[Value]) -> Vec<String> {
    let labels: Vec<_> = choices
        .iter()
        .enumerate()
        .map(|(index, value)| match value {
            Value::Number(_) | Value::Bool(_) | Value::Null => {
                value.to_string().replace('.', "_").replace('+', "")
            }
            _ => (index + 1).to_string(),
        })
        .collect();
    let mut counts = BTreeMap::new();
    for label in &labels {
        *counts.entry(label.as_str()).or_insert(0) += 1;
    }
    // An underscore prefix cannot occur in a natural label. Use it for all
    // colliding choices, including repeated values and string ordinals.
    labels
        .iter()
        .enumerate()
        .map(|(index, label)| {
            if counts[label.as_str()] > 1 {
                format!("_{}", index + 1)
            } else {
                label.clone()
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sweep(name: &str, fields: &[(&str, Vec<Value>)]) -> Sweep {
        Sweep {
            name: name.into(),
            fields: fields
                .iter()
                .map(|(path, values)| ((*path).into(), values.clone()))
                .collect(),
        }
    }

    #[test]
    fn forms_cartesian_product_of_every_field() {
        let sweeps = [
            sweep(
                "settings",
                &[
                    ("model.params", vec![json!({"token": 1}), json!([false])]),
                    (
                        "model.enabled",
                        vec![json!(true), json!(false), Value::Null],
                    ),
                ],
            ),
            sweep(
                "prompt",
                &[("prompts[research].text", vec![json!("one"), json!("two")])],
            ),
        ];
        assert_eq!(candidate_count(&sweeps, 3).unwrap(), 36);
        assert!(candidate_count(&sweeps, usize::MAX).is_err());
        let base = json!({"model": {"params": {}, "enabled": false}, "prompts": [{"name": "research", "text": "old"}]});
        let candidates = expand("other", base, &sweeps).unwrap();
        assert_eq!(candidates.len(), 12);
        for (i, candidate) in candidates.iter().enumerate() {
            let enabled = [json!(true), json!(false), Value::Null][i % 3].clone();
            let params = [json!({"token": 1}), json!([false])][i / 3 % 2].clone();
            let text = ["one", "two"][i / 6];
            assert_eq!(
                candidate.id,
                format!("other.settings-{}.prompt-{}", i % 6 + 1, i / 6 + 1)
            );
            assert_eq!(
                candidate.harness["model"],
                json!({"enabled": enabled, "params": params})
            );
            assert_eq!(candidate.harness["prompts"][0]["text"], text);
            assert_eq!(
                candidate.values["settings"],
                json!({"model.enabled": enabled, "model.params": params})
            );
            assert_eq!(candidate.values["prompt"], text);
        }
    }

    #[test]
    fn keeps_example_ids_and_disambiguates_colliding_labels() {
        let base = json!({"temperature": 1, "text": "old"});
        let sweeps = [
            sweep(
                "temperature",
                &[("temperature", vec![json!(0.0), json!(0.2)])],
            ),
            sweep(
                "workflow",
                &[("text", vec![json!("../../unsafe"), json!("next")])],
            ),
        ];
        let candidates = expand("base", base.clone(), &sweeps).unwrap();
        assert_eq!(candidates[0].id, "base.temperature-0_0.workflow-1");
        assert_eq!(candidates[1].id, "base.temperature-0_2.workflow-1");
        assert_eq!(candidates[2].id, "base.temperature-0_0.workflow-2");
        assert_eq!(candidates[0].display_name, "base-1");
        assert_eq!(candidates[2].display_name, "base-3");
        assert_eq!(candidates[1].harness["text"], "../../unsafe");
        assert_eq!(candidates[2].harness["text"], "next");
        assert_eq!(candidates[0].sweep_labels["temperature"], "0.0");
        assert_eq!(candidates[1].sweep_labels["temperature"], "0.2");
        assert_eq!(candidates[1].sweep_labels["workflow"], "1");
        assert_eq!(candidates[2].sweep_labels["workflow"], "2");
        assert_eq!(candidates[2].sweep_labels["temperature"], "0.0");
        assert_eq!(candidates[3].sweep_labels["workflow"], "2");
        assert_eq!(candidates[3].sweep_labels["temperature"], "0.2");

        let collisions = [sweep(
            "workflow",
            &[(
                "text",
                vec![json!("x"), json!(1), json!(1), json!({"/":[1]})],
            )],
        )];
        let expanded = expand("base", base.clone(), &collisions).unwrap();
        assert_eq!(
            expanded
                .iter()
                .map(|c| c.sweep_labels["workflow"].as_str())
                .collect::<Vec<_>>(),
            ["1", "1", "1", "4"]
        );
        let ids = |base: Value| {
            expand("base", base, &collisions)
                .unwrap()
                .into_iter()
                .map(|c| c.id)
                .collect::<Vec<_>>()
        };
        let first = ids(base.clone());
        assert_eq!(first, ids(base));
        assert_eq!(
            first,
            [
                "base.workflow-_1",
                "base.workflow-_2",
                "base.workflow-_3",
                "base.workflow-4"
            ]
        );
    }

    #[test]
    fn rejects_invalid_and_legacy_dimensions() {
        let one = vec![json!(1)];
        for path in [
            "",
            ".x",
            "x..y",
            "x.",
            "x[]",
            "x[name=first]",
            "x['first']",
            "x[first][second]",
            "x[first",
            "x]",
            "{{path}}",
            "patch",
            "values",
        ] {
            assert!(
                candidate_count(&[sweep("test", &[(path, one.clone())])], 1).is_err(),
                "accepted {path:?}"
            );
        }
        assert!(
            serde_json::from_value::<Sweep>(json!({"name":"old", "patch":"x", "values":[1]}))
                .is_err()
        );
        assert!(candidate_count(&[sweep("test", &[])], 1).is_err());
        assert!(candidate_count(&[sweep("test", &[("x", vec![])])], 1).is_err());
        assert!(candidate_count(&[sweep("../unsafe", &[("x", one.clone())])], 1).is_err());
        assert!(expand("../unsafe", json!({}), &[]).is_err());
        assert!(
            candidate_count(
                &[
                    sweep("same", &[("x", one.clone())]),
                    sweep("same", &[("y", one)])
                ],
                1
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_duplicate_and_overlapping_paths() {
        for (left, right) in [
            ("x", "x"),
            ("x", "x.y"),
            ("items", "items[first].text"),
            ("items[first]", "items[first].text"),
        ] {
            let sweeps = [
                sweep("left", &[(left, vec![json!(1)])]),
                sweep("right", &[(right, vec![json!(2)])]),
            ];
            assert!(
                candidate_count(&sweeps, 1).is_err(),
                "accepted {left:?} and {right:?}"
            );
        }
    }

    #[test]
    fn requires_paths_to_resolve_uniquely_in_the_original_harness() {
        let base = json!({"prompts": [{"name": "first", "text": null}, {"name": "second", "text": "old"}], "scalar": 1});
        for path in [
            "missing",
            "prompts[first].missing",
            "prompts[missing].text",
            "prompts.0.text",
            "scalar.child",
            "scalar[first]",
        ] {
            assert!(
                expand(
                    "base",
                    base.clone(),
                    &[sweep("test", &[(path, vec![json!(1)])])]
                )
                .is_err(),
                "accepted {path:?}"
            );
        }
        let test = [sweep(
            "test",
            &[("prompts[first].text", vec![json!("new")])],
        )];
        let duplicate =
            json!({"prompts": [{"name":"first", "text":"a"}, {"name":"first", "text":"b"}]});
        let Err(error) = expand("base", duplicate, &test) else {
            panic!("accepted ambiguous selector")
        };
        assert!(format!("{error:#}").contains("ambiguous selector"));

        let both = [
            sweep("rename", &[("prompts[first].name", vec![json!("second")])]),
            sweep("edit", &[("prompts[first].text", vec![json!("new")])]),
        ];
        let candidates = expand("base", base, &both).unwrap();
        assert_eq!(
            candidates[0].harness["prompts"][0],
            json!({"name":"second", "text":"new"})
        );
        assert_eq!(candidates[0].harness["prompts"][1]["text"], "old");
    }

    #[test]
    fn resolves_named_prompt_text_for_smith() {
        let harness = serde_json::json!({
            "prompts": [{"name": "research", "text": "Search carefully."}]
        });
        assert_eq!(
            resolve_prompt_text_path(&harness, "prompts[research].text").unwrap(),
            "/prompts/0/text"
        );
    }

    #[test]
    fn rejects_invalid_smith_prompt_paths() {
        let harness = serde_json::json!({
            "prompts": [{"name": "research", "text": "Search carefully."}]
        });
        assert!(resolve_prompt_text_path(&harness, "prompts[missing].text").is_err());
        assert!(resolve_prompt_text_path(&harness, "prompts[research].name").is_err());
        assert!(resolve_prompt_text_path(&harness, "/prompts/0/text").is_err());
    }

    #[test]
    fn no_sweeps_returns_the_unchanged_base() {
        let base = json!({"a": 1});
        assert_eq!(candidate_count(&[], 3).unwrap(), 3);
        let candidates = expand("base", base.clone(), &[]).unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].id, "base");
        assert!(candidates[0].values.is_empty());
        assert_eq!(candidates[0].harness, base);
    }
}
