use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::future::Future;
use std::io::{self, IsTerminal, Write};
use std::time::Duration;

const CYAN: &str = "\x1b[36m";
const GREEN: &str = "\x1b[32m";
const RED: &str = "\x1b[31m";
const YELLOW: &str = "\x1b[33m";
const MAGENTA: &str = "\x1b[35m";
const DIM: &str = "\x1b[2m";
const ERASE_LINE: &str = "\r\x1b[2K";

/// Incremental tournament tables. Redirected output contains no terminal codes.
pub struct Output {
    stdout: io::Stdout,
    tty: bool,
    color: bool,
    has_candidate: bool,
    stage_only: bool,
    stages_started: bool,
}

impl Output {
    pub fn stdout() -> Self {
        let stdout = io::stdout();
        let tty = stdout.is_terminal();
        Self {
            stdout,
            tty,
            color: tty && std::env::var_os("NO_COLOR").is_none(),
            has_candidate: false,
            stage_only: false,
            stages_started: false,
        }
    }

    pub fn comment(&mut self, text: &str) -> io::Result<()> {
        let mut output = String::new();
        for line in if text.is_empty() { "\n" } else { text }.lines() {
            let line = visible(line);
            let comment = if line.is_empty() {
                "#".to_owned()
            } else {
                format!("# {line}")
            };
            writeln!(output, "{}", self.paint(&comment, "\x1b[2;3m")).unwrap();
        }
        write_stdout(&self.stdout, &output)
    }

    pub fn stage_only(&mut self) {
        self.stage_only = true;
    }

    pub fn candidates_table(
        &mut self,
        entries: &[(usize, &str, &BTreeMap<String, String>)],
    ) -> io::Result<()> {
        let mut header = vec!["№".to_owned(), "harness".to_owned()];
        if let Some((_, _, labels)) = entries.first() {
            header.extend(labels.keys().cloned());
        }
        let rows: Vec<_> = entries
            .iter()
            .map(|(number, harness, labels)| {
                let mut cells = vec![number.to_string(), (*harness).to_owned()];
                cells.extend(
                    header
                        .iter()
                        .skip(2)
                        .map(|key| labels.get(key).cloned().unwrap_or_else(|| "—".into())),
                );
                (cells, &[YELLOW, MAGENTA, CYAN][..])
            })
            .collect();
        self.table("candidates", header, rows)
    }

    pub fn candidate(&mut self, name: &str) -> io::Result<()> {
        if self.stage_only {
            return Ok(());
        }
        let output = format!(
            "{}- {}: {}\n  {}:\n",
            if self.has_candidate { "\n" } else { "" },
            self.paint("name", CYAN),
            scalar(name),
            self.paint("datasets", CYAN),
        );
        write_stdout(&self.stdout, &output)?;
        self.has_candidate = true;
        Ok(())
    }

    pub fn dataset(&mut self, name: &str, metrics: &[(String, Option<f64>)]) -> io::Result<()> {
        if self.stage_only {
            return Ok(());
        }
        let mut output = format!(
            "    - {}: {}\n      {}:",
            self.paint("name", CYAN),
            scalar(name),
            self.paint("metrics", CYAN),
        );
        let mut measured = metrics
            .iter()
            .filter_map(|(key, value)| value.map(|value| (key, value)))
            .peekable();
        if measured.peek().is_none() {
            output.push_str(" {}\n");
        } else {
            output.push('\n');
            for (key, value) in measured {
                let key = self.paint(&scalar(key), CYAN);
                let value = self.paint(&format_number(value), YELLOW);
                writeln!(output, "        {key}: {value}").unwrap();
            }
        }
        write_stdout(&self.stdout, &output)
    }

    pub fn stage_table(
        &mut self,
        stage: &str,
        selected: &[String],
        ranked: &[(&str, &BTreeMap<String, Option<f64>>)],
        candidates: &[(&str, usize)],
        metrics: &[String],
    ) -> io::Result<()> {
        let header = std::iter::once("№")
            .chain(metrics.iter().map(|metric| short_metric(metric)))
            .chain(std::iter::once("result"))
            .map(str::to_owned)
            .collect();
        let rows = ranked
            .iter()
            .map(|(name, values)| {
                let number = candidates
                    .iter()
                    .find(|(id, _)| id == name)
                    .map(|(_, number)| number.to_string())
                    .expect("ranked candidate has a number");
                let mut cells = vec![number];
                cells.extend(metrics.iter().map(|metric| {
                    values
                        .get(metric)
                        .copied()
                        .flatten()
                        .map_or_else(|| "—".to_owned(), format_number)
                }));
                let advances = selected.iter().any(|candidate| candidate == name);
                cells.push(if advances { "advanced" } else { "eliminated" }.into());
                let colors = if advances {
                    &[YELLOW, GREEN][..]
                } else {
                    &[YELLOW, RED][..]
                };
                (cells, colors)
            })
            .collect();
        self.table(&format!("stage: {stage}"), header, rows)
    }

    fn table(
        &self,
        title: &str,
        header: Vec<String>,
        rows: Vec<(Vec<String>, &[&str])>,
    ) -> io::Result<()> {
        let header: Vec<_> = header.iter().map(|cell| visible(cell)).collect();
        let rows: Vec<_> = rows
            .into_iter()
            .map(|(cells, colors)| {
                (
                    cells.iter().map(|cell| visible(cell)).collect::<Vec<_>>(),
                    colors,
                )
            })
            .collect();
        let mut widths: Vec<_> = header.iter().map(|cell| cell.chars().count()).collect();
        for (cells, _) in &rows {
            for (width, cell) in widths.iter_mut().zip(cells) {
                *width = (*width).max(cell.chars().count());
            }
        }
        let prefix = self.paint("#", DIM);
        let mut output = format!("{prefix} {}\n", self.paint(&visible(title), "\x1b[1;35m"));
        for (cells, colors) in std::iter::once((header, &["\x1b[1;36m"][..])).chain(rows) {
            write!(output, "{prefix} ").unwrap();
            for (index, (cell, width)) in cells.iter().zip(&widths).enumerate() {
                if index > 0 {
                    output.push_str("  ");
                }
                let color = if index == cells.len() - 1 || colors.len() == 3 {
                    colors[index.min(colors.len() - 1)]
                } else {
                    colors[0]
                };
                output.push_str(&self.paint(cell, color));
                if index + 1 < cells.len() {
                    output.extend(std::iter::repeat_n(' ', width - cell.chars().count()));
                }
            }
            output.push('\n');
        }
        writeln!(output, "{prefix}").unwrap();
        write_stdout(&self.stdout, &output)
    }

    pub fn selection(&mut self, checks: &[(String, bool)], outcome: &str) -> io::Result<()> {
        if self.stage_only {
            return Ok(());
        }
        let mut output = format!(
            "  {}:\n    {}:",
            self.paint("select", CYAN),
            self.paint("checks", CYAN),
        );
        if checks.is_empty() {
            output.push_str(" {}\n");
        } else {
            output.push('\n');
            for (key, passed) in checks {
                let key = self.paint(&scalar(key), CYAN);
                let value = if *passed {
                    self.paint("true", GREEN)
                } else {
                    self.paint("false", RED)
                };
                writeln!(output, "      {key}: {value}").unwrap();
            }
        }
        let value = scalar(outcome);
        let value = match outcome {
            "eligible" => self.paint(&value, GREEN),
            "rejected" => self.paint(&value, RED),
            _ => value,
        };
        writeln!(output, "    {}: {value}", self.paint("outcome", CYAN)).unwrap();
        write_stdout(&self.stdout, &output)
    }

    pub async fn working<F: Future>(
        &mut self,
        label: &str,
        done: &std::cell::Cell<usize>,
        total: usize,
        future: F,
    ) -> io::Result<F::Output> {
        if !self.tty {
            return Ok(future.await);
        }

        let mut spinner = Spinner {
            stdout: &self.stdout,
            visible: false,
        };
        let mut future = std::pin::pin!(future);
        let mut interval = tokio::time::interval(Duration::from_millis(100));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let label = visible(label);
        let mut frames = ['|', '/', '-', '\\'].into_iter().cycle();
        let result = loop {
            tokio::select! {
                biased;
                result = &mut future => break result,
                _ = interval.tick() => {
                    let frame = frames.next().unwrap();
                    spinner.visible = true;
                    let current = done.get();
                    let width = 24usize;
                    let filled = width
                        .saturating_mul(current.min(total))
                        .checked_div(total)
                        .unwrap_or(0);
                    let frame = self.paint(&frame.to_string(), "\x1b[1;35m");
                    let label = self.paint(&label, "\x1b[3;36m");
                    let filled_bar = self.paint(&"█".repeat(filled), "\x1b[1;32m");
                    let empty_bar = self.paint(&"░".repeat(width - filled), "\x1b[2;34m");
                    let count = self.paint(&format!("{current}/{total}"), YELLOW);
                    let progress = format!("{frame} {label} [{filled_bar}{empty_bar}] {count}");
                    write_stdout(spinner.stdout, &format!("{ERASE_LINE}{progress}"))?;
                }
            }
        };
        spinner.clear()?;
        Ok(result)
    }

    fn paint(&self, value: &str, color: &str) -> String {
        if self.color {
            format!("{color}{value}\x1b[0m")
        } else {
            value.to_owned()
        }
    }
}

fn short_metric(name: &str) -> &str {
    match name {
        "single_line" => "line",
        "length_max" => "short",
        "tokens" => "tok",
        "wall" => "sec",
        other => other,
    }
}

// Clear the transient line even if the caller cancels `working`.
struct Spinner<'a> {
    stdout: &'a io::Stdout,
    visible: bool,
}

impl Spinner<'_> {
    fn clear(&mut self) -> io::Result<()> {
        if self.visible {
            write_stdout(self.stdout, ERASE_LINE)?;
            self.visible = false;
        }
        Ok(())
    }
}

impl Drop for Spinner<'_> {
    fn drop(&mut self) {
        let _ = self.clear();
    }
}

fn write_stdout(stdout: &io::Stdout, text: &str) -> io::Result<()> {
    let mut lock = stdout.lock();
    lock.write_all(text.as_bytes())?;
    lock.flush()
}

fn needs_escape(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{2028}' | '\u{2029}' | '\u{feff}' | '\u{fffe}' | '\u{ffff}'
        )
}

fn visible(value: &str) -> String {
    let mut output = String::new();
    for c in value.chars() {
        if needs_escape(c) {
            output.extend(c.escape_default());
        } else {
            output.push(c);
        }
    }
    output
}

fn scalar(value: &str) -> String {
    // Keep ordinary names plain, but quote syntax and values that could be
    // implicitly typed as numbers, timestamps, booleans, or null.
    if is_safe_plain_scalar(value) {
        return value.to_owned();
    }
    let mut output = String::from("\"");
    for c in value.chars() {
        match c {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push_str("\\t"),
            c if needs_escape(c) => write!(output, "\\u{:04x}", u32::from(c)).unwrap(),
            c => output.push(c),
        }
    }
    output.push('"');
    output
}

fn is_safe_plain_scalar(value: &str) -> bool {
    let Some(first) = value.chars().next() else {
        return false;
    };
    if first.is_ascii_digit()
        || matches!(first, '-' | '?' | '+' | '~')
        || value.trim() != value
        || matches!(value, "<<" | "=")
        || value.starts_with("...")
        || value
            .chars()
            .any(|c| needs_escape(c) || ":#[]{},&*!|>'\"%@`".contains(c))
    {
        return false;
    }
    !matches!(
        value.to_ascii_lowercase().as_str(),
        "null" | "true" | "false" | "y" | "n" | "yes" | "no" | "on" | "off" | ".inf" | ".nan"
    ) && value.parse::<f64>().is_err()
}

fn format_number(value: f64) -> String {
    if value.is_nan() {
        ".nan".to_owned()
    } else if value == f64::INFINITY {
        ".inf".to_owned()
    } else if value == f64::NEG_INFINITY {
        "-.inf".to_owned()
    } else {
        format!("{value:.2}")
    }
}

#[cfg(test)]
mod tests {
    use super::{Output, format_number, scalar, visible};

    #[test]
    fn leaves_ordinary_names_plain() {
        assert_eq!(scalar("baseline"), "baseline");
        assert_eq!(scalar("validation set"), "validation set");
    }

    #[test]
    fn quotes_ambiguous_values_and_escapes_controls() {
        for value in [
            "",
            "true",
            "0x10",
            "2026-12-11",
            ".inf",
            "a: b",
            "a # b",
            "<<",
        ] {
            assert_eq!(scalar(value), format!("\"{value}\""));
        }
        assert_eq!(scalar("\"\\\n\x1b\u{85}"), "\"\\\"\\\\\\n\\u001b\\u0085\"");
        assert_eq!(
            visible("progress\r\x1b\u{2028}"),
            "progress\\r\\u{1b}\\u{2028}"
        );
    }

    #[test]
    fn rounds_metrics_without_turning_them_into_strings() {
        assert_eq!(format_number(1.0 / 3.0), "0.33");
        assert_eq!(format_number(8.954997836333332), "8.95");
        assert_eq!(format_number(1.0), "1.00");
    }

    #[test]
    fn formats_non_finite_numbers_as_yaml() {
        assert_eq!(format_number(f64::NAN), ".nan");
        assert_eq!(format_number(f64::INFINITY), ".inf");
        assert_eq!(format_number(f64::NEG_INFINITY), "-.inf");
    }

    #[test]
    fn non_tty_work_can_run_without_a_time_driver() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut output = Output::stdout();
        output.tty = false;
        assert_eq!(
            runtime
                .block_on(output.working("work", &std::cell::Cell::new(0), 1, async { 42 }))
                .unwrap(),
            42
        );
    }
}
