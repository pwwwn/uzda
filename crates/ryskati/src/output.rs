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

const ERASE_LINE: &str = "\x1b[1G\x1b[2K";

pub enum RoundOutcome<'a> {
    Ranked {
        selected: &'a [String],
        last_round: bool,
    },
    Skipped,
    Incomplete,
}

/// Incremental tournament tables. Redirected output contains no terminal codes.
pub struct Output {
    stdout: io::Stdout,
    tty: bool,
    color: bool,
    progress_active: bool,
}

impl Drop for Output {
    fn drop(&mut self) {
        let _ = self.finish_progress();
    }
}

impl Output {
    pub fn stdout() -> Self {
        let stdout = io::stdout();
        let tty = stdout.is_terminal();
        Self {
            stdout,
            tty,
            color: tty && std::env::var_os("NO_COLOR").is_none(),
            progress_active: false,
        }
    }

    pub fn comment(&mut self, text: &str) -> io::Result<()> {
        self.finish_progress()?;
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

    /// Starts the append-only evaluation scalar for a stage.
    pub fn begin_stage_table(&mut self, stage: &str, metrics: &[String]) -> io::Result<()> {
        self.finish_progress()?;
        let header = std::iter::once("№")
            .chain(metrics.iter().map(|metric| short_metric(metric)))
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let output = format!(
            "- stage: {}\n  eval: |\n    {}\n",
            scalar(stage),
            header.join("\t")
        );
        write_stdout(&self.stdout, &output)
    }

    pub fn append_stage_row(
        &mut self,
        number: usize,
        values: &BTreeMap<String, Option<f64>>,
        metrics: &[String],
    ) -> io::Result<()> {
        self.finish_progress()?;
        let mut cells = vec![number.to_string()];
        cells.extend(metrics.iter().map(|metric| {
            values
                .get(metric)
                .copied()
                .flatten()
                .map_or_else(|| "—".to_owned(), format_number)
        }));
        let mut output = String::from("    ");
        for (index, cell) in cells.iter().enumerate() {
            if index > 0 {
                output.push('\t');
            }
            output.push_str(&self.paint(&visible(cell), if index == 0 { YELLOW } else { CYAN }));
        }
        output.push('\n');
        write_stdout(&self.stdout, &output)
    }

    pub fn stage_result(&mut self, stage: &str, outcome: RoundOutcome<'_>) -> io::Result<()> {
        let text = match outcome {
            RoundOutcome::Ranked { .. } => return Ok(()),
            RoundOutcome::Skipped => format!("{stage}: skipped"),
            RoundOutcome::Incomplete => format!("{stage}: incomplete"),
        };
        self.comment(&text)
    }

    pub fn stage_winners(
        &mut self,
        entries: &[(usize, &str, &BTreeMap<String, String>)],
    ) -> io::Result<()> {
        self.finish_progress()?;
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
        let mut output = String::from("  win: |\n");
        self.table(&mut output, "    ", header, rows);
        write_stdout(&self.stdout, &output)
    }

    fn table(
        &self,
        output: &mut String,
        indent: &str,
        header: Vec<String>,
        rows: Vec<(Vec<String>, &[&str])>,
    ) {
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
        for (cells, colors) in std::iter::once((header, &["\x1b[1;36m"][..])).chain(rows) {
            output.push_str(indent);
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
    }

    pub async fn working<F: Future>(
        &mut self,
        label: &str,
        done: &std::cell::Cell<usize>,
        total: usize,
        status: &std::cell::RefCell<String>,
        future: F,
    ) -> io::Result<F::Output> {
        self.working_from(label, done, 0, total, status, future)
            .await
    }

    pub async fn working_from<F: Future>(
        &mut self,
        label: &str,
        done: &std::cell::Cell<usize>,
        offset: usize,
        total: usize,
        status: &std::cell::RefCell<String>,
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
        let mut interval = tokio::time::interval(Duration::from_millis(60));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let label = visible(label);
        let mut frames = ['|', '/', '-', '\\'].into_iter().cycle();
        let result = loop {
            tokio::select! {
                biased;
                result = &mut future => break result,
                _ = interval.tick() => {
                    let current = (offset + done.get()).min(total);
                    let live = status.borrow().clone();
                    let frame = frames.next().unwrap();
                    spinner.visible = true;
                    let width = 24usize;
                    let denominator = total.max(1);
                    let eighths = width * 8 * current / denominator;
                    let full = eighths / 8;
                    let partial = eighths % 8;
                    let partials = [' ', '▏', '▎', '▍', '▌', '▋', '▊', '▉'];
                    let mut filled_bar = "█".repeat(full);
                    if partial > 0 && full < width {
                        filled_bar.push(partials[partial]);
                    }
                    let used = full + usize::from(partial > 0);
                    let empty_bar = "░".repeat(width.saturating_sub(used));
                    let frame = self.paint(&frame.to_string(), "\x1b[1;35m");
                    let label = truncate(&label, 9);
                    let live = truncate(&live, 12);
                    let label = self.paint(&label, "\x1b[3;36m");
                    let filled_bar = self.paint(&filled_bar, "\x1b[1;32m");
                    let empty_bar = self.paint(&empty_bar, "\x1b[2;34m");
                    let count = self.paint(&format!("{current}/{total}"), YELLOW);
                    let live = if live.is_empty() {
                        String::new()
                    } else {
                        format!("  {}", self.paint(&live, "\x1b[1;33m"))
                    };
                    let progress = format!("{frame} {label} [{filled_bar}{empty_bar}] {count}{live}");
                    write_stdout(spinner.stdout, &format!("{ERASE_LINE}{progress}"))?;
                }
            }
        };
        if spinner.visible {
            // Keep the cursor on the live line. The next table/comment owns
            // clearing it and adding exactly one newline.
            spinner.visible = false;
            self.progress_active = true;
        }
        Ok(result)
    }

    fn finish_progress(&mut self) -> io::Result<()> {
        if self.progress_active {
            // The next table row or comment replaces the live line directly.
            // Adding a newline here creates a blank line before every row.
            write_stdout(&self.stdout, ERASE_LINE)?;
            self.progress_active = false;
        }
        Ok(())
    }

    fn paint(&self, value: &str, color: &str) -> String {
        if self.color {
            format!("{color}{value}\x1b[0m")
        } else {
            value.to_owned()
        }
    }
}

fn truncate(value: &str, max: usize) -> String {
    let mut output: String = value.chars().take(max).collect();
    if value.chars().count() > max {
        output.pop();
        output.push('…');
    }
    output
}

pub fn short_metric(name: &str) -> &str {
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

pub fn format_metric(value: f64) -> String {
    format_number(value)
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
    use super::{ERASE_LINE, Output, YELLOW, format_number, scalar, visible};

    #[test]
    fn renders_aligned_block_rows_without_comments_or_color() {
        let mut output = Output::stdout();
        output.color = false;
        let mut text = String::new();
        output.table(
            &mut text,
            "  ",
            vec!["№".into(), "temperature".into()],
            vec![
                (vec!["1".into(), "0.0".into()], &[YELLOW]),
                (vec!["12".into(), "0.2".into()], &[YELLOW]),
            ],
        );
        assert_eq!(text, "  №   temperature\n  1   0.0\n  12  0.2\n");
    }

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
    fn finishing_progress_only_clears_the_live_line() {
        assert_eq!(ERASE_LINE, "\x1b[1G\x1b[2K");
        let mut output = Output::stdout();
        output.progress_active = true;
        output.finish_progress().unwrap();
        assert!(!output.progress_active);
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
                .block_on(output.working(
                    "work",
                    &std::cell::Cell::new(0),
                    1,
                    &std::cell::RefCell::new(String::new()),
                    async { 42 },
                ))
                .unwrap(),
            42
        );
    }
}
