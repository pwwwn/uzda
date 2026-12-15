use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::future::Future;
use std::io::{self, IsTerminal, Write};
use std::time::Duration;

const CYAN: &str = "\x1b[36m";
const YELLOW: &str = "\x1b[1;33m";
const PROGRESS_BAR_WIDTH: usize = 12;

const CLEAR_PROGRESS: &str = "\r\x1b[2K\x1b[1A\r\x1b[2K\x1b[?7h";

pub struct WorkProgress<'a> {
    pub candidate_number: usize,
    pub datasets: &'a [String],
    pub active_dataset: &'a std::cell::Cell<usize>,
    pub done: &'a std::cell::Cell<usize>,
    pub total: usize,
    pub candidate_status: &'a str,
}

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
    table_widths: Vec<usize>,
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
            table_widths: Vec::new(),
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
    pub fn begin_stage_table(
        &mut self,
        stage: &str,
        grid: &[usize],
        metrics: &[String],
    ) -> io::Result<()> {
        self.finish_progress()?;
        let header = std::iter::once("№")
            .chain(metrics.iter().map(|metric| short_metric(metric)))
            .map(str::to_owned)
            .collect::<Vec<_>>();
        self.table_widths = header
            .iter()
            .enumerate()
            .map(|(index, cell)| {
                if index == 0 {
                    display_width(cell).max(grid.iter().product::<usize>().to_string().len())
                } else {
                    display_width(cell).max(6)
                }
            })
            .collect();
        let grid = if grid.is_empty() {
            "1".to_owned()
        } else {
            grid.iter()
                .map(usize::to_string)
                .collect::<Vec<_>>()
                .join("x")
        };
        let output = format!(
            "- stage: {} {}\n  eval: |\n    {}\n",
            scalar(stage),
            self.paint(&format!("# {grid} candidates"), "\x1b[2;3m"),
            self.format_table_cells(&header, false, false)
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
        let output = format!("    {}\n", self.format_table_cells(&cells, false, true));
        write_stdout(&self.stdout, &output)
    }

    fn format_table_cells(&self, cells: &[String], right_align: bool, color: bool) -> String {
        cells
            .iter()
            .enumerate()
            .map(|(index, cell)| {
                let cell = visible(cell);
                let width = self
                    .table_widths
                    .get(index)
                    .copied()
                    .unwrap_or_else(|| display_width(&cell));
                let padding = " ".repeat(width.saturating_sub(display_width(&cell)));
                let cell = if color {
                    self.paint(&cell, if index == 0 { YELLOW } else { CYAN })
                } else {
                    cell
                };
                if right_align {
                    format!("{padding}{cell}")
                } else {
                    format!("{cell}{padding}")
                }
            })
            .collect::<Vec<_>>()
            .join("  ")
            .trim_end()
            .to_owned()
    }

    pub fn winners_table(&mut self, headers: &[String], rows: &[Vec<String>]) -> io::Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        self.finish_progress()?;
        let mut widths = headers
            .iter()
            .map(|header| display_width(header))
            .collect::<Vec<_>>();
        for row in rows {
            for (index, cell) in row.iter().enumerate() {
                if let Some(width) = widths.get_mut(index) {
                    *width = (*width).max(display_width(cell));
                }
            }
        }
        let format_row = |row: &[String]| {
            row.iter()
                .enumerate()
                .map(|(index, cell)| {
                    let padding = " ".repeat(widths[index].saturating_sub(display_width(cell)));
                    format!("{}{}", visible(cell), padding)
                })
                .collect::<Vec<_>>()
                .join("  ")
                .trim_end()
                .to_owned()
        };
        let mut output = format!("  win: |\n    {}\n", format_row(headers));
        for row in rows {
            writeln!(output, "    {}", format_row(row)).unwrap();
        }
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

    pub async fn working<F: Future>(
        &mut self,
        progress: WorkProgress<'_>,
        future: F,
    ) -> io::Result<F::Output> {
        let WorkProgress {
            candidate_number,
            datasets,
            active_dataset,
            done,
            total,
            candidate_status,
        } = progress;
        if !self.tty {
            return Ok(future.await);
        }

        let status = truncate_cells(
            &visible(candidate_status),
            terminal_width().saturating_sub(1).max(1),
        );
        write_stdout(
            &self.stdout,
            &format!("{}\n", self.paint(&status, "\x1b[2;37m")),
        )?;
        let spinner = Spinner {
            stdout: &self.stdout,
        };
        let mut future = std::pin::pin!(future);
        let mut interval = tokio::time::interval(Duration::from_millis(200));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut frames = ['|', '/', '-', '\\'].into_iter().cycle();
        let result = loop {
            tokio::select! {
                biased;
                result = &mut future => break result,
                _ = interval.tick() => {
                    let current = done.get().min(total);
                    let frame = frames.next().unwrap();
                    let terminal_width = terminal_width().saturating_sub(1).max(1);
                    let dataset = datasets
                        .get(active_dataset.get())
                        .map(String::as_str)
                        .unwrap_or("dataset");
                    let count = format!("{current}/{total}");
                    let fixed_width = 1 + 1 + display_width(&format!("№{candidate_number}"))
                        + 4 + 2 + display_width(&count);
                    let bar_width = PROGRESS_BAR_WIDTH.min(
                        terminal_width.saturating_sub(fixed_width + 1).max(1),
                    );
                    let dataset_width = terminal_width
                        .saturating_sub(fixed_width + bar_width + 1)
                        .max(1);
                    let dataset = truncate_cells(&visible(dataset), dataset_width);
                    let eighths = bar_width.saturating_mul(8).saturating_mul(current)
                        / total.max(1);
                    let full = (eighths / 8).min(bar_width);
                    let partial = eighths % 8;
                    let partials = [' ', '▏', '▎', '▍', '▌', '▋', '▊', '▉'];
                    let mut filled_bar = "█".repeat(full);
                    if partial > 0 && full < bar_width {
                        filled_bar.push(partials[partial]);
                    }
                    let used = full + usize::from(partial > 0);
                    let empty_bar = "░".repeat(bar_width.saturating_sub(used));
                    let line = format!(
                        "{} {} on {} {}{} {}",
                        self.paint(&frame.to_string(), "\x1b[1;35m"),
                        self.paint(&format!("№{candidate_number}"), "\x1b[1;37m"),
                        self.paint(&dataset, "\x1b[1;36m"),
                        self.paint(&filled_bar, "\x1b[1;32m"),
                        self.paint(&empty_bar, "\x1b[2;34m"),
                        self.paint(&count, YELLOW)
                    );
                    write_stdout(spinner.stdout, &format!("\x1b[?7l\r\x1b[2K{line}"))?;
                }
            }
        };
        Ok(result)
    }

    fn finish_progress(&mut self) -> io::Result<()> {
        if self.progress_active {
            write_stdout(&self.stdout, CLEAR_PROGRESS)?;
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

fn display_width(value: &str) -> usize {
    value.chars().count()
}

fn truncate_cells(value: &str, max: usize) -> String {
    if max == 0 {
        return String::new();
    }
    if display_width(value) <= max {
        return value.to_owned();
    }
    let mut output = String::new();
    let mut used = 0;
    for character in value.chars() {
        let width = 1;
        if used + width + 1 > max {
            break;
        }
        output.push(character);
        used += width;
    }
    output.push('…');
    output
}

#[repr(C)]
struct TerminalSize {
    rows: u16,
    columns: u16,
    x_pixels: u16,
    y_pixels: u16,
}

#[cfg(unix)]
unsafe extern "C" {
    fn ioctl(fd: i32, request: usize, ...) -> i32;
}

fn terminal_width() -> usize {
    #[cfg(unix)]
    {
        const TIOCGWINSZ: usize = 0x5413;
        let mut size = TerminalSize {
            rows: 0,
            columns: 0,
            x_pixels: 0,
            y_pixels: 0,
        };
        // stdout is a TTY while progress is active; query on every redraw for resize support.
        if unsafe { ioctl(1, TIOCGWINSZ, &mut size) } == 0 && size.columns > 0 {
            return size.columns as usize;
        }
    }
    std::env::var("COLUMNS")
        .ok()
        .and_then(|columns| columns.parse().ok())
        .filter(|columns: &usize| *columns > 0)
        .unwrap_or(80)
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
}

impl Spinner<'_> {
    fn clear(&mut self) -> io::Result<()> {
        write_stdout(self.stdout, CLEAR_PROGRESS)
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
    use super::{
        CLEAR_PROGRESS, Output, WorkProgress, display_width, format_number, scalar, truncate_cells,
        visible,
    };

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
    fn table_cells_are_left_aligned() {
        let output = Output::stdout();
        let formatted =
            output.format_table_cells(&["№".to_owned(), "exact".to_owned()], false, false);
        assert_eq!(formatted, "№  exact");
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
    fn finishing_progress_clears_the_bar_and_candidate_status() {
        assert_eq!(CLEAR_PROGRESS, "\r\x1b[2K\x1b[1A\r\x1b[2K\x1b[?7h");
        let mut output = Output::stdout();
        output.progress_active = true;
        output.finish_progress().unwrap();
        assert!(!output.progress_active);
    }

    #[test]
    fn truncates_display_width_without_wide_glyph_overflow() {
        assert_eq!(truncate_cells("screen / №123", 10), "screen / …");
        assert_eq!(display_width(&truncate_cells("搜索 metric", 6)), 6);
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
                    WorkProgress {
                        candidate_number: 1,
                        datasets: &["search".into()],
                        active_dataset: &std::cell::Cell::new(0),
                        done: &std::cell::Cell::new(0),
                        total: 1,
                        candidate_status: "",
                    },
                    async { 42 },
                ))
                .unwrap(),
            42
        );
    }
}
