use std::collections::VecDeque;

const MIN_REPEATED_CHARS: usize = 96;
const MIN_CYCLE_CHARS: usize = 8;
const MAX_CYCLE_CHARS: usize = 4096;
const MIN_CYCLE_LETTERS: u64 = 8;
const MIN_CYCLE_WORDS: u64 = 2;
const MIN_PRIOR_MATCH_CHARS: usize = 96;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Evidence {
    /// Normalized character position of the symbol that completed detection.
    pub detected_at: usize,
    pub detected_byte: usize,
    pub emitter_byte: usize,
    pub detector_lag: usize,
    /// Byte offset in the complete response where the repeated copy begins.
    pub cutoff_byte: usize,
    pub cycle_chars: usize,
    pub copies: usize,
    pub previous_answer: bool,
    pub matched_text: Option<String>,
    pub recovery_noise: bool,
}

#[derive(Clone, Copy)]
struct HistoryChar {
    index: usize,
    character: char,
    byte: usize,
    letters: u64,
    words: u64,
}

/// Bounded exact-period detector. For every lag up to MAX_CYCLE_CHARS it keeps
/// the length of the matching suffix at that lag. A lag is a proven period as
/// soon as its matching suffix is long enough to pass the repeat and length guards.
pub(super) struct Detector {
    normalize: bool,
    recent: VecDeque<HistoryChar>,
    normalized_chars: usize,
    pending_whitespace: Option<usize>,
    runs: Vec<usize>,
    run_starts: Vec<usize>,
    checked: Vec<bool>,
    letters: u64,
    words: u64,
    previous_is_word: bool,
    recovery_noise: ScriptMixDetector,
}

impl Default for Detector {
    fn default() -> Self {
        Self::new(true)
    }
}

impl Detector {
    pub fn new(normalize: bool) -> Self {
        Self {
            normalize,
            recent: VecDeque::with_capacity(4 * MAX_CYCLE_CHARS + MIN_REPEATED_CHARS + 1),
            normalized_chars: 0,
            pending_whitespace: None,
            runs: vec![0; MAX_CYCLE_CHARS + 1],
            run_starts: vec![0; MAX_CYCLE_CHARS + 1],
            checked: vec![false; MAX_CYCLE_CHARS + 1],
            letters: 0,
            words: 0,
            previous_is_word: false,
            recovery_noise: ScriptMixDetector::default(),
        }
    }
}

pub(super) fn normalize(text: &str) -> String {
    let mut normalized = String::new();
    let mut pending_space = false;
    for character in text.chars() {
        if character.is_whitespace() {
            pending_space = !normalized.is_empty();
        } else {
            if pending_space {
                normalized.push(' ');
                pending_space = false;
            }
            normalized.extend(character.to_lowercase());
        }
    }
    normalized
}

#[derive(Default)]
struct ScriptMixDetector {
    window: VecDeque<Option<u8>>,
    letters: usize,
    scripts: [usize; 8],
}

impl ScriptMixDetector {
    fn script(character: char) -> Option<usize> {
        let code = character as u32;
        match code {
            0x0041..=0x024f | 0x1e00..=0x1eff => Some(0),
            0x0370..=0x03ff | 0x1f00..=0x1fff => Some(1),
            0x0400..=0x052f | 0x2de0..=0x2dff | 0xa640..=0xa69f => Some(2),
            0x0590..=0x05ff => Some(3),
            0x0600..=0x08ff | 0xfb50..=0xfdff | 0xfe70..=0xfeff => Some(4),
            0x0900..=0x0dff | 0x0f00..=0x109f | 0x1700..=0x1cff => Some(5),
            0x1100..=0x11ff | 0xac00..=0xd7af => Some(6),
            0x3040..=0x30ff | 0x3400..=0x9fff | 0xf900..=0xfaff => Some(7),
            _ => None,
        }
    }

    fn push(&mut self, character: char) -> bool {
        let script = character
            .is_alphabetic()
            .then(|| Self::script(character))
            .flatten();
        if let Some(script) = script {
            self.letters += 1;
            self.scripts[script] += 1;
            self.window.push_back(Some(script as u8));
        } else {
            self.window.push_back(None);
        }
        while self.window.len() > 256 {
            if let Some(removed) = self.window.pop_front().flatten() {
                self.letters -= 1;
                self.scripts[removed as usize] -= 1;
            }
        }
        let represented = self.scripts.iter().filter(|&&count| count >= 3).count();
        let dominant = self.scripts.iter().copied().max().unwrap_or(0);
        self.letters >= 96 && represented >= 3 && dominant * 100 / self.letters <= 90
    }
}

impl Detector {
    /// Detect an exact periodic suffix, a long verbatim passage from an earlier
    /// assistant answer, or (only on recovery attempts) suspicious mixed-script
    /// corruption. These causes are returned separately in `Evidence`.
    pub fn push_with_previous(
        &mut self,
        fragment: &str,
        byte_offset: usize,
        previous_answers: &[String],
        check_recovery_noise: bool,
    ) -> Option<Evidence> {
        for (offset, original) in fragment.char_indices() {
            let absolute = byte_offset + offset;
            if self.normalize && original.is_whitespace() {
                self.pending_whitespace.get_or_insert(absolute);
                continue;
            }
            if self.normalize
                && let Some(space_at) = self.pending_whitespace.take()
                && self
                    .recent
                    .back()
                    .is_some_and(|entry| entry.character != ' ')
                && let Some(mut evidence) = self.push_char(' ', space_at)
            {
                evidence.detected_byte = absolute;
                evidence.emitter_byte = absolute;
                return Some(evidence);
            }
            let normalized: Vec<char> = if self.normalize {
                original.to_lowercase().collect()
            } else {
                vec![original]
            };
            for character in normalized {
                if let Some(mut evidence) = self.push_char(character, absolute) {
                    evidence.detected_byte = absolute + original.len_utf8();
                    evidence.emitter_byte = absolute + original.len_utf8();
                    return Some(evidence);
                }
            }
            if check_recovery_noise && self.recovery_noise.push(original) {
                return Some(Evidence {
                    detected_at: self.normalized_chars,
                    detected_byte: absolute + original.len_utf8(),
                    emitter_byte: absolute + original.len_utf8(),
                    detector_lag: 0,
                    cutoff_byte: 0,
                    cycle_chars: 0,
                    copies: 0,
                    previous_answer: false,
                    matched_text: None,
                    recovery_noise: true,
                });
            }
            if self.normalized_chars.is_multiple_of(16)
                && let Some(evidence) = self.detect_previous_answer(previous_answers)
            {
                return Some(evidence);
            }
        }
        self.detect_previous_answer(previous_answers)
    }

    fn detect_previous_answer(&self, previous_answers: &[String]) -> Option<Evidence> {
        let len = self.recent.len();
        if len < MIN_PRIOR_MATCH_CHARS || previous_answers.is_empty() {
            return None;
        }
        let start = len - MIN_PRIOR_MATCH_CHARS;
        let repeated: String = self
            .recent
            .iter()
            .skip(start)
            .map(|entry| entry.character)
            .collect();
        if !previous_answers
            .iter()
            .any(|answer| answer.contains(&repeated))
        {
            return None;
        }
        Some(Evidence {
            detected_at: self.normalized_chars,
            detected_byte: self.recent.back()?.byte + self.recent.back()?.character.len_utf8(),
            emitter_byte: self.recent.back()?.byte + self.recent.back()?.character.len_utf8(),
            detector_lag: 0,
            cutoff_byte: self.recent[start].byte,
            cycle_chars: MIN_PRIOR_MATCH_CHARS,
            copies: 2,
            previous_answer: true,
            matched_text: Some(repeated),
            recovery_noise: false,
        })
    }

    fn push_char(&mut self, character: char, byte: usize) -> Option<Evidence> {
        let index = self.normalized_chars;
        let is_word = character.is_alphanumeric();
        let word_start = is_word && !self.previous_is_word;
        self.letters += u64::from(character.is_alphabetic());
        self.words += u64::from(word_start);
        self.previous_is_word = is_word;

        let mut reached_threshold = false;
        let max_lag = MAX_CYCLE_CHARS.min(index);
        for lag in 1..=max_lag {
            let previous = self.recent[self.recent.len() - lag].character;
            if previous == character {
                if self.runs[lag] == 0 {
                    self.run_starts[lag] = index;
                }
                self.runs[lag] += 1;
                if lag >= MIN_CYCLE_CHARS
                    && self.runs[lag] >= lag.max(MIN_REPEATED_CHARS)
                    && !self.checked[lag]
                {
                    reached_threshold = true;
                }
            } else {
                self.runs[lag] = 0;
                self.checked[lag] = false;
            }
        }

        self.recent.push_back(HistoryChar {
            index,
            character,
            byte,
            letters: self.letters,
            words: self.words,
        });
        self.normalized_chars += 1;
        while self.recent.len() > 4 * MAX_CYCLE_CHARS + MIN_REPEATED_CHARS + 1 {
            self.recent.pop_front();
        }
        if reached_threshold {
            for period in MIN_CYCLE_CHARS..=MAX_CYCLE_CHARS.min(index) {
                if self.runs[period] >= period.max(MIN_REPEATED_CHARS) && !self.checked[period] {
                    self.checked[period] = true;
                    if let Some(evidence) = self.detect_period(period) {
                        return Some(evidence);
                    }
                }
            }
        }
        None
    }

    fn detect_period(&self, period: usize) -> Option<Evidence> {
        // A lag run of `period` proves two exact copies. Validate the first copy
        // with prefix counters so punctuation-only and tiny structural patterns
        // don't trigger the hard recovery path.
        let second_copy = self.run_starts[period];
        let first_copy = second_copy.checked_sub(period)?;
        let start_entry = self.history_at(first_copy)?;
        let end_entry = self.history_at(second_copy - 1)?;
        let letters = end_entry.letters - start_entry.letters
            + u64::from(start_entry.character.is_alphabetic());
        let words = end_entry.words - start_entry.words
            + u64::from(start_entry.character.is_alphanumeric());
        if letters < MIN_CYCLE_LETTERS || words < MIN_CYCLE_WORDS {
            return None;
        }

        let cutoff = self.history_at(second_copy)?;
        Some(Evidence {
            detected_at: self.normalized_chars,
            detected_byte: cutoff.byte + cutoff.character.len_utf8(),
            emitter_byte: cutoff.byte + cutoff.character.len_utf8(),
            detector_lag: 0,
            cutoff_byte: cutoff.byte,
            cycle_chars: period,
            copies: self.runs[period] / period + 1,
            previous_answer: false,
            matched_text: None,
            recovery_noise: false,
        })
    }

    fn history_at(&self, index: usize) -> Option<&HistoryChar> {
        let first = self.recent.front()?.index;
        if index < first {
            return None;
        }
        self.recent
            .get(index - first)
            .filter(|entry| entry.index == index)
    }
}

#[cfg(test)]
pub(crate) fn mixed_script_noise() -> String {
    let alphabets = [
        "abcdefghijklmnopqrstuvwxyz".chars().collect::<Vec<_>>(),
        "αβγδεζηθικλμνξοπρστυφχψω".chars().collect::<Vec<_>>(),
        "абвгдеёжзийклмнопрстуфхцчшщъыьэюя"
            .chars()
            .collect::<Vec<_>>(),
        "あいうえおかきくけこさしすせそたちつてとなにぬねのはひふへほ"
            .chars()
            .collect::<Vec<_>>(),
    ];
    let mut seed = 0x9e3779b97f4a7c15u64;
    (0..320)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let script = seed as usize % alphabets.len();
            alphabets[script][(seed >> 16) as usize % alphabets[script].len()]
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push_text(detector: &mut Detector, text: &str) -> Option<Evidence> {
        detector.push_with_previous(text, 0, &[], false)
    }

    #[test]
    fn lag_counters_match_a_brute_force_oracle_for_short_streams() {
        fn visit(prefix: &mut Vec<char>, remaining: usize) {
            let mut detector = Detector::default();
            let mut text = String::new();
            for &character in prefix.iter() {
                text.push(character);
                let _ =
                    detector.push_with_previous(&character.to_string(), text.len() - 1, &[], false);
                for lag in 1..=MAX_CYCLE_CHARS.min(text.chars().count() - 1) {
                    let chars: Vec<char> = text.chars().collect();
                    let expected = (1..=chars.len() - lag)
                        .take_while(|&length| {
                            (0..length).all(|offset| {
                                chars[chars.len() - offset - 1]
                                    == chars[chars.len() - offset - lag - 1]
                            })
                        })
                        .last()
                        .unwrap_or(0);
                    assert_eq!(detector.runs[lag], expected, "text={text:?}, lag={lag}");
                }
            }
            if remaining == 0 {
                return;
            }
            for character in ['a', 'b', 'c'] {
                prefix.push(character);
                visit(prefix, remaining - 1);
                prefix.pop();
            }
        }

        for length in 1..=7 {
            visit(&mut Vec::new(), length);
        }
    }

    #[test]
    fn detects_long_exact_cycles_beyond_the_previous_period_cap() {
        for period in [110, 200, 500, 1000] {
            let mut block = String::new();
            let mut index = 0;
            while block.chars().count() < period {
                block.push_str(&format!("distinct segment {index:04}; "));
                index += 1;
            }
            let mut characters: Vec<char> = block.chars().take(period).collect();
            if characters
                .last()
                .is_some_and(|character| character.is_whitespace())
            {
                *characters.last_mut().expect("period is non-empty") = 'z';
            }
            let block: String = characters.into_iter().collect();
            let text = block.repeat(4);
            let mut detector = Detector::default();
            let evidence = push_text(&mut detector, &text).expect("four copies should trigger");
            assert_eq!(evidence.cycle_chars, period);
            assert_eq!(evidence.cutoff_byte, period);
            assert_eq!(evidence.copies, 2);
            assert!(!evidence.previous_answer);
        }
    }

    #[test]
    fn repeated_session_fixture_phrase_triggers_as_soon_as_minimum_evidence_is_met() {
        let phrase = "This response is repeating and should stop here. ";
        let mut detector = Detector::default();
        let evidence = push_text(&mut detector, &phrase.repeat(12));
        let evidence = evidence.expect("repeated phrase should trigger");
        assert_eq!(evidence.cycle_chars, phrase.chars().count());
        assert_eq!(evidence.copies, 2);
        assert!(evidence.cutoff_byte < phrase.repeat(12).len());
    }

    #[test]
    fn mixed_spacing_and_case_are_normalized_across_fragments() {
        let mut detector = Detector::default();
        let first = "A repeated phrase with enough words to be substantial. ";
        let split = first.len() / 2;
        assert!(
            detector
                .push_with_previous(&first[..split], 0, &[], false)
                .is_none()
        );
        let second = first[split..].to_uppercase();
        assert!(
            detector
                .push_with_previous(&second, split, &[], false)
                .is_none()
        );
        let end = first.len() + second.len();
        assert!(
            detector
                .push_with_previous(&first.to_lowercase(), end, &[], false)
                .is_none()
        );
        let end = end + first.len();
        let evidence = detector.push_with_previous(&first.to_lowercase(), end, &[], false);
        assert!(evidence.is_some());
    }

    #[test]
    fn repeated_fragment_without_words_is_not_a_loop() {
        let mut detector = Detector::default();
        assert!(push_text(&mut detector, &"================".repeat(20)).is_none());
    }

    #[test]
    fn one_long_boilerplate_passage_is_not_a_loop() {
        let boilerplate = (0..120)
            .map(|index| {
                format!(
                    "disclaimer segment {index:03} protects the user under clause {}. ",
                    index + 1
                )
            })
            .collect::<String>();
        let mut detector = Detector::default();
        assert!(push_text(&mut detector, &boilerplate).is_none());
    }

    #[test]
    fn distinct_numbered_items_and_measurements_are_not_exact_cycles() {
        let mut detector = Detector::default();
        let items = (1..=30)
            .map(|index| format!("{index}. Check item number {index} with a different value.\n"))
            .collect::<String>();
        assert!(push_text(&mut detector, &items).is_none());

        let mut detector = Detector::default();
        let measurements = (0..30)
            .map(|index| {
                format!(
                    "score: {:.2}, latency: {}ms, sample: {index}\n",
                    0.91 - index as f32 / 100.0,
                    40 + index
                )
            })
            .collect::<String>();
        assert!(push_text(&mut detector, &measurements).is_none());

        let mut detector = Detector::default();
        let table = "| Name | Value | Status |\\n| --- | --- | --- |\\n".to_owned()
            + &(0..40)
                .map(|index| format!("| item-{index} | value-{index} | ok |\\n"))
                .collect::<String>();
        assert!(push_text(&mut detector, &table).is_none());

        let mut detector = Detector::default();
        let code = (0..40)
            .map(|index| format!("let result_{index} = parse(input_{index});\\n"))
            .collect::<String>();
        assert!(push_text(&mut detector, &code).is_none());
    }

    #[test]
    fn prior_answer_match_stays_distinct_from_an_intra_answer_cycle() {
        let answer = "A prior assistant response with enough content to form a substantial repeated passage. ".repeat(3);
        let mut detector = Detector::default();
        let evidence = detector
            .push_with_previous(&answer, 0, &[normalize(&answer)], false)
            .expect("previous answer copy should be detected");
        assert!(evidence.previous_answer);
        assert_eq!(evidence.cycle_chars, MIN_PRIOR_MATCH_CHARS);
    }

    #[test]
    fn recovery_corruption_is_not_misreported_as_a_periodic_cycle() {
        let text = super::mixed_script_noise();
        let mut detector = Detector::default();
        let evidence = detector
            .push_with_previous(&text, 0, &[], true)
            .expect("mixed scripts should trip the recovery-only corruption signal");
        assert!(evidence.recovery_noise);
        assert_eq!(evidence.cycle_chars, 0);
    }
}
