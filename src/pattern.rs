enum ClassItem {
    Char(char),
    Range(char, char),
    Digit,
    Word,
    Space,
}

enum Atom {
    Any,
    Literal(char),
    Digit,
    NotDigit,
    Word,
    NotWord,
    Space,
    NotSpace,
    Class { neg: bool, items: Vec<ClassItem> },
}

fn is_word(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

impl Atom {
    fn matches(&self, c: char) -> bool {
        match self {
            Self::Any => true,
            Self::Literal(x) => c == *x,
            Self::Digit => c.is_ascii_digit(),
            Self::NotDigit => !c.is_ascii_digit(),
            Self::Word => is_word(c),
            Self::NotWord => !is_word(c),
            Self::Space => c.is_whitespace(),
            Self::NotSpace => !c.is_whitespace(),
            Self::Class { neg, items } => {
                let hit = items.iter().any(|it| match it {
                    ClassItem::Char(x) => c == *x,
                    ClassItem::Range(a, b) => *a <= c && c <= *b,
                    ClassItem::Digit => c.is_ascii_digit(),
                    ClassItem::Word => is_word(c),
                    ClassItem::Space => c.is_whitespace(),
                });
                if *neg { !hit } else { hit }
            }
        }
    }
}

struct Piece {
    atom: Atom,
    min: usize,
    max: Option<usize>,
}

pub struct Regex {
    pieces: Vec<Piece>,
    anchored_start: bool,
    anchored_end: bool,
}

impl Regex {
    pub fn is_match(&self, s: &str) -> Result<bool, String> {
        let chars: Vec<char> = s.chars().collect();
        let mut steps = 0;
        let matched = if self.anchored_start {
            self.run(&chars, 0, 0, &mut steps)
        } else {
            (0..=chars.len()).any(|p| self.run(&chars, 0, p, &mut steps))
        };
        if steps > crate::budget::PATTERN_STEPS {
            Err("pattern matching step limit exceeded".to_string())
        } else {
            Ok(matched)
        }
    }

    fn run(&self, chars: &[char], pi: usize, pos: usize, steps: &mut usize) -> bool {
        *steps = steps.saturating_add(1);
        if *steps > crate::budget::PATTERN_STEPS {
            return false;
        }
        if pi == self.pieces.len() {
            return if self.anchored_end {
                pos == chars.len()
            } else {
                true
            };
        }
        let piece = &self.pieces[pi];
        let remaining = chars.len() - pos;
        let hi = piece.max.unwrap_or(remaining).min(remaining);
        if hi < piece.min {
            return false;
        }
        let mut count = hi;
        loop {
            let mut p = pos;
            let mut ok = true;
            for _ in 0..count {
                if !piece.atom.matches(chars[p]) {
                    ok = false;
                    break;
                }
                p += 1;
            }
            if ok && self.run(chars, pi + 1, p, steps) {
                return true;
            }
            if count == piece.min {
                break;
            }
            count -= 1;
        }
        false
    }
}

pub fn compile(text: &str) -> Result<Regex, String> {
    let cs: Vec<char> = text.chars().collect();
    let mut i = 0;
    let mut anchored_start = false;
    if cs.first() == Some(&'^') {
        anchored_start = true;
        i = 1;
    }
    let mut pieces = Vec::new();
    let mut anchored_end = false;
    while i < cs.len() {
        let c = cs[i];
        if matches!(c, '(' | ')' | '|') {
            return Err(format!(
                "pattern: groups and alternation are not supported in {text:?}"
            ));
        }
        if c == '$' && i + 1 == cs.len() {
            anchored_end = true;
            i += 1;
            continue;
        }
        let atom = match c {
            '.' => {
                i += 1;
                Atom::Any
            }
            '\\' => {
                i += 1;
                escape(&cs, &mut i, text)?
            }
            '[' => parse_class(&cs, &mut i, text)?,
            '*' | '+' | '?' | '{' | '}' => {
                return Err(format!("pattern: unexpected {c:?} in {text:?}"));
            }
            _ => {
                i += 1;
                Atom::Literal(c)
            }
        };
        let (min, max) = parse_quant(&cs, &mut i, text)?;
        pieces.push(Piece { atom, min, max });
    }
    Ok(Regex {
        pieces,
        anchored_start,
        anchored_end,
    })
}

fn escape(cs: &[char], i: &mut usize, text: &str) -> Result<Atom, String> {
    let Some(&c) = cs.get(*i) else {
        return Err(format!("pattern: trailing backslash in {text:?}"));
    };
    *i += 1;
    Ok(match c {
        'd' => Atom::Digit,
        'D' => Atom::NotDigit,
        'w' => Atom::Word,
        'W' => Atom::NotWord,
        's' => Atom::Space,
        'S' => Atom::NotSpace,
        'n' => Atom::Literal('\n'),
        't' => Atom::Literal('\t'),
        'r' => Atom::Literal('\r'),
        other => Atom::Literal(other),
    })
}

fn parse_class(cs: &[char], i: &mut usize, text: &str) -> Result<Atom, String> {
    *i += 1;
    let mut neg = false;
    if cs.get(*i) == Some(&'^') {
        neg = true;
        *i += 1;
    }
    let mut items = Vec::new();
    let mut first = true;
    loop {
        let Some(&c) = cs.get(*i) else {
            return Err(format!("pattern: unterminated class in {text:?}"));
        };
        if c == ']' && !first {
            *i += 1;
            break;
        }
        first = false;
        let item = if c == '\\' {
            *i += 1;
            let Some(&e) = cs.get(*i) else {
                return Err(format!("pattern: trailing backslash in class in {text:?}"));
            };
            *i += 1;
            match e {
                'd' => ClassItem::Digit,
                'w' => ClassItem::Word,
                's' => ClassItem::Space,
                'n' => ClassItem::Char('\n'),
                't' => ClassItem::Char('\t'),
                'r' => ClassItem::Char('\r'),
                other => ClassItem::Char(other),
            }
        } else {
            *i += 1;
            if cs.get(*i) == Some(&'-') && cs.get(*i + 1).is_some_and(|&n| n != ']') {
                *i += 1;
                let Some(&hi) = cs.get(*i) else {
                    return Err(format!("pattern: unterminated range in {text:?}"));
                };
                *i += 1;
                ClassItem::Range(c, hi)
            } else {
                ClassItem::Char(c)
            }
        };
        items.push(item);
    }
    Ok(Atom::Class { neg, items })
}

fn parse_quant(cs: &[char], i: &mut usize, text: &str) -> Result<(usize, Option<usize>), String> {
    match cs.get(*i) {
        Some('*') => {
            *i += 1;
            Ok((0, None))
        }
        Some('+') => {
            *i += 1;
            Ok((1, None))
        }
        Some('?') => {
            *i += 1;
            Ok((0, Some(1)))
        }
        Some('{') => {
            *i += 1;
            let min = parse_num(cs, i, text)?;
            if cs.get(*i) == Some(&',') {
                *i += 1;
                if cs.get(*i) == Some(&'}') {
                    *i += 1;
                    Ok((min, None))
                } else {
                    let max = parse_num(cs, i, text)?;
                    if cs.get(*i) != Some(&'}') {
                        return Err(format!("pattern: expected '}}' in {text:?}"));
                    }
                    *i += 1;
                    if max < min {
                        return Err(format!("pattern: bad repetition range in {text:?}"));
                    }
                    Ok((min, Some(max)))
                }
            } else {
                if cs.get(*i) != Some(&'}') {
                    return Err(format!("pattern: expected '}}' in {text:?}"));
                }
                *i += 1;
                Ok((min, Some(min)))
            }
        }
        _ => Ok((1, Some(1))),
    }
}

fn parse_num(cs: &[char], i: &mut usize, text: &str) -> Result<usize, String> {
    let start = *i;
    while cs.get(*i).is_some_and(|c| c.is_ascii_digit()) {
        *i += 1;
    }
    if start == *i {
        return Err(format!("pattern: expected a number in {text:?}"));
    }
    cs[start..*i]
        .iter()
        .collect::<String>()
        .parse()
        .map_err(|_| format!("pattern: number too large in {text:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(pattern: &str, s: &str) -> bool {
        compile(pattern).unwrap().is_match(s).unwrap()
    }

    #[test]
    fn common_subset_matches() {
        assert!(m("^[a-z]+$", "abc"));
        assert!(!m("^[a-z]+$", "abc1"));
        assert!(m("^\\d{3}$", "123"));
        assert!(!m("^\\d{3}$", "12"));
        assert!(m("a.c", "abc"));
        assert!(m("^[^0-9]+$", "abc"));
        assert!(m("colou?r", "color"));
        assert!(m("colou?r", "colour"));
        assert!(m("^a{2,3}$", "aaa"));
        assert!(!m("^a{2,3}$", "aaaa"));
        assert!(m("\\w+", "x_y9"));
    }

    #[test]
    fn unsupported_constructs_are_rejected() {
        assert!(compile("(a|b)").is_err());
        assert!(compile("a|").is_err());
        assert!(compile("[abc").is_err());
    }
}
