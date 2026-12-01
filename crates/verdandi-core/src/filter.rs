use std::cmp::Ordering;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

const MAX_LEN: usize = 2000;
const MAX_DEPTH: usize = 16;
const MAX_CMP: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterError {
    Syntax { at: usize, want: &'static str },
    TooLong,
    TooDeep,
    TooMany,
}

impl FilterError {
    pub fn message(&self) -> String {
        match self {
            FilterError::Syntax { at, want } => {
                format!("filter syntax error at byte {at}: expected {want}.")
            }
            FilterError::TooLong => "filter is longer than 2000 bytes.".to_owned(),
            FilterError::TooDeep => "filter nests deeper than 16 levels.".to_owned(),
            FilterError::TooMany => "filter has more than 64 comparisons.".to_owned(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Contains,
}

#[derive(Clone, Debug)]
enum Lit {
    Str(String),
    Num(f64),
    Bool(bool),
    Null,
}

#[derive(Clone, Debug)]
enum Node {
    Or(Box<Node>, Box<Node>),
    And(Box<Node>, Box<Node>),
    Not(Box<Node>),
    Const(bool),
    Cmp { path: Vec<String>, op: Op, lit: Lit },
}

#[derive(Clone, Debug)]
pub struct Filter {
    source: String,
    tree: Node,
}

impl PartialEq for Filter {
    fn eq(&self, other: &Self) -> bool {
        self.source == other.source
    }
}

impl Eq for Filter {}

impl Serialize for Filter {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.source)
    }
}

impl<'de> Deserialize<'de> for Filter {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let text = String::deserialize(deserializer)?;
        Filter::parse(&text).map_err(|e| serde::de::Error::custom(e.message()))
    }
}

impl Filter {
    pub fn parse(text: &str) -> Result<Filter, FilterError> {
        if text.len() > MAX_LEN {
            return Err(FilterError::TooLong);
        }
        let mut parser = Parser {
            text,
            pos: 0,
            cmps: 0,
        };
        let tree = parser.expr(0)?;
        parser.space();
        if parser.pos < text.len() {
            return Err(FilterError::Syntax {
                at: parser.pos,
                want: "end of input",
            });
        }
        Ok(Filter {
            source: text.to_owned(),
            tree,
        })
    }

    pub fn matches(&self, message: &Value) -> bool {
        eval(&self.tree, message)
    }
}

fn deeper(depth: usize) -> Result<usize, FilterError> {
    if depth < MAX_DEPTH {
        Ok(depth + 1)
    } else {
        Err(FilterError::TooDeep)
    }
}

struct Parser<'a> {
    text: &'a str,
    pos: usize,
    cmps: usize,
}

impl<'a> Parser<'a> {
    fn bytes(&self) -> &'a [u8] {
        self.text.as_bytes()
    }

    fn peek(&self) -> Option<u8> {
        self.bytes().get(self.pos).copied()
    }

    fn space(&mut self) {
        self.pos = self.skip_space_from(self.pos);
    }

    fn skip_space_from(&self, from: usize) -> usize {
        let bytes = self.text.as_bytes();
        let mut at = from;
        while matches!(bytes.get(at), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            at += 1;
        }
        at
    }

    fn name_end(&self, from: usize) -> usize {
        let bytes = self.text.as_bytes();
        let mut end = from;
        while matches!(
            bytes.get(end),
            Some(b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_' | b'-')
        ) {
            end += 1;
        }
        end
    }

    fn continues_field(&self, at: usize) -> bool {
        matches!(
            self.bytes().get(at),
            Some(b'=' | b'!' | b'<' | b'>' | b'~' | b'.')
        )
    }

    fn eats_connector(&mut self, keyword: &str) -> bool {
        self.space();
        let end = self.name_end(self.pos);
        if end == self.pos || &self.text[self.pos..end] != keyword {
            return false;
        }
        if !self.continues_field(self.skip_space_from(end)) {
            self.pos = end;
        }
        true
    }

    fn expr(&mut self, depth: usize) -> Result<Node, FilterError> {
        let mut left = self.and(depth)?;
        while self.eats_connector("or") {
            let right = self.and(depth)?;
            left = Node::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn and(&mut self, depth: usize) -> Result<Node, FilterError> {
        let mut left = self.not(depth)?;
        while self.eats_connector("and") {
            let right = self.not(depth)?;
            left = Node::And(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn not(&mut self, depth: usize) -> Result<Node, FilterError> {
        self.space();
        let end = self.name_end(self.pos);
        if end > self.pos
            && &self.text[self.pos..end] == "not"
            && !self.continues_field(self.skip_space_from(end))
        {
            self.pos = end;
            let inner = deeper(depth)?;
            return Ok(Node::Not(Box::new(self.not(inner)?)));
        }
        self.primary(depth)
    }

    fn primary(&mut self, depth: usize) -> Result<Node, FilterError> {
        self.space();
        if self.peek() == Some(b'(') {
            self.pos += 1;
            let inner = deeper(depth)?;
            let node = self.expr(inner)?;
            self.space();
            if self.peek() != Some(b')') {
                return Err(FilterError::Syntax {
                    at: self.pos,
                    want: "')'",
                });
            }
            self.pos += 1;
            return Ok(node);
        }
        let end = self.name_end(self.pos);
        if end > self.pos && !self.continues_field(self.skip_space_from(end)) {
            match &self.text[self.pos..end] {
                "true" => {
                    self.pos = end;
                    return Ok(Node::Const(true));
                }
                "false" => {
                    self.pos = end;
                    return Ok(Node::Const(false));
                }
                _ => {}
            }
        }
        self.compare()
    }

    fn compare(&mut self) -> Result<Node, FilterError> {
        self.space();
        let mut path = Vec::new();
        let mut at = self.pos;
        loop {
            let end = self.name_end(at);
            if end == at {
                return Err(FilterError::Syntax { at, want: "field" });
            }
            path.push(self.text[at..end].to_owned());
            let after = self.skip_space_from(end);
            match self.bytes().get(after) {
                Some(b'.') => at = self.skip_space_from(after + 1),
                _ => {
                    self.pos = end;
                    break;
                }
            }
        }
        self.space();
        let op = match self.bytes().get(self.pos) {
            Some(b'=') => {
                self.pos += 1;
                Op::Eq
            }
            Some(b'!') if self.bytes().get(self.pos + 1) == Some(&b'=') => {
                self.pos += 2;
                Op::Ne
            }
            Some(b'<') => {
                self.pos += 1;
                if self.bytes().get(self.pos) == Some(&b'=') {
                    self.pos += 1;
                    Op::Le
                } else {
                    Op::Lt
                }
            }
            Some(b'>') => {
                self.pos += 1;
                if self.bytes().get(self.pos) == Some(&b'=') {
                    self.pos += 1;
                    Op::Ge
                } else {
                    Op::Gt
                }
            }
            Some(b'~') => {
                self.pos += 1;
                Op::Contains
            }
            _ => {
                return Err(FilterError::Syntax {
                    at: self.pos,
                    want: "operator",
                });
            }
        };
        self.space();
        let lit = match self.bytes().get(self.pos) {
            Some(b'\'') => self.string()?,
            Some(b'-') | Some(b'0'..=b'9') => self.number()?,
            _ => self.word()?,
        };
        self.cmps += 1;
        if self.cmps > MAX_CMP {
            return Err(FilterError::TooMany);
        }
        Ok(Node::Cmp { path, op, lit })
    }

    fn string(&mut self) -> Result<Lit, FilterError> {
        let mut at = self.pos + 1;
        let mut out = String::new();
        loop {
            let Some(next) = self.bytes()[at..].iter().position(|b| *b == b'\'') else {
                return Err(FilterError::Syntax {
                    at: self.text.len(),
                    want: "literal",
                });
            };
            let end = at + next;
            out.push_str(&self.text[at..end]);
            if self.bytes().get(end + 1) == Some(&b'\'') {
                out.push('\'');
                at = end + 2;
            } else {
                self.pos = end + 1;
                return Ok(Lit::Str(out));
            }
        }
    }

    fn number(&mut self) -> Result<Lit, FilterError> {
        let start = self.pos;
        let mut end = start;
        if self.bytes().get(end) == Some(&b'-') {
            end += 1;
        }
        let int_start = end;
        while matches!(self.bytes().get(end), Some(b'0'..=b'9')) {
            end += 1;
        }
        if end == int_start {
            return Err(FilterError::Syntax {
                at: start,
                want: "literal",
            });
        }
        if self.bytes().get(end) == Some(&b'.') {
            end += 1;
            let frac_start = end;
            while matches!(self.bytes().get(end), Some(b'0'..=b'9')) {
                end += 1;
            }
            if end == frac_start {
                return Err(FilterError::Syntax {
                    at: frac_start,
                    want: "literal",
                });
            }
        }
        let Ok(n) = self.text[start..end].parse::<f64>() else {
            return Err(FilterError::Syntax {
                at: start,
                want: "literal",
            });
        };
        self.pos = end;
        Ok(Lit::Num(n))
    }

    fn word(&mut self) -> Result<Lit, FilterError> {
        let start = self.pos;
        let end = self.name_end(start);
        if end == start {
            return Err(FilterError::Syntax {
                at: start,
                want: "literal",
            });
        }
        self.pos = end;
        match &self.text[start..end] {
            "true" => Ok(Lit::Bool(true)),
            "false" => Ok(Lit::Bool(false)),
            "null" => Ok(Lit::Null),
            _ => Err(FilterError::Syntax {
                at: start,
                want: "literal",
            }),
        }
    }
}

fn eval(node: &Node, doc: &Value) -> bool {
    match node {
        Node::Or(a, b) => eval(a, doc) || eval(b, doc),
        Node::And(a, b) => eval(a, doc) && eval(b, doc),
        Node::Not(a) => !eval(a, doc),
        Node::Const(b) => *b,
        Node::Cmp { path, op, lit } => {
            let val = lookup(doc, path);
            match op {
                Op::Eq => eq(val, lit),
                Op::Ne => !eq(val, lit),
                Op::Lt => ordered(val, lit, Ordering::Less),
                Op::Le => ordered(val, lit, Ordering::Equal) || ordered(val, lit, Ordering::Less),
                Op::Gt => ordered(val, lit, Ordering::Greater),
                Op::Ge => {
                    ordered(val, lit, Ordering::Equal) || ordered(val, lit, Ordering::Greater)
                }
                Op::Contains => contains(val, lit),
            }
        }
    }
}

fn lookup<'a>(doc: &'a Value, path: &[String]) -> Option<&'a Value> {
    let mut current = doc;
    for name in path {
        current = current.as_object().and_then(|o| o.get(name))?;
    }
    Some(current)
}

fn eq(val: Option<&Value>, lit: &Lit) -> bool {
    match lit {
        Lit::Num(n) => val.and_then(Value::as_f64) == Some(*n),
        Lit::Str(s) => val.and_then(Value::as_str) == Some(s.as_str()),
        Lit::Bool(b) => val.and_then(Value::as_bool) == Some(*b),
        Lit::Null => val.is_none_or(Value::is_null),
    }
}

fn ordered(val: Option<&Value>, lit: &Lit, want: Ordering) -> bool {
    let ord = match lit {
        Lit::Num(n) => val
            .filter(|v| v.is_number())
            .and_then(Value::as_f64)
            .and_then(|a| a.partial_cmp(n)),
        Lit::Str(s) => val
            .and_then(Value::as_str)
            .map(|a| a.as_bytes().cmp(s.as_bytes())),
        _ => None,
    };
    ord == Some(want)
}

fn contains(val: Option<&Value>, lit: &Lit) -> bool {
    match (val.and_then(Value::as_str), lit) {
        (Some(haystack), Lit::Str(needle)) => haystack.contains(needle.as_str()),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Value {
        serde_json::json!({
            "id": "m-1",
            "stream": "orders.eu",
            "attempt": 2,
            "size": 1200,
            "header": {
                "content-type": "application/json",
                "x-locale": "héllo",
                "x-empty": "",
                "x-note": "it's"
            },
            "value": {
                "refund": {
                    "amount": 42.5,
                    "currency": "EUR",
                    "paid": true
                }
            }
        })
    }

    #[test]
    fn the_language_evaluates_per_the_table() {
        let doc = sample();
        let table: &[(&str, bool)] = &[
            ("id = 'm-1'", true),
            ("id != 'm-1'", false),
            ("stream = 'orders.eu'", true),
            ("stream != 'orders.eu'", false),
            ("attempt = 2", true),
            ("attempt = 2.0", true),
            ("attempt != 2", false),
            ("size = 1200", true),
            ("size < 1200", false),
            ("size <= 1200", true),
            ("size > 1199", true),
            ("size >= 1201", false),
            ("attempt < 3", true),
            ("attempt > 3", false),
            ("attempt >= 2.0", true),
            ("size >= 1200.5", false),
            ("value.refund.amount = 42.5", true),
            ("value.refund.amount <= 42.5", true),
            ("value.refund.amount > 42", true),
            ("stream < 'orders.eu'", false),
            ("stream <= 'orders.eu'", true),
            ("stream > 'orders.e'", true),
            ("stream >= 'z'", false),
            ("stream ~ 'eu'", true),
            ("stream ~ 'EU'", false),
            ("stream ~ 'orders'", true),
            ("stream ~ 'us'", false),
            ("stream ~ 1", false),
            ("stream ~ null", false),
            ("header.content-type = 'application/json'", true),
            ("header.content-type ~ 'json'", true),
            ("value.refund.paid = true", true),
            ("value.refund.paid = false", false),
            ("value.refund.paid != false", true),
            ("value.refund.paid < true", false),
            ("value.refund.paid ~ 'true'", false),
            ("attempt = '2'", false),
            ("attempt != '2'", true),
            ("attempt < '3'", false),
            ("attempt > '3'", false),
            ("size >= '1200'", false),
            ("attempt = true", false),
            ("attempt != true", true),
            ("stream = 2", false),
            ("stream != 2", true),
            ("stream = null", false),
            ("stream != null", true),
            ("attempt = null", false),
            ("attempt != null", true),
            ("missing = null", true),
            ("missing != null", false),
            ("missing = 1", false),
            ("missing != 1", true),
            ("missing < 1", false),
            ("missing > 1", false),
            ("missing = true", false),
            ("missing != true", true),
            ("missing ~ 'x'", false),
            ("value = 1", false),
            ("value != 1", true),
            ("value = null", false),
            ("header < 1", false),
            ("value ~ 'x'", false),
            ("value.refund = 1", false),
            ("value.refund != 1", true),
            ("id.sub = null", true),
            ("id.sub = 'm-1'", false),
            ("deep.path.goes.here = null", true),
            ("original.error = null", true),
            ("original.error != null", false),
            ("header.x-locale = 'héllo'", true),
            ("header.x-locale ~ 'él'", true),
            ("header.x-empty = ''", true),
            ("header.x-empty != ''", false),
            ("header.x-empty = null", false),
            ("stream ~ ''", true),
            ("header.x-note = 'it''s'", true),
            ("header.x-note ~ 't''s'", true),
            ("attempt = 1 or attempt = 2 and stream = 'orders.eu'", true),
            ("attempt = 1 or attempt = 2 and stream = 'orders.us'", false),
            (
                "(attempt = 1 or attempt = 2) and stream = 'orders.us'",
                false,
            ),
            ("not stream = 'orders.eu' or attempt = 2", true),
            ("not stream = 'orders.eu'", false),
            ("not not stream = 'orders.eu'", true),
            ("not not not stream = 'orders.eu'", false),
            ("not (stream = 'orders.eu' and attempt = 2)", false),
            ("not stream = 'orders.us' and attempt = 2", true),
            ("  stream = 'orders.eu'\n\t", true),
            ("value.refund.currency = 'EUR'", true),
            ("value.refund.currency != 'eur'", true),
            ("not = null", true),
            ("not = 1", false),
            ("or = null", true),
            ("attempt = 2 and = null", true),
            ("attempt = 2 or = null", true),
            ("true", true),
            ("false", false),
            ("true and false", false),
            ("false or stream = 'orders.eu'", true),
            ("not true", false),
            ("true and stream = 'orders.eu'", true),
        ];
        for (text, want) in table {
            assert_eq!(Filter::parse(text).unwrap().matches(&doc), *want, "{text}");
        }
    }

    #[test]
    fn broken_filters_report_syntax_and_never_panic() {
        let bad = [
            "",
            "   ",
            "stream",
            "stream =",
            "= 1",
            "stream == 1",
            "stream ! 1",
            "stream = truex",
            "stream = 'unterminated",
            "stream = 1.",
            "stream = -",
            "stream = .5",
            "(stream = 1",
            "stream = 1)",
            "stream = 1 extra",
            "not",
            "()",
            "stream = 1 or",
            "stream = 1.5.6",
        ];
        for text in bad {
            assert!(
                matches!(Filter::parse(text), Err(FilterError::Syntax { .. })),
                "{text}"
            );
        }
    }

    #[test]
    fn the_limits_reject_with_distinct_errors() {
        let pad = |n: usize| format!("stream ~ '{}'", "a".repeat(n));
        assert_eq!(pad(1989).len(), 2000);
        assert!(Filter::parse(&pad(1989)).is_ok());
        assert!(matches!(
            Filter::parse(&pad(1990)),
            Err(FilterError::TooLong)
        ));

        let parens = |n: usize| format!("{}attempt = 2{}", "(".repeat(n), ")".repeat(n));
        assert!(Filter::parse(&parens(16)).is_ok());
        assert!(matches!(
            Filter::parse(&parens(17)),
            Err(FilterError::TooDeep)
        ));

        let nots = |n: usize| format!("{}attempt = 2", "not ".repeat(n));
        assert!(Filter::parse(&nots(16)).is_ok());
        assert!(matches!(
            Filter::parse(&nots(17)),
            Err(FilterError::TooDeep)
        ));

        let ors = |n: usize| vec!["attempt = 2"; n].join(" or ");
        assert!(Filter::parse(&ors(64)).is_ok());
        assert!(matches!(Filter::parse(&ors(65)), Err(FilterError::TooMany)));
    }

    fn lcg(seed: &mut u64) -> u64 {
        *seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *seed >> 33
    }

    fn random_doc(seed: &mut u64) -> Value {
        let mut object = serde_json::Map::new();
        for name in ["b", "c", "d", "e"] {
            if lcg(seed).is_multiple_of(5) {
                continue;
            }
            let value = match lcg(seed) % 4 {
                0 => Value::Bool(lcg(seed).is_multiple_of(2)),
                1 => Value::from((lcg(seed) % 50) as i64),
                2 => Value::from((lcg(seed) % 1000) as f64 / 8.0),
                _ => Value::from(format!("s{}", lcg(seed) % 3)),
            };
            object.insert(name.to_owned(), value);
        }
        if lcg(seed).is_multiple_of(2) {
            object.insert(
                "a".to_owned(),
                serde_json::json!({ "n": (lcg(seed) % 10) as i64 }),
            );
        }
        Value::Object(object)
    }

    #[test]
    fn not_not_and_and_true_keep_every_result_over_random_documents() {
        let mut seed = 7;
        let filters = [
            "a = 1",
            "a != 1",
            "b > 10",
            "b <= 10.5",
            "c ~ 's1'",
            "d = true",
            "d != false",
            "e = null",
            "a.n = 3",
            "a.n != 3",
            "not a = 1 or b = 3",
            "a = 1 and (b > 5 or c = null)",
            "not (a = 1 and d != true)",
        ];
        for _ in 0..60 {
            let doc = random_doc(&mut seed);
            for text in filters {
                let filter = Filter::parse(text).unwrap();
                let double = Filter::parse(&format!("not (not ({text}))")).unwrap();
                let with_true = Filter::parse(&format!("({text}) and true")).unwrap();
                assert_eq!(double.matches(&doc), filter.matches(&doc), "{text}");
                assert_eq!(with_true.matches(&doc), filter.matches(&doc), "{text}");
            }
        }
    }

    #[test]
    fn a_filter_serializes_as_its_source_text_and_parses_again() {
        let filter = Filter::parse("stream ~ 'eu' and attempt != null").unwrap();
        let text = serde_json::to_string(&filter).unwrap();
        assert_eq!(text, "\"stream ~ 'eu' and attempt != null\"");
        let back: Filter = serde_json::from_str(&text).unwrap();
        assert_eq!(back, filter);
        assert_eq!(filter.clone(), filter);
        assert_eq!(Filter::parse("attempt = 2"), Filter::parse("attempt = 2"));
        assert_ne!(Filter::parse("attempt = 2"), Filter::parse("attempt = 2.0"));
        assert!(serde_json::from_str::<Filter>("\"not (\"").is_err());
    }
}
