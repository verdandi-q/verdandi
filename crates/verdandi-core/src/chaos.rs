use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

pub const PERIOD: Duration = Duration::from_secs(30);

const BP: u64 = 10_000;
const GOLDEN: u64 = 0x9E37_79B9_7F4A_7C15;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Spec {
    pub leader_loss: Option<Duration>,
    pub duplicate_bp: u32,
    pub ack_delay: Option<Duration>,
    pub fetch_drop_bp: u32,
}

impl Spec {
    pub fn canonical(&self) -> String {
        let mut parts = Vec::new();
        if let Some(window) = self.leader_loss.filter(|d| !d.is_zero()) {
            parts.push(format!("leader-loss={}ms", window.as_millis()));
        }
        if self.duplicate_bp != 0 {
            parts.push(format!("duplicate={}", percent_text(self.duplicate_bp)));
        }
        if let Some(delay) = self.ack_delay.filter(|d| !d.is_zero()) {
            parts.push(format!("ack-delay={}ms", delay.as_millis()));
        }
        if self.fetch_drop_bp != 0 {
            parts.push(format!("fetch-drop={}", percent_text(self.fetch_drop_bp)));
        }
        parts.join(",")
    }

    pub fn is_off(&self) -> bool {
        self.leader_loss.is_none_or(|d| d.is_zero())
            && self.duplicate_bp == 0
            && self.ack_delay.is_none_or(|d| d.is_zero())
            && self.fetch_drop_bp == 0
    }
}

pub fn parse(text: &str) -> Result<Spec, String> {
    let mut spec = Spec::default();
    let mut seen = [false; 4];
    for segment in text.split(',') {
        let segment = segment.trim();
        if segment.is_empty() {
            continue;
        }
        let Some((name, value)) = segment.split_once('=') else {
            return Err(format!("chaos spec segment without '=': {segment}"));
        };
        let (name, value) = (name.trim(), value.trim());
        let index = match name {
            "leader-loss" => 0,
            "duplicate" => 1,
            "ack-delay" => 2,
            "fetch-drop" => 3,
            "" => return Err("chaos spec segment without a fault name".to_owned()),
            other => return Err(format!("unknown chaos fault: {other}")),
        };
        if std::mem::replace(&mut seen[index], true) {
            return Err(format!("repeated chaos fault: {name}"));
        }
        match index {
            0 => {
                let window = duration(name, value)?;
                if window >= PERIOD {
                    return Err(format!("{name}: window must be under 30s"));
                }
                spec.leader_loss = Some(window);
            }
            1 => spec.duplicate_bp = percent(name, value)?,
            2 => spec.ack_delay = Some(duration(name, value)?),
            _ => spec.fetch_drop_bp = percent(name, value)?,
        }
    }
    Ok(spec)
}

fn duration(name: &str, text: &str) -> Result<Duration, String> {
    let (unit_ms, number) = if let Some(number) = text.strip_suffix("ms") {
        (1u64, number)
    } else if let Some(number) = text.strip_suffix('s') {
        (1_000, number)
    } else if let Some(number) = text.strip_suffix('m') {
        (60_000, number)
    } else {
        return Err(format!("{name}: duration needs the unit ms, s or m"));
    };
    let malformed =
        || format!("{name}: duration must be a positive whole number with unit ms, s or m");
    if number.is_empty() || !number.bytes().all(|b| b.is_ascii_digit()) {
        return Err(malformed());
    }
    let value: u64 = number
        .parse()
        .map_err(|_| format!("{name}: duration is too large"))?;
    if value == 0 {
        return Err(malformed());
    }
    let ms = value
        .checked_mul(unit_ms)
        .ok_or_else(|| format!("{name}: duration is too large"))?;
    Ok(Duration::from_millis(ms))
}

fn percent(name: &str, text: &str) -> Result<u32, String> {
    let Some(body) = text.strip_suffix('%') else {
        return Err(format!("{name}: percent needs a % suffix"));
    };
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    let (whole, fraction) = match body.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (body, None),
    };
    let malformed =
        || format!("{name}: percent must be a number from 0 to 100 with at most two decimals");
    if !digits(whole) || fraction.is_some_and(|f| !digits(f) || f.len() > 2) {
        return Err(malformed());
    }
    let whole: u32 = whole
        .parse()
        .map_err(|_| format!("{name}: percent above 100"))?;
    let mut hundredths = 0u32;
    for (index, digit) in fraction.unwrap_or("").bytes().enumerate() {
        hundredths += u32::from(digit - b'0') * if index == 0 { 10 } else { 1 };
    }
    if whole > 100 || (whole == 100 && hundredths > 0) {
        return Err(format!("{name}: percent above 100"));
    }
    Ok(whole * 100 + hundredths)
}

fn percent_text(bp: u32) -> String {
    if bp.is_multiple_of(100) {
        return format!("{}%", bp / 100);
    }
    let fraction = format!("{:02}", bp % 100);
    format!("{}.{}%", bp / 100, fraction.trim_end_matches('0'))
}

pub struct Chaos {
    spec: RwLock<Spec>,
    leader: AtomicU64,
    counter: AtomicU64,
    period: Duration,
}

impl Chaos {
    pub fn new(spec: Spec) -> Chaos {
        Chaos::with_period(spec, PERIOD)
    }

    pub fn with_period(spec: Spec, period: Duration) -> Chaos {
        Chaos {
            spec: RwLock::new(spec),
            leader: AtomicU64::new(0),
            counter: AtomicU64::new(GOLDEN),
            period,
        }
    }

    pub fn set(&self, spec: Spec) {
        *self.spec.write().unwrap_or_else(|e| e.into_inner()) = spec;
    }

    pub fn spec(&self) -> Spec {
        *self.spec.read().unwrap_or_else(|e| e.into_inner())
    }

    pub fn leader(&self, id: u64) {
        self.leader.store(id, Relaxed);
    }

    pub fn cut_at(&self, peer: u64, elapsed: Duration) -> bool {
        let Some(window) = self.spec().leader_loss else {
            return false;
        };
        let leader = self.leader.load(Relaxed);
        if leader == 0 || peer != leader {
            return false;
        }
        let phase = if self.period.is_zero() {
            0
        } else {
            elapsed.as_nanos() % self.period.as_nanos()
        };
        phase < window.as_nanos()
    }

    pub fn duplicate(&self) -> bool {
        let bp = self.spec().duplicate_bp;
        self.chance(bp)
    }

    pub fn fetch_drop(&self) -> bool {
        let bp = self.spec().fetch_drop_bp;
        self.chance(bp)
    }

    pub fn ack_delay(&self) -> Option<Duration> {
        self.spec().ack_delay.filter(|d| !d.is_zero())
    }

    pub fn seed(&self, value: u64) {
        self.counter.store(value, Relaxed);
    }

    fn chance(&self, bp: u32) -> bool {
        self.advance() % BP < u64::from(bp)
    }

    fn advance(&self) -> u64 {
        let mut current = self.counter.load(Relaxed);
        loop {
            let mut next = if current == 0 { GOLDEN } else { current };
            next ^= next << 13;
            next ^= next >> 7;
            next ^= next << 17;
            match self
                .counter
                .compare_exchange_weak(current, next, Relaxed, Relaxed)
            {
                Ok(_) => return next,
                Err(actual) => current = actual,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn window(ms: u64) -> Chaos {
        Chaos::with_period(
            Spec {
                leader_loss: Some(Duration::from_millis(ms)),
                ..Spec::default()
            },
            Duration::from_millis(200),
        )
    }

    #[test]
    fn parse_accepts_every_fault_and_trims_spaces() {
        let spec = parse(" leader-loss = 3s , duplicate = 1.5% , ack-delay=2s , fetch-drop=0.25% ")
            .unwrap();
        assert_eq!(
            spec,
            Spec {
                leader_loss: Some(ms(3_000)),
                duplicate_bp: 150,
                ack_delay: Some(ms(2_000)),
                fetch_drop_bp: 25,
            }
        );
    }

    #[test]
    fn empty_and_whitespace_only_text_disables_every_fault() {
        assert!(parse("").unwrap().is_off());
        assert!(parse("   \t ").unwrap().is_off());
        assert!(parse(" , ,").unwrap().is_off());
    }

    #[test]
    fn parse_accepts_wildcard_units_and_bounds() {
        let spec = parse("leader-loss=29s,duplicate=100%,ack-delay=1m,fetch-drop=0%").unwrap();
        assert_eq!(spec.leader_loss, Some(ms(29_000)));
        assert_eq!(spec.duplicate_bp, 10_000);
        assert_eq!(spec.ack_delay, Some(ms(60_000)));
        assert_eq!(spec.fetch_drop_bp, 0);
    }

    #[test]
    fn canonical_prints_the_fields_in_order_with_ms_and_percent() {
        let spec = parse("fetch-drop=1%,ack-delay=2000ms,duplicate=1%,leader-loss=3000ms").unwrap();
        assert_eq!(
            spec.canonical(),
            "leader-loss=3000ms,duplicate=1%,ack-delay=2000ms,fetch-drop=1%"
        );
    }

    #[test]
    fn canonical_omits_off_faults_and_trims_decimals() {
        assert_eq!(Spec::default().canonical(), "");
        let spec = parse("leader-loss=29s,duplicate=0.05%,fetch-drop=100%").unwrap();
        assert_eq!(
            spec.canonical(),
            "leader-loss=29000ms,duplicate=0.05%,fetch-drop=100%"
        );
        assert_eq!(
            parse("duplicate=1.50%").unwrap().canonical(),
            "duplicate=1.5%"
        );
        assert_eq!(
            parse("duplicate=10.10%").unwrap().canonical(),
            "duplicate=10.1%"
        );
        assert_eq!(parse("duplicate=0%").unwrap().canonical(), "");
    }

    #[test]
    fn canonical_round_trips_through_parse() {
        let spec =
            parse("leader-loss=29999ms,duplicate=12.34%,ack-delay=250ms,fetch-drop=0.5%").unwrap();
        assert_eq!(parse(&spec.canonical()).unwrap(), spec);
    }

    #[test]
    fn leader_loss_window_must_be_under_the_period() {
        assert_eq!(
            parse("leader-loss=29999ms").unwrap().leader_loss,
            Some(ms(29_999))
        );
        for (text, expected) in [
            ("leader-loss=30s", "leader-loss: window must be under 30s"),
            ("leader-loss=1m", "leader-loss: window must be under 30s"),
        ] {
            assert_eq!(parse(text).unwrap_err(), expected, "{text}");
        }
    }

    #[test]
    fn parse_names_the_fault_it_rejects() {
        for (text, expected) in [
            ("nope=1%", "unknown chaos fault: nope"),
            (
                "duplicate=1%,duplicate=2%",
                "repeated chaos fault: duplicate",
            ),
            ("duplicate=1", "duplicate: percent needs a % suffix"),
            ("duplicate=101%", "duplicate: percent above 100"),
            (
                "leader-loss=3",
                "leader-loss: duration needs the unit ms, s or m",
            ),
            (
                "ack-delay=soon",
                "ack-delay: duration needs the unit ms, s or m",
            ),
            (
                "leader-loss=0ms",
                "leader-loss: duration must be a positive whole number with unit ms, s or m",
            ),
            (
                "fetch-drop=abc%",
                "fetch-drop: percent must be a number from 0 to 100 with at most two decimals",
            ),
            (
                "duplicate=1.234%",
                "duplicate: percent must be a number from 0 to 100 with at most two decimals",
            ),
            (
                "leader-loss=1.5s",
                "leader-loss: duration must be a positive whole number with unit ms, s or m",
            ),
            (
                "duplicate=1.2.3%",
                "duplicate: percent must be a number from 0 to 100 with at most two decimals",
            ),
            ("leader-loss", "chaos spec segment without '=': leader-loss"),
        ] {
            let error = parse(text).unwrap_err();
            assert_eq!(error, expected, "{text}");
        }
    }

    #[test]
    fn cut_at_drops_only_the_first_window_of_each_period() {
        let chaos = window(50);
        chaos.leader(7);
        for (elapsed, cut) in [
            (0, true),
            (49, true),
            (50, false),
            (100, false),
            (199, false),
            (200, true),
            (249, true),
            (250, false),
            (400, true),
            (450, false),
        ] {
            assert_eq!(chaos.cut_at(7, ms(elapsed)), cut, "{elapsed}");
        }
    }

    #[test]
    fn cut_follows_the_leader_and_ignores_other_peers() {
        let chaos = window(50);
        chaos.leader(1);
        assert!(chaos.cut_at(1, ms(10)));
        assert!(!chaos.cut_at(2, ms(10)));
        chaos.leader(2);
        assert!(chaos.cut_at(2, ms(10)));
        assert!(!chaos.cut_at(1, ms(10)));
    }

    #[test]
    fn no_cut_without_a_leader_or_without_a_window() {
        let off = Chaos::with_period(Spec::default(), ms(200));
        off.leader(7);
        assert!(!off.cut_at(7, ms(0)));

        let chaos = window(50);
        chaos.leader(0);
        assert!(!chaos.cut_at(7, ms(0)));
        assert!(!chaos.cut_at(0, ms(0)));
    }

    #[test]
    fn a_frame_to_a_peer_is_never_cut_when_this_node_is_the_leader() {
        let chaos = window(50);
        chaos.leader(9);
        for elapsed in [0, 10, 49, 50, 199] {
            assert!(!chaos.cut_at(8, ms(elapsed)), "{elapsed}");
        }
    }

    #[test]
    fn a_controller_without_a_seed_is_deterministic() {
        let first = window(5_000);
        let second = window(5_000);
        first.leader(7);
        second.leader(7);
        for _ in 0..8 {
            assert_eq!(
                first.duplicate(),
                second.duplicate(),
                "two controllers disagree without a seed"
            );
        }
        assert!(first.cut_at(7, ms(0)));
        assert!(!first.cut_at(8, ms(0)));
    }

    #[test]
    fn a_seeded_counter_gives_expected_duplicate_and_fetch_drop_decisions() {
        let chaos = Chaos::new(parse("duplicate=50%,fetch-drop=50%").unwrap());
        chaos.seed(42);
        let duplicate: Vec<bool> = (0..12).map(|_| chaos.duplicate()).collect();
        let fetch: Vec<bool> = (0..12).map(|_| chaos.fetch_drop()).collect();
        assert_eq!(
            duplicate,
            [
                false, false, true, false, true, false, false, true, true, true, false, true
            ]
        );
        assert_eq!(
            fetch,
            [
                false, true, true, false, true, false, true, false, false, true, true, true
            ]
        );
        assert!(duplicate.contains(&true) && duplicate.contains(&false));
        assert!(fetch.contains(&true) && fetch.contains(&false));
    }

    #[test]
    fn the_counter_advances_on_every_decision() {
        let chaos = Chaos::new(parse("duplicate=0%").unwrap());
        chaos.seed(42);
        assert!(!chaos.duplicate());
        chaos.set(parse("duplicate=50%").unwrap());
        let shifted: Vec<bool> = (0..12).map(|_| chaos.duplicate()).collect();
        assert_eq!(
            shifted,
            [
                false, true, false, true, false, false, true, true, true, false, true, false
            ]
        );
    }

    #[test]
    fn certain_and_off_percentages_are_constants_against_a_fixed_seed() {
        let always = Chaos::new(parse("duplicate=100%,fetch-drop=100%").unwrap());
        always.seed(9);
        for _ in 0..64 {
            assert!(always.duplicate());
            assert!(always.fetch_drop());
        }
        let never = Chaos::new(parse("duplicate=0%,fetch-drop=0%").unwrap());
        never.seed(9);
        for _ in 0..64 {
            assert!(!never.duplicate());
            assert!(!never.fetch_drop());
        }
    }

    #[test]
    fn ack_delay_is_some_only_when_configured() {
        assert_eq!(Chaos::new(Spec::default()).ack_delay(), None);
        assert_eq!(
            Chaos::new(parse("ack-delay=30ms").unwrap()).ack_delay(),
            Some(ms(30))
        );
    }

    #[test]
    fn set_replaces_the_spec() {
        let chaos = Chaos::new(Spec::default());
        assert!(chaos.spec().is_off());
        chaos.set(parse("duplicate=2%").unwrap());
        assert_eq!(chaos.spec().duplicate_bp, 200);
        chaos.set(Spec::default());
        assert!(chaos.spec().is_off());
    }

    #[test]
    fn a_seed_replaces_the_counter() {
        let first = Chaos::new(parse("duplicate=50%").unwrap());
        first.seed(123);
        let head: Vec<bool> = (0..16).map(|_| first.duplicate()).collect();
        let second = Chaos::new(parse("duplicate=50%").unwrap());
        second.seed(123);
        let again: Vec<bool> = (0..16).map(|_| second.duplicate()).collect();
        assert_eq!(head, again);
    }
}
