//! Pure, bounded admission and completion accounting for paired experiments.
//! No model, database, filesystem, timing or statistics dependencies.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Pilot,
    Formal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arm {
    Disabled,
    Reuse,
}

impl Arm {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Reuse => "recovery-populated",
        }
    }

    pub const fn index(self) -> usize {
        match self {
            Self::Disabled => 0,
            Self::Reuse => 1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PairError {
    InvalidMode,
    InvalidCount,
    OutOfRange,
    UnexpectedSample,
    SeriesIdentity,
    PairIdentity,
    Incomplete,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PairPlan {
    mode: Mode,
    count: u16,
}

impl PairPlan {
    pub fn parse(mode: &str, count: &str) -> Result<Self, PairError> {
        let mode = match mode {
            "pilot" => Mode::Pilot,
            "formal" => Mode::Formal,
            _ => return Err(PairError::InvalidMode),
        };
        if count.is_empty() || !count.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(PairError::InvalidCount);
        }
        let count = count.parse().map_err(|_| PairError::InvalidCount)?;
        Self::new(mode, count)
    }

    pub fn new(mode: Mode, count: u16) -> Result<Self, PairError> {
        let bounds = match mode {
            Mode::Pilot => 1..=4,
            Mode::Formal => 30..=128,
        };
        if !bounds.contains(&count) {
            return Err(PairError::InvalidCount);
        }
        Ok(Self { mode, count })
    }

    pub const fn mode(self) -> Mode {
        self.mode
    }

    pub const fn count(self) -> u16 {
        self.count
    }

    pub fn order(self, pair: u16) -> Result<[Arm; 2], PairError> {
        if pair >= self.count {
            return Err(PairError::OutOfRange);
        }
        Ok(if pair.is_multiple_of(2) {
            [Arm::Disabled, Arm::Reuse]
        } else {
            [Arm::Reuse, Arm::Disabled]
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sample {
    pub pair: u16,
    pub arm: Arm,
    pub series_identity: [u8; 32],
    pub pair_identity: [u8; 32],
    pub passed: bool,
}

#[derive(Debug, Clone)]
pub struct PairLedger {
    plan: PairPlan,
    series_identity: [u8; 32],
    active_pair_identity: Option<[u8; 32]>,
    accepted: u16,
    failed: u16,
}

impl PairLedger {
    pub const fn new(plan: PairPlan, series_identity: [u8; 32]) -> Self {
        Self {
            plan,
            series_identity,
            active_pair_identity: None,
            accepted: 0,
            failed: 0,
        }
    }

    pub fn record(&mut self, sample: Sample) -> Result<(), PairError> {
        let pair = self.accepted / 2;
        let ordinal = usize::from(self.accepted % 2);
        let order = self.plan.order(pair)?;
        if sample.pair != pair || sample.arm != order[ordinal] {
            return Err(PairError::UnexpectedSample);
        }
        if sample.series_identity != self.series_identity {
            return Err(PairError::SeriesIdentity);
        }
        if ordinal == 1 && self.active_pair_identity != Some(sample.pair_identity) {
            return Err(PairError::PairIdentity);
        }
        // Validate the whole receipt before changing progress or failure accounting.
        self.active_pair_identity = (ordinal == 0).then_some(sample.pair_identity);
        self.accepted += 1; // Admission caps all counters at 256.
        self.failed += u16::from(!sample.passed);
        Ok(())
    }

    pub const fn accepted(&self) -> u16 {
        self.accepted
    }

    pub const fn failed(&self) -> u16 {
        self.failed
    }

    pub fn finish(&self) -> Result<(), PairError> {
        if self.accepted != self.plan.count * 2 {
            return Err(PairError::Incomplete);
        }
        if self.failed != 0 {
            return Err(PairError::Failed);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(pair: u16, arm: Arm, passed: bool) -> Sample {
        Sample {
            pair,
            arm,
            series_identity: [7; 32],
            pair_identity: [pair as u8; 32],
            passed,
        }
    }

    #[test]
    fn explicit_mode_and_count_never_downgrade_formal() {
        for count in [0, 5, 29, 129, u16::MAX] {
            assert!(PairPlan::new(Mode::Pilot, count).is_err());
            assert!(PairPlan::new(Mode::Formal, count).is_err());
        }
        for count in [1, 4] {
            assert_eq!(PairPlan::new(Mode::Pilot, count).unwrap().count(), count);
            assert!(PairPlan::new(Mode::Formal, count).is_err());
        }
        for count in [30, 128] {
            assert_eq!(
                PairPlan::new(Mode::Formal, count).unwrap().mode(),
                Mode::Formal
            );
        }
        assert_eq!(PairPlan::parse("formal", "30").unwrap().count(), 30);
        assert_eq!(PairPlan::parse("pilot", "1").unwrap().mode(), Mode::Pilot);
        for (mode, count) in [
            ("", "30"),
            ("Formal", "30"),
            ("pilot", "+1"),
            ("pilot", " 1"),
            ("pilot", "1.0"),
            ("formal", "65536"),
        ] {
            assert!(PairPlan::parse(mode, count).is_err());
        }
        assert_eq!(Arm::Disabled.name(), "disabled");
        assert_eq!(Arm::Reuse.name(), "recovery-populated");
        assert_eq!((Arm::Disabled.index(), Arm::Reuse.index()), (0, 1));
    }

    #[test]
    fn every_bounded_plan_alternates_and_rejects_past_end() {
        for count in 30..=128 {
            let plan = PairPlan::new(Mode::Formal, count).unwrap();
            let mut ledger = PairLedger::new(plan, [7; 32]);
            for pair in 0..count {
                let expected = if pair % 2 == 0 {
                    [Arm::Disabled, Arm::Reuse]
                } else {
                    [Arm::Reuse, Arm::Disabled]
                };
                assert_eq!(plan.order(pair).unwrap(), expected);
                for arm in expected {
                    ledger.record(sample(pair, arm, true)).unwrap();
                }
            }
            assert_eq!(ledger.accepted(), count * 2);
            assert_eq!(ledger.failed(), 0);
            assert_eq!(ledger.finish(), Ok(()));
            assert_eq!(plan.order(count), Err(PairError::OutOfRange));
            assert_eq!(
                ledger.record(sample(count, Arm::Disabled, true)),
                Err(PairError::OutOfRange)
            );
        }
    }

    #[test]
    fn invalid_receipts_do_not_advance_or_erase_failures() {
        let plan = PairPlan::new(Mode::Pilot, 1).unwrap();
        let mut ledger = PairLedger::new(plan, [7; 32]);
        assert_eq!(ledger.finish(), Err(PairError::Incomplete));
        assert_eq!(
            ledger.record(sample(0, Arm::Reuse, true)),
            Err(PairError::UnexpectedSample)
        );
        assert_eq!(
            ledger.record(sample(1, Arm::Disabled, true)),
            Err(PairError::UnexpectedSample)
        );
        let mut wrong = sample(0, Arm::Disabled, true);
        wrong.series_identity = [8; 32];
        assert_eq!(ledger.record(wrong), Err(PairError::SeriesIdentity));
        assert_eq!(ledger.accepted(), 0);
        ledger.record(sample(0, Arm::Disabled, false)).unwrap();
        assert_eq!(
            ledger.record(sample(0, Arm::Disabled, true)),
            Err(PairError::UnexpectedSample)
        );
        let mut wrong = sample(0, Arm::Reuse, true);
        wrong.pair_identity = [9; 32];
        assert_eq!(ledger.record(wrong), Err(PairError::PairIdentity));
        assert_eq!(ledger.accepted(), 1);
        assert_eq!(ledger.failed(), 1);
        assert_eq!(ledger.finish(), Err(PairError::Incomplete));
        ledger.record(sample(0, Arm::Reuse, true)).unwrap();
        assert_eq!(ledger.finish(), Err(PairError::Failed));
        assert_eq!(ledger.failed(), 1);
    }
}
