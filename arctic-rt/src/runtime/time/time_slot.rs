use std::cmp::Ordering;
use std::time::Instant;

use super::TimerId;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) struct Slot {
    id: TimerId,
    when: Instant,
}

impl Slot {
    #[cfg(test)]
    pub(super) fn new(when: Instant) -> Self {
        let id = TimerId::next();
        Slot { id, when }
    }

    pub(super) fn with_id(id: TimerId, when: Instant) -> Self {
        Slot { id, when }
    }

    pub(super) fn id(&self) -> TimerId {
        self.id
    }

    pub(super) fn when(&self) -> Instant {
        self.when
    }
}

impl PartialOrd for Slot {
    fn partial_cmp(&self, other: &Slot) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Slot {
    fn cmp(&self, other: &Self) -> Ordering {
        match self.when.cmp(&other.when) {
            Ordering::Equal => match self.id.cmp(&other.id) {
                Ordering::Equal => Ordering::Equal,
                cmp => cmp,
            },
            cmp => cmp,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn test_slot_cmp() {
        let slot1 = Slot::new(Instant::now());
        let slot2 = Slot::new(Instant::now() + Duration::from_millis(1));
        assert!(slot1 < slot2);
    }

    #[test]
    fn test_slot_cmp_equal() {
        let now = Instant::now();
        let slot1 = Slot::with_id(TimerId(1), now);
        let slot2 = Slot::with_id(TimerId::zero(), now);
        assert_eq!(slot1.cmp(&slot2), Ordering::Greater);
    }
}
