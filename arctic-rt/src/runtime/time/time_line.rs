use std::task::Waker;
use std::time::{Duration, Instant};

use error_stack::ResultExt;

use crate::time::TimerId;
use crate::{Error, Result};

use super::time_slot::Slot;

#[derive(Debug)]
pub(super) struct TimeLine {
    pub(super) base: Instant,
    pub(super) window: Duration,
    pub(super) slot_duration: Duration,
    pub(super) slots: Box<[Option<(Slot, Waker)>]>,
    pub(super) subslots: usize,
    pub(super) count: usize,
    pub(super) first_last: Option<(Instant, Instant)>,
}

impl TimeLine {
    pub(super) fn new(
        base: Instant,
        window: Duration,
        slot_duration: Duration,
        subslots: usize,
    ) -> Result<TimeLine> {
        if slot_duration > window {
            return Err(Error::Time).attach_with(|| {
                format!(
                    "Slot duration = {}us must be < window = {}us",
                    slot_duration.as_micros(),
                    window.as_micros()
                )
            });
        }

        let len = (window.as_micros() / slot_duration.as_micros()) as usize * subslots;

        Ok(TimeLine {
            base,
            window,
            slot_duration,
            slots: vec![None; len].into_boxed_slice(),
            subslots,
            count: 0,
            first_last: None,
        })
    }

    pub(super) fn calc_index(&self, when: Instant) -> usize {
        calc_index(when, self.base, self.slot_duration, self.subslots)
    }

    pub(super) fn insert_slot(&mut self, slot: Slot, waker: Waker) -> Result<bool> {
        let when = slot.when();

        if when < self.base {
            return Err(Error::Time).attach("Time line has not started");
        }

        if when - self.base > self.window {
            return Err(Error::Time).attach("Time line is over");
        }

        let index = self.calc_index(slot.when());

        let Some(vacant_slot) = self
            .slots
            .iter_mut()
            .skip(index)
            .take(self.subslots)
            .find(|s: &&mut Option<(Slot, Waker)>| s.is_none())
        else {
            return Ok(false);
        };

        *vacant_slot = Some((slot, waker));
        self.count += 1;

        if let Some((first, last)) = self.first_last {
            if when < first {
                self.first_last = Some((when, last));
            }
            if when > last {
                self.first_last = Some((first, when));
            }
        } else {
            self.first_last = Some((when, when));
        }

        Ok(true)
    }

    pub(super) fn insert(&mut self, id: TimerId, when: Instant, waker: &Waker) -> Result<bool> {
        // For the same ID in this deadline bucket, update the existing entry.
        // This lookup does not search other buckets when the deadline changes.
        if when >= self.base && when - self.base <= self.window {
            let index = self.calc_index(when);

            if let Some((_, current_waker)) = self
                .slots
                .iter_mut()
                .skip(index)
                .take(self.subslots)
                .flatten()
                .find(|(slot, _)| slot.id() == id)
            {
                if !current_waker.will_wake(waker) {
                    // Replace the existing timer's waker when the new one differs.
                    current_waker.clone_from(waker);
                }

                return Ok(true);
            }
        }

        let slot = Slot::with_id(id, when);
        self.insert_slot(slot, waker.clone())
    }

    pub(super) fn in_range(&self, when: Instant) -> bool {
        when >= self.base && when - self.base < self.window
    }

    pub(super) fn can_shoot(&self, when: Instant) -> bool {
        when >= self.base
    }

    pub(crate) fn wake_ready(&mut self, now: Instant) {
        if let Some((first, last)) = self.first_last {
            if now < first {
                return;
            }

            let start_index = self.calc_index(first);
            let end_index = self.calc_index(if now <= last { now } else { last }) + 1;

            self.slots
                .iter_mut()
                .skip(start_index)
                .take(end_index - start_index)
                .for_each(|slot| {
                    if let Some((slot, waker)) = slot.take() {
                        self.count -= 1;
                        if slot.when() <= now {
                            waker.wake_by_ref();
                        }
                    }
                });

            if now > last {
                self.first_last = None;
            } else {
                let start_index = self.calc_index(now);
                let end_index = self.calc_index(last) + 1;

                let first_last = self
                    .slots
                    .iter_mut()
                    .skip(start_index)
                    .take(end_index - start_index)
                    .find(|v| v.is_some())
                    .and_then(|v| v.as_ref())
                    .map(|(slot, _)| (slot.when(), last));

                self.first_last = first_last;
            }
        }
    }

    pub(super) fn remove_timer(&mut self, id: TimerId, when: Instant) {
        let index = self.calc_index(when);
        let mut real_index = None;

        for i in index..index + self.subslots {
            if let Some(Some((slot, _))) = self.slots.get_mut(i)
                && slot.id() == id
            {
                real_index = Some(i);
                break;
            }
        }

        if let Some(i) = real_index {
            self.slots[i] = None;
            self.count -= 1;
        }
    }

    pub(super) fn next_check(&self) -> Option<Instant> {
        self.first_last.map(|(first, _last)| first)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.count() == 0
    }

    pub(super) fn count(&self) -> usize {
        self.count
    }
}

pub(super) fn calc_index(
    when: Instant,
    base: Instant,
    slot_duration: Duration,
    subslots: usize,
) -> usize {
    calc_index_vec(when, base, slot_duration, subslots)
}

pub(super) fn calc_index_vec(
    when: Instant,
    base: Instant,
    slot_duration: Duration,
    subslots: usize,
) -> usize {
    ((when - base).as_micros() / slot_duration.as_micros()) as usize * subslots
}

#[cfg(test)]
mod tests {
    use super::*;

    use test_case::test_case;

    #[test_case(5, 0 ; "5ms goes to the first slot")]
    #[test_case(15, 1; "15ms goes to the second slot")]
    #[test_case(25, 2; "25ms goes to the third slot")]
    #[test_case(30, 3; "30ms goes to the fourth slot")]
    #[test_case(31, 3; "31ms goes to the fourth slot")]
    #[test_case(39, 3; "39ms goes to the fourth slot")]
    fn time_line_insert(ms: u64, slot: usize) {
        let now = Instant::now();

        let mut timeline = TimeLine::new(
            now,
            Duration::from_millis(100),
            Duration::from_millis(10),
            1,
        )
        .expect("timeline");

        let dummy_waker = Waker::noop();
        let when = now + Duration::from_millis(ms);

        timeline
            .insert(TimerId::next(), when, dummy_waker)
            .expect("insert timer");

        assert_eq!(timeline.slots[slot].as_ref().expect("slot").0.when(), when);
    }

    #[test]
    fn time_line_4_insert() {
        let now = Instant::now();

        let mut timeline =
            TimeLine::new(now, Duration::from_millis(100), Duration::from_millis(1), 4)
                .expect("timeline");

        let dummy_waker = Waker::noop();

        let mut check = |ms: u64, offset: usize, expect_no_subslots: bool| {
            let when = now + Duration::from_millis(ms);

            let has_subslots = timeline
                .insert(TimerId::next(), when, dummy_waker)
                .expect("insert");

            if expect_no_subslots {
                assert!(!has_subslots, "Expecting no subslots");
            } else {
                let index = ms as usize * 4 + offset;
                assert_eq!(timeline.slots[index].as_ref().expect("slot").0.when(), when);
            }
        };

        check(0, 0, false);
        check(0, 1, false);
        check(0, 2, false);
        check(0, 3, false);
        check(1, 0, false);
        check(1, 1, false);
        check(1, 2, false);
        check(1, 3, false);
        check(2, 0, false);
        check(2, 1, false);
        check(2, 2, false);
        check(2, 3, false);
        check(3, 0, false);
        check(3, 1, false);
        check(3, 2, false);
        check(3, 3, false);
        check(3, 4, true);
    }

    #[test_case(true, 1, "Time line has not started"; "1ms before start")]
    #[test_case(false, 101, "Time line is over"; "1ms after end")]
    fn time_line_insert_error(is_negative: bool, ms: u64, ctx: &str) {
        let now = Instant::now();

        let mut timeline = TimeLine::new(
            now,
            Duration::from_millis(100),
            Duration::from_millis(10),
            1,
        )
        .expect("timeline");

        let dummy_waker = Waker::noop();

        let when = if is_negative {
            now - Duration::from_millis(ms)
        } else {
            now + Duration::from_millis(ms)
        };

        let err = timeline
            .insert(TimerId::next(), when, dummy_waker)
            .expect_err("insert timer");

        let has_error = err.frames().any(|f| f.downcast_ref::<&str>() == Some(&ctx));
        assert!(has_error, "Missing error");
    }
}
