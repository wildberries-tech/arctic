use std::task::Waker;
use std::time::{Duration, Instant};

use error_stack::ResultExt;

use crate::Result;
use crate::time::time_line::TimeLine;
use crate::time::{BtreeMapTimers, Error, TimerBackend};

#[derive(Debug)]
pub struct TimeWheel {
    last_check: Instant,
    time_lines: Vec<TimeLine>,
    rest: BtreeMapTimers,
}

impl TimeWheel {
    pub fn new(
        start: Instant,
        window: Duration,
        slot_duration: Duration,
        subslots: usize,
        time_lines: u32,
        start_offset: Option<Duration>,
    ) -> Result<TimeWheel> {
        let start_lines = start + start_offset.unwrap_or_default();

        let time_lines = (0..time_lines)
            .map(|i| TimeLine::new(start_lines + window * i, window, slot_duration, subslots))
            .collect::<Result<Vec<_>>>()?;

        Ok(TimeWheel {
            last_check: start,
            time_lines,
            rest: BtreeMapTimers::default(),
        })
    }

    fn update_from_other(first: &mut TimeLine, second: &mut TimeLine) {
        debug_assert!(first.slots.iter().all(|x| x.is_none()));
        debug_assert_eq!(first.count, 0);
        debug_assert_eq!(first.base + first.window, second.base);

        first.base = second.base;
        first.first_last = second.first_last.take();

        std::mem::swap(&mut first.slots, &mut second.slots);
        std::mem::swap(&mut first.count, &mut second.count);
    }

    fn need_rotate(&self, when: Instant) -> bool {
        let maybe_rotate = self
            .time_lines
            .first()
            .and_then(|first| {
                (first.calc_index(when) >= first.subslots * first.slots.len() || first.is_empty())
                    .then_some(())
            })
            .is_some();

        let time_lines_has_data = self.time_lines.iter().any(|line| !line.is_empty());
        let has_data = time_lines_has_data || !self.rest.is_empty();

        maybe_rotate && has_data || !time_lines_has_data && !self.rest.is_empty()
    }
}

impl TimerBackend for TimeWheel {
    fn wake_ready(&mut self, now: Instant) -> Result<()> {
        self.time_lines
            .iter_mut()
            .filter(|line| line.can_shoot(now))
            .for_each(|line| line.wake_ready(now));

        self.rest.wake_ready(now)?;

        while self.need_rotate(now) {
            for i in 1..self.time_lines.len() {
                let (a, b) = self.time_lines.split_at_mut(i);
                debug_assert!(!a.is_empty() && !b.is_empty());

                let last_a = a
                    .last_mut()
                    .ok_or(Error::Time)
                    .attach("Missing last for A")?;

                let first_b = b
                    .first_mut()
                    .ok_or(Error::Time)
                    .attach("Missing first for B")?;

                TimeWheel::update_from_other(last_a, first_b);
            }

            let rest = self.time_lines.last_mut().map(|last| {
                last.base += last.window;

                let mid = last.base + last.window;
                self.rest.take_before(mid)
            });

            if let Some(rest) = rest {
                for (slot, waker) in rest {
                    self.update_timer(slot.id(), slot.when(), &waker)?;
                }
            }
        }

        self.last_check = now;
        Ok(())
    }

    fn next_check(&self) -> Option<Instant> {
        let next_line = self.time_lines.iter().find_map(TimeLine::next_check);

        next_line.into_iter().chain(self.rest.next_check()).min()
    }

    fn update_timer(&mut self, id: super::TimerId, when: Instant, waker: &Waker) -> Result<()> {
        if when < self.last_check {
            return Err(Error::Time).attach("Time is in the past");
        }

        if let Some(first_line) = self.time_lines.first()
            && when < first_line.base
        {
            return self.rest.update_timer(id, when, waker);
        }

        if let Some(line) = self.time_lines.iter_mut().find(|line| line.in_range(when)) {
            match line.insert(id, when, waker) {
                Ok(true) => Ok(()),
                Ok(false) => self.rest.update_timer(id, when, waker),
                Err(err) => Err(err).change_context(Error::Time).attach("Insert timer"),
            }
        } else {
            self.rest.update_timer(id, when, waker)
        }
    }

    fn remove_timer(&mut self, id: super::TimerId, when: Instant) {
        self.time_lines
            .iter_mut()
            .find(|line| line.in_range(when))
            .iter_mut()
            .for_each(|line| line.remove_timer(id, when));

        self.rest.remove_timer(id, when);
    }

    fn is_empty(&self) -> bool {
        self.time_lines.iter().all(|line| line.is_empty()) && self.rest.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use crate::time::TimerId;
    use test_case::test_case;

    use super::*;

    #[test_case(&[], None; "empty")]
    #[test_case(&[6], Some(6); "only first time line")]
    #[test_case(&[16], Some(16); "only later time line")]
    #[test_case(&[40], Some(40); "only overflow")]
    #[test_case(&[6, 40], Some(6); "time line before overflow")]
    #[test_case(&[1, 6], Some(1); "overflow before time line")]
    fn next_check_returns_earliest_present_deadline(deadlines: &[u64], expected: Option<u64>) {
        let start = Instant::now();
        let mut wheel = TimeWheel::new(
            start,
            Duration::from_millis(10),
            Duration::from_millis(1),
            4,
            3,
            Some(Duration::from_millis(5)),
        )
        .expect("time wheel");

        for &ms in deadlines {
            wheel
                .update_timer(
                    TimerId::next(),
                    start + Duration::from_millis(ms),
                    Waker::noop(),
                )
                .expect("update timer");
        }

        assert_eq!(
            wheel.next_check(),
            expected.map(|ms| start + Duration::from_millis(ms))
        );
    }

    #[test_case(1, 1, 0, 0, 0)]
    #[test_case(2, 1, 0, 0, 0)]
    #[test_case(9, 1, 0, 0, 0)]
    #[test_case(10, 0, 1, 0, 0)]
    #[test_case(15, 0, 1, 0, 0)]
    #[test_case(19, 0, 1, 0, 0)]
    #[test_case(20, 0, 0, 1, 0)]
    #[test_case(25, 0, 0, 1, 0)]
    #[test_case(29, 0, 0, 1, 0)]
    #[test_case(30, 0, 0, 0, 1)]
    #[test_case(60, 0, 0, 0, 1)]
    fn test_insert(
        ms: u64,
        first_count: usize,
        second_count: usize,
        third_count: usize,
        rest_count: usize,
    ) {
        let now = Instant::now();

        let mut time_wheel = TimeWheel::new(
            now,
            Duration::from_millis(10),
            Duration::from_millis(1),
            4,
            3,
            None,
        )
        .expect("time wheel");

        let id = TimerId::next();
        let dummy_waker = Waker::noop();

        time_wheel
            .update_timer(id, now + Duration::from_millis(ms), dummy_waker)
            .expect("update timer");

        assert_eq!(time_wheel.time_lines[0].count(), first_count);
        assert_eq!(time_wheel.time_lines[1].count(), second_count);
        assert_eq!(time_wheel.time_lines[2].count(), third_count);
        assert_eq!(time_wheel.rest.0.len(), rest_count);
    }

    fn print_time_lines(time_wheel: &TimeWheel, start: Instant) {
        for line in time_wheel.time_lines.iter() {
            let mut buffer = "[ ".to_string();
            for s in line.slots.iter() {
                if let Some((slot, _)) = s {
                    buffer += &format!("{:<2} ", (slot.when() - start).as_millis());
                } else {
                    buffer += "-  ";
                }
            }
            buffer += "]";
            println!("{}", buffer);
        }

        {
            let mut buffer = String::new();
            for slot in time_wheel.rest.0.keys() {
                buffer += &format!("{:<2} ", (slot.when() - start).as_millis());
            }

            println!("[ {:<30}]", buffer);
        }

        println!();
    }

    #[test]
    fn test_rotation() {
        let start = Instant::now();

        let mut store = TimeWheel::new(
            start,
            Duration::from_millis(10),
            Duration::from_millis(1),
            1,
            3,
            None,
        )
        .expect("time wheel");

        let dummy_waker = Waker::noop();

        let times = [
            0, 2, 8, 10, 13, 15, 18, 19, 20, 25, 30, 35, 40, 45, 50, 55, 60, 65, 70,
        ];
        for ms in times {
            let when = start + Duration::from_millis(ms);

            store
                .update_timer(TimerId::next(), when, dummy_waker)
                .expect("update timer");
        }

        print_time_lines(&store, start);
        // [(0, 2, 8), (10, 13, 15, 18, 19), (20, 25), (30, 35, 40, 45, 50, 55, 60, 65, 70)]
        assert_eq!(store.time_lines[0].count(), 3);
        assert_eq!(store.time_lines[1].count(), 5);
        assert_eq!(store.time_lines[2].count(), 2);
        assert_eq!(store.rest.0.len(), 9);

        store
            .wake_ready(start + Duration::from_millis(5))
            .expect("wake ready");

        print_time_lines(&store, start);
        // [(8), (10, 13, 15, 18, 19), (20, 25), (30, 35, 40, 45, 50, 55, 60, 65, 70)]
        assert_eq!(store.time_lines[0].count(), 1);
        assert_eq!(store.time_lines[1].count(), 5);
        assert_eq!(store.time_lines[2].count(), 2);
        assert_eq!(store.rest.0.len(), 9);

        store
            .wake_ready(start + Duration::from_millis(10))
            .expect("wake ready");
        print_time_lines(&store, start);
        // [(13, 15, 18, 19), (20, 25), (30, 35), (40, 45, 50, 55, 60, 65, 70)]
        assert_eq!(store.time_lines[0].count(), 4);
        assert_eq!(store.time_lines[1].count(), 2);
        assert_eq!(store.time_lines[2].count(), 2);
        assert_eq!(store.rest.0.len(), 7);

        store
            .wake_ready(start + Duration::from_millis(15))
            .expect("wake ready");

        print_time_lines(&store, start);
        // [(18, 19), (20, 25), (30, 35), (40, 45, 50, 55, 60, 65, 70)]
        assert_eq!(store.time_lines[0].count(), 2);
        assert_eq!(store.time_lines[1].count(), 2);
        assert_eq!(store.time_lines[2].count(), 2);
        assert_eq!(store.rest.0.len(), 7);

        store
            .wake_ready(start + Duration::from_millis(19))
            .expect("wake ready");

        print_time_lines(&store, start);
        // [(20, 25), (30, 35), (40, 45), (50, 55, 60, 65, 70)]
        assert_eq!(store.time_lines[0].count(), 2);
        assert_eq!(store.time_lines[1].count(), 2);
        assert_eq!(store.time_lines[2].count(), 2);
        assert_eq!(store.rest.0.len(), 5);

        store
            .wake_ready(start + Duration::from_millis(34))
            .expect("wake ready");

        print_time_lines(&store, start);
        // [(35), (40, 45), (50, 55), (60, 65, 70)]
        assert_eq!(store.time_lines[0].count(), 1);
        assert_eq!(store.time_lines[1].count(), 2);
        assert_eq!(store.time_lines[2].count(), 2);
        assert_eq!(store.rest.0.len(), 3);

        store
            .wake_ready(start + Duration::from_millis(55))
            .expect("wake ready");

        print_time_lines(&store, start);
        // [(60, 65), (70), (), ()]
        assert_eq!(store.time_lines[0].count(), 2);
        assert_eq!(store.time_lines[1].count(), 1);
        assert_eq!(store.time_lines[2].count(), 0);
        assert_eq!(store.rest.0.len(), 0);

        store
            .wake_ready(start + Duration::from_millis(70))
            .expect("wake ready");

        print_time_lines(&store, start);
        // [(), (), (), ()]
        assert_eq!(store.time_lines[0].count(), 0);
        assert_eq!(store.time_lines[1].count(), 0);
        assert_eq!(store.time_lines[2].count(), 0);
        assert_eq!(store.rest.0.len(), 0);
    }

    #[test]
    fn test_insert_before_first() {
        let now = Instant::now();

        let mut store = TimeWheel::new(
            now,
            Duration::from_millis(10),
            Duration::from_millis(1),
            4,
            3,
            Some(Duration::from_millis(5)),
        )
        .expect("time wheel");

        let dummy_waker = Waker::noop();

        store
            .update_timer(TimerId::next(), now + Duration::from_millis(1), dummy_waker)
            .expect("update timer");

        store
            .update_timer(TimerId::next(), now + Duration::from_millis(6), dummy_waker)
            .expect("update timer");

        assert_eq!(store.time_lines[0].count(), 1);
        assert_eq!(store.time_lines[1].count(), 0);
        assert_eq!(store.time_lines[2].count(), 0);
        assert_eq!(store.rest.0.len(), 1);
    }

    #[test]
    fn test_insert_before_first_base() {
        let now = Instant::now();

        let mut store = TimeWheel::new(
            now,
            Duration::from_millis(10),
            Duration::from_millis(1),
            4,
            3,
            None,
        )
        .expect("time wheel");

        let id = TimerId::next();
        let dummy_waker = Waker::noop();

        let _ = store
            .update_timer(id, now - Duration::from_millis(3), dummy_waker)
            .expect_err("update timer");
    }

    #[test]
    fn update_existing_timer_does_not_duplicate_it() {
        let now = Instant::now();

        let mut store = TimeWheel::new(
            now,
            Duration::from_millis(10),
            Duration::from_millis(1),
            4,
            3,
            None,
        )
        .expect("time wheel");

        let id = TimerId::next();
        let when = now + Duration::from_millis(1);
        let dummy_waker = Waker::noop();

        for _ in 0..10 {
            store
                .update_timer(id, when, dummy_waker)
                .expect("update timer");
        }

        assert_eq!(store.time_lines[0].count(), 1);
        assert!(store.rest.is_empty());

        store.remove_timer(id, when);
        assert!(store.is_empty());
    }

    #[test]
    fn zero_time_lines() {
        let now = Instant::now();

        let mut store = TimeWheel::new(
            now,
            Duration::from_millis(10),
            Duration::from_millis(1),
            4,
            0,
            None,
        )
        .expect("time wheel");

        let dummy_waker = Waker::noop();

        assert_eq!(store.time_lines.len(), 0);

        for i in 0..100 {
            store
                .update_timer(TimerId::next(), now + Duration::from_millis(i), dummy_waker)
                .expect("update timer");
        }

        assert_eq!(store.rest.0.len(), 100);
    }
}
