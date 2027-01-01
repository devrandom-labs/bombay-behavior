use std::hint::black_box;
use std::time::{Duration, Instant};

use behavior_actors::{Activate, StashRoute, StopOnShutdown};
use behavior_core::{Acted, Actions, MailAddr, Never, Step};

const ITERATIONS: usize = 250_000;
const SHORT_ITERATIONS: usize = 100_000;
const SAMPLES: usize = 5;

fn iterations(variable: &str, default: usize) -> usize {
    std::env::var(variable)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

struct Sink(u64);

#[behavior_core::behavior(addr = MailAddr, message = u64, sends = Vec<Never>, births = behavior_core::NoBirths, error = Never)]
impl Sink {
    fn receive(
        &mut self,
        _from: MailAddr,
        message: u64,
    ) -> Acted<MailAddr, Never, Vec<Never>, behavior_core::NoBirths, Never> {
        self.0 = self.0.wrapping_add(message);
        Ok(Actions::cont())
    }
}

fn main() {
    samples("base_transitions_per_s", measure_base);
    samples("stash_tps", measure_stash);
    samples("nested_tps", measure_nested);

    let end_delay_ms = iterations("BOMBAY_BENCH_END_DELAY_MS", 0);
    if end_delay_ms != 0 {
        std::thread::sleep(Duration::from_millis(u64::try_from(end_delay_ms).unwrap()));
    }
}

fn samples(name: &str, measure: fn() -> f64) {
    let count = iterations("BOMBAY_BENCH_SAMPLES", SAMPLES);
    assert!(count > 0, "a benchmark needs at least one sample");
    let mut rates: Vec<_> = (0..count).map(|_| measure()).collect();
    rates.sort_by(f64::total_cmp);
    println!("METRIC {name}_min={:.0}", rates[0]);
    println!("METRIC {name}_median={:.0}", rates[rates.len() / 2]);
    println!("METRIC {name}_max={:.0}", rates[rates.len() - 1]);
    println!("METRIC {name}_samples={count}");
}

fn measure_base() -> f64 {
    let iterations = iterations("BOMBAY_BENCH_ITERATIONS", ITERATIONS);
    let mut behavior = Sink(0).initialize().unwrap().behavior;
    let started = Instant::now();
    for index in 0..iterations {
        let message = u64::try_from(index).unwrap();
        let actions = behavior.receive(MailAddr(0), black_box(message)).unwrap();
        black_box((
            actions.sends.len(),
            actions.creates.len(),
            matches!(actions.become_, Step::Continue),
        ));
    }
    black_box(behavior.definition().0);
    rate(iterations, started.elapsed())
}

fn measure_stash() -> f64 {
    let iterations = iterations("BOMBAY_BENCH_SHORT_ITERATIONS", SHORT_ITERATIONS);
    let behavior = behavior_actors::UnlimitedStash::new(Sink(0), |_, _| StashRoute::Deliver);
    let mut behavior = behavior.initialize().unwrap().behavior;
    let started = Instant::now();
    for index in 0..iterations {
        let actions = behavior
            .receive(MailAddr(0), u64::try_from(index).unwrap())
            .unwrap();
        black_box((
            actions.sends.len(),
            actions.creates.len(),
            matches!(actions.become_, Step::Continue),
        ));
    }
    black_box(behavior.base().0);
    rate(iterations, started.elapsed())
}

fn measure_nested() -> f64 {
    let iterations = iterations("BOMBAY_BENCH_SHORT_ITERATIONS", SHORT_ITERATIONS);
    let due = Instant::now() + Duration::from_mins(1);
    let behavior = behavior_actors::Deadline::new(
        StopOnShutdown::new(behavior_actors::UnlimitedStash::new(Sink(0), |_, _| {
            StashRoute::Deliver
        })),
        Some(due),
        |_| Step::Continue,
    );
    let initialized = behavior.initialize().unwrap();
    let mut behavior = initialized.behavior;
    let started = Instant::now();
    for index in 0..iterations {
        let actions = behavior
            .receive(MailAddr(0), u64::try_from(index).unwrap())
            .unwrap();
        black_box((
            actions.sends,
            actions.creates.len(),
            matches!(actions.become_, Step::Continue),
        ));
    }
    black_box(behavior.base().0);
    rate(iterations, started.elapsed())
}

fn rate(iterations: usize, elapsed: Duration) -> f64 {
    assert!(iterations > 0, "a benchmark needs at least one iteration");
    f64::from(u32::try_from(iterations).unwrap()) / elapsed.as_secs_f64()
}
