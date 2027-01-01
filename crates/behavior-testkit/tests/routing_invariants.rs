//! Adversarial sequence invariants for rate-limiting routing actors.

use core::num::NonZeroU32;
use core::time::Duration;
use std::collections::BTreeMap;
use std::time::Instant;

use behavior_actors::{
    Activate as _, RateLimiter, RateLimiterMessage, RateLimiterOutcome, RatePolicy,
};
use behavior_core::{MailAddr, Recipient};
use proptest::collection::vec;
use proptest::prelude::*;

struct RateTarget;
impl behavior_core::Protocol for RateTarget {
    type Addr = MailAddr;
    type Msg = u8;
}

struct RateReply;
impl behavior_core::Protocol for RateReply {
    type Addr = MailAddr;
    type Msg = RateLimiterOutcome<u8>;
}

type TestRate = RateLimiter<MailAddr, u8, u8, Recipient<RateTarget>, Recipient<RateReply>>;

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 384,
        max_shrink_iters: 100_000,
        ..ProptestConfig::default()
    })]

    #[test]
    fn rate_limiter_never_admits_more_than_a_window_replenishes(
        burst in 1_u32..6,
        turns in vec((0_u8..3, 0_u64..4_000, any::<u8>()), 1..120),
    ) {
        const PERIOD_MICROS: u64 = 1_000;
        let policy = RatePolicy::new(
            NonZeroU32::new(burst).unwrap(),
            Duration::from_micros(PERIOD_MICROS),
        ).unwrap();
        let mut actual = TestRate::new(policy).initialize().unwrap().behavior;
        let origin = Instant::now();
        let reply = Recipient::global(MailAddr(1));
        let target = Recipient::global(MailAddr(2));
        let mut elapsed = 0;
        let mut admitted: BTreeMap<u8, Vec<u64>> = BTreeMap::new();

        for (partition, advance, value) in turns {
            elapsed += advance;
            let actions = actual.receive(MailAddr(9), RateLimiterMessage::Acquire {
                partition,
                at: origin + Duration::from_micros(elapsed),
                value,
                to: target,
                reply_to: reply,
            }).unwrap();
            prop_assert_eq!(actions.sends.outcomes.len(), 1);
            match &actions.sends.outcomes[0].message {
                RateLimiterOutcome::Admitted => {
                    prop_assert_eq!(actions.sends.deliveries.len(), 1);
                    prop_assert_eq!(actions.sends.deliveries[0].message, value);
                    let instants = admitted.entry(partition).or_default();
                    instants.push(elapsed);
                    for (position, start) in instants.iter().enumerate() {
                        let inside = u64::try_from(instants.len() - position).unwrap();
                        prop_assert!(
                            inside <= u64::from(burst) + (elapsed - start) / PERIOD_MICROS
                        );
                    }
                }
                RateLimiterOutcome::Throttled { value: returned, retry_after } => {
                    prop_assert!(actions.sends.deliveries.is_empty());
                    prop_assert_eq!(*returned, value);
                    prop_assert!(*retry_after > Duration::ZERO);
                    prop_assert!(*retry_after <= Duration::from_micros(PERIOD_MICROS));
                }
                RateLimiterOutcome::PartitionsExhausted { .. } => {
                    prop_assert!(false, "three partitions fit the standard limit");
                }
            }
        }
    }
}
