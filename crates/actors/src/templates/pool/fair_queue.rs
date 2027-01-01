//! Bounded backlog served round-robin over flows in `O(1)`.
//!
//! With one job per turn this is the per-source round-robin of Nagle, "On
//! Packet Switches With Infinite Storage", RFC 970 (1985). Between two
//! dequeues of a continuously backlogged flow, every other backlogged flow is
//! dequeued at most once.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::time::Instant;

use foldhash::fast::RandomState;
use hashlink::LinkedHashMap;
use hashlink::linked_hash_map::Entry;

use super::assignment::AdmissionOrdinal;
use super::{BacklogCapacity, FlowId};

/// The two values of a job that decide its place and its stay in a queue.
pub(in crate::templates) trait QueuedWork {
    /// Immutable admission position.
    fn admission_ordinal(&self) -> AdmissionOrdinal;

    /// Instant from which the job may no longer be assigned, if any.
    fn expires_at(&self) -> Option<Instant>;
}

/// A job that left the queue together with the flow it must return to.
#[derive(Debug, Eq, PartialEq)]
pub(in crate::templates) struct Queued<Item> {
    pub(in crate::templates) flow: FlowId,
    pub(in crate::templates) item: Item,
}

/// The queue is at its capacity; the job is handed back.
#[derive(Debug, Eq, PartialEq)]
pub(in crate::templates) struct QueueFull<Item>(pub(in crate::templates) Item);

/// Backlog whose flows take turns and whose jobs stay in order within a flow.
///
/// Admission ordinals are issued in ascending order and never change, and each
/// flow is popped from its front (`VecDeque::pop_front`). A job that is put
/// back precedes every job of its flow that was admitted after it.
pub(in crate::templates) struct FairQueue<Item> {
    /// Backlogged flows in service order: the front flow is served next. A
    /// flow is present exactly while it holds at least one job.
    flows: LinkedHashMap<FlowId, VecDeque<Item>, RandomState>,
    /// Every queued job that can expire, earliest deadline first.
    deadlines: BTreeSet<(Instant, AdmissionOrdinal)>,
    /// Owning flow for each expiring job, populated only when `expires_at` is `Some`.
    deadline_flows: HashMap<AdmissionOrdinal, FlowId, RandomState>,
    len: usize,
    capacity: BacklogCapacity,
}

/// Whether a flow still holds waiting items after one removal.
enum FlowOccupancy {
    Remaining,
    Drained,
}

/// The place of one more job in a queue below its capacity.
#[must_use = "a vacancy admits one job when it is filled"]
pub(in crate::templates) struct Vacancy<'queue, Item>(&'queue mut FairQueue<Item>);

impl<Item: QueuedWork> Vacancy<'_, Item> {
    /// Admit the job behind every job of its flow.
    pub(in crate::templates) fn fill(self, queued: Queued<Item>) {
        self.0.append_back(queued);
    }
}

impl<Item: QueuedWork> FairQueue<Item> {
    pub(in crate::templates) fn new(capacity: BacklogCapacity) -> Self {
        Self {
            flows: LinkedHashMap::default(),
            deadlines: BTreeSet::new(),
            deadline_flows: HashMap::default(),
            len: 0,
            capacity,
        }
    }

    #[cfg(test)]
    pub(in crate::templates) const fn len(&self) -> usize {
        self.len
    }

    /// Jobs that [`Self::push`] still admits, or `None` when it admits none.
    pub(in crate::templates) fn room(&self) -> Option<NonZeroUsize> {
        self.capacity
            .maximum()
            .checked_sub(self.len)
            .and_then(NonZeroUsize::new)
    }

    /// Borrow the place of one more job, or `None` at capacity.
    pub(in crate::templates) fn vacancy(&mut self) -> Option<Vacancy<'_, Item>> {
        self.room().map(|_| Vacancy(self))
    }

    /// Admit `item` behind every job of its flow. A flow without a backlog
    /// joins the service order at the back.
    pub(in crate::templates) fn push(
        &mut self,
        flow: FlowId,
        item: Item,
    ) -> Result<(), QueueFull<Item>> {
        match self.vacancy() {
            Some(vacancy) => {
                vacancy.fill(Queued { flow, item });
                Ok(())
            }
            None => Err(QueueFull(item)),
        }
    }

    /// Take the oldest job of the front flow. That flow then moves to the
    /// back in `O(1)`, or leaves the service order if it has no job left.
    pub(in crate::templates) fn pop(&mut self) -> Option<Queued<Item>> {
        let (&flow, _) = self.flows.front()?;
        let (item, occupancy) = {
            let backlog = self.flows.get_mut(&flow)?;
            let item = backlog.pop_front()?;
            let occupancy = if backlog.is_empty() {
                FlowOccupancy::Drained
            } else {
                FlowOccupancy::Remaining
            };
            (item, occupancy)
        };
        match occupancy {
            FlowOccupancy::Drained => {
                self.flows.pop_front();
            }
            FlowOccupancy::Remaining => {
                self.flows.to_back(&flow);
            }
        }
        self.len = self.len.checked_sub(1).expect("popped job was counted");
        self.forget_deadline(&item);
        Some(Queued { flow, item })
    }

    /// Put back a job that [`Self::pop`] returned and no worker holds.
    ///
    /// It returns at its own admission position within its flow. A flow that
    /// left the service order rejoins at the back; the order of the other flows
    /// does not change. This is never refused, so the queue can exceed its
    /// capacity by at most the number of jobs whose assignment deliveries were
    /// in flight.
    pub(in crate::templates) fn requeue_front(&mut self, Queued { flow, item }: Queued<Item>) {
        let ordinal = item.admission_ordinal();
        self.record_deadline(flow, ordinal, &item);
        self.len = self.len.checked_add(1).expect("queue length fits usize");
        // `Entry::or_insert_with` would move a waiting flow to the back.
        let backlog = match self.flows.entry(flow) {
            Entry::Occupied(waiting) => waiting.into_mut(),
            Entry::Vacant(absent) => absent.insert(VecDeque::new()),
        };
        let index = backlog.partition_point(|existing| existing.admission_ordinal() < ordinal);
        backlog.insert(index, item);
    }

    /// The deadline that is reached first.
    pub(in crate::templates) fn next_deadline(&self) -> Option<Instant> {
        self.deadlines.first().map(|(deadline, _)| *deadline)
    }

    /// Remove every job whose deadline is at or before `now`, earliest first.
    pub(in crate::templates) fn expire(&mut self, now: Instant) -> Vec<Item> {
        let mut expired = Vec::new();
        while let Some(&(deadline, ordinal)) = self.deadlines.first() {
            if deadline > now {
                break;
            }
            self.deadlines.pop_first();
            let Some(flow) = self.deadline_flows.remove(&ordinal) else {
                continue;
            };
            let mut occupancy = FlowOccupancy::Remaining;
            if let Some(backlog) = self.flows.get_mut(&flow)
                && let Ok(index) =
                    backlog.binary_search_by_key(&ordinal, QueuedWork::admission_ordinal)
                && let Some(item) = if index == 0 {
                    backlog.pop_front()
                } else {
                    backlog.remove(index)
                }
            {
                self.len = self.len.checked_sub(1).expect("expired job was counted");
                if backlog.is_empty() {
                    occupancy = FlowOccupancy::Drained;
                }
                expired.push(item);
            }
            if matches!(occupancy, FlowOccupancy::Drained) {
                self.flows.remove(&flow);
            }
        }
        expired
    }

    #[cfg(test)]
    pub(in crate::templates) fn get(&self, ordinal: AdmissionOrdinal) -> Option<&Item> {
        self.flows.values().find_map(|backlog| {
            backlog
                .binary_search_by_key(&ordinal, QueuedWork::admission_ordinal)
                .ok()
                .map(|index| &backlog[index])
        })
    }

    /// Remove every queued job in ascending admission order.
    pub(in crate::templates) fn drain_in_admission_order(&mut self) -> Vec<Item> {
        self.deadlines.clear();
        self.deadline_flows.clear();
        let count = std::mem::replace(&mut self.len, 0);
        let mut items = Vec::with_capacity(count);
        for (_, backlog) in std::mem::take(&mut self.flows) {
            items.extend(backlog);
        }
        items.sort_unstable_by_key(QueuedWork::admission_ordinal);
        items
    }

    fn append_back(&mut self, Queued { flow, item }: Queued<Item>) {
        let ordinal = item.admission_ordinal();
        self.record_deadline(flow, ordinal, &item);
        self.len = self.len.checked_add(1).expect("queue length fits usize");
        // `Entry::or_insert_with` would move a waiting flow to the back.
        let backlog = match self.flows.entry(flow) {
            Entry::Occupied(waiting) => waiting.into_mut(),
            Entry::Vacant(absent) => absent.insert(VecDeque::new()),
        };
        backlog.push_back(item);
    }

    fn record_deadline(&mut self, flow: FlowId, ordinal: AdmissionOrdinal, item: &Item) {
        if let Some(deadline) = item.expires_at() {
            self.deadlines.insert((deadline, ordinal));
            self.deadline_flows.insert(ordinal, flow);
        }
    }

    fn forget_deadline(&mut self, item: &Item) {
        if let Some(deadline) = item.expires_at() {
            let ordinal = item.admission_ordinal();
            self.deadlines.remove(&(deadline, ordinal));
            self.deadline_flows.remove(&ordinal);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, VecDeque};
    use std::time::{Duration, Instant};

    use proptest::prelude::*;

    use super::*;
    use crate::templates::pool::assignment::AcceptedJobSequence;

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct Work {
        ordinal: AdmissionOrdinal,
        name: u64,
        expires_at: Option<Instant>,
    }

    impl QueuedWork for Work {
        fn admission_ordinal(&self) -> AdmissionOrdinal {
            self.ordinal
        }

        fn expires_at(&self) -> Option<Instant> {
            self.expires_at
        }
    }

    struct Arrivals(AcceptedJobSequence);

    impl Arrivals {
        fn new() -> Self {
            Self(AcceptedJobSequence::new())
        }

        /// The next arrival, named by its position from one.
        fn next(&mut self, expires_at: Option<Instant>) -> Work {
            let (job, ordinal) = self.0.issue().expect("test jobs are few");
            Work {
                ordinal,
                name: job.get(),
                expires_at,
            }
        }
    }

    fn queue(capacity: usize) -> FairQueue<Work> {
        FairQueue::new(BacklogCapacity::new(capacity))
    }

    const A: FlowId = FlowId::new(1);
    const B: FlowId = FlowId::new(2);
    const C: FlowId = FlowId::new(3);

    fn pop(queue: &mut FairQueue<Work>) -> Option<(FlowId, u64)> {
        queue.pop().map(|queued| (queued.flow, queued.item.name))
    }

    #[test]
    fn hot_flow_cannot_starve_cold_flow() {
        let mut queue = queue(usize::MAX);
        let mut arrivals = Arrivals::new();
        for _ in 0..1_000 {
            let observed = queue.push(A, arrivals.next(None));
            assert_eq!(observed, Ok(()));
        }
        let observed = queue.push(B, arrivals.next(None));
        assert_eq!(observed, Ok(()));
        let observed = pop(&mut queue);
        assert_eq!(observed, Some((A, 1)));
        let observed = pop(&mut queue);
        assert_eq!(observed, Some((B, 1_001)));
        let observed = pop(&mut queue);
        assert_eq!(observed, Some((A, 2)));
    }

    #[test]
    fn pop_moves_only_the_front_flow() {
        const FLOWS: u64 = 10_000;
        let mut queue = queue(usize::MAX);
        let mut arrivals = Arrivals::new();
        for _ in 0..2 {
            for flow in 0..FLOWS {
                let observed = queue.push(FlowId::new(flow), arrivals.next(None));
                assert_eq!(observed, Ok(()));
            }
        }
        let observed = pop(&mut queue);
        assert_eq!(observed, Some((FlowId::new(0), 1)));
        assert!(
            queue
                .flows
                .keys()
                .copied()
                .eq((1..FLOWS).chain([0]).map(FlowId::new))
        );
    }

    /// A flow that keeps submitting must not lose its turn by doing so.
    #[test]
    fn push_keeps_the_place_of_a_waiting_flow() {
        let mut queue = queue(8);
        let mut arrivals = Arrivals::new();
        for flow in [A, B, A] {
            let observed = queue.push(flow, arrivals.next(None));
            assert_eq!(observed, Ok(()));
        }
        let observed = pop(&mut queue);
        assert_eq!(observed, Some((A, 1)));
        let observed = pop(&mut queue);
        assert_eq!(observed, Some((B, 2)));
        let observed = pop(&mut queue);
        assert_eq!(observed, Some((A, 3)));
    }

    #[test]
    fn requeue_front_precedes_later_jobs_of_its_flow() {
        let mut queue = queue(3);
        let mut arrivals = Arrivals::new();
        for _ in 0..3 {
            let observed = queue.push(A, arrivals.next(None));
            assert_eq!(observed, Ok(()));
        }
        let first = queue.pop().expect("first queued job");
        let second = queue.pop().expect("second queued job");
        let first_ordinal = first.item.ordinal;
        assert_eq!((first.item.name, second.item.name), (1, 2));
        // Requeue out of pop order: 1 returns ahead of 3, then 2 inserts between 1 and 3.
        queue.requeue_front(first);
        queue.requeue_front(second);
        // An equal-ordinal retry precedes an existing entry at the same ordinal.
        queue.requeue_front(Queued {
            flow: A,
            item: Work {
                ordinal: first_ordinal,
                name: 99,
                expires_at: None,
            },
        });
        let observed = [
            pop(&mut queue),
            pop(&mut queue),
            pop(&mut queue),
            pop(&mut queue),
            pop(&mut queue),
        ];
        assert_eq!(
            observed,
            [
                Some((A, 99)),
                Some((A, 1)),
                Some((A, 2)),
                Some((A, 3)),
                None,
            ]
        );
    }

    #[test]
    fn requeue_does_not_move_other_flows() {
        let mut queue = queue(4);
        let mut arrivals = Arrivals::new();
        for flow in [A, B, C, C] {
            let observed = queue.push(flow, arrivals.next(None));
            assert_eq!(observed, Ok(()));
        }
        let refused = queue.pop().expect("flow A is served first");
        queue.requeue_front(refused);
        let observed = [pop(&mut queue), pop(&mut queue), pop(&mut queue)];
        assert_eq!(observed, [Some((B, 2)), Some((C, 3)), Some((A, 1))]);
    }

    #[test]
    fn full_queue_hands_the_job_back() {
        for capacity in [0_usize, 1] {
            let mut queue = queue(capacity);
            let mut arrivals = Arrivals::new();
            for _ in 0..capacity {
                let observed = queue.push(A, arrivals.next(None));
                assert_eq!(observed, Ok(()));
            }
            assert_eq!(queue.room(), None);
            let refused = arrivals.next(None);
            let rejected = queue.push(B, refused.clone());
            assert_eq!(rejected, Err(QueueFull(refused)));
            assert_eq!(queue.len(), capacity);
        }
        let mut queue = queue(usize::MAX);
        let mut arrivals = Arrivals::new();
        let next = arrivals.next(None);
        let observed = queue.push(A, next);
        assert_eq!(observed, Ok(()));
        assert_eq!(queue.room(), NonZeroUsize::new(usize::MAX - 1));
    }

    #[test]
    fn requeue_may_exceed_capacity_without_reopening_it() {
        let mut queue = queue(1);
        let mut arrivals = Arrivals::new();
        let observed = queue.push(A, arrivals.next(None));
        assert_eq!(observed, Ok(()));
        let assigned = queue.pop().expect("one job waits");
        let observed = queue.push(A, arrivals.next(None));
        assert_eq!(observed, Ok(()));
        queue.requeue_front(assigned);
        assert_eq!(queue.len(), 2);
        assert_eq!(queue.room(), None);
        let observed = pop(&mut queue);
        assert_eq!(observed, Some((A, 1)));
        assert_eq!(queue.room(), None);
    }

    #[test]
    fn drain_is_in_admission_order() {
        let mut queue = queue(6);
        let mut arrivals = Arrivals::new();
        for flow in [B, A, C, A, B, C] {
            let observed = queue.push(flow, arrivals.next(None));
            assert_eq!(observed, Ok(()));
        }
        let first = queue.pop().expect("flow B is served first");
        queue.requeue_front(first);
        let drained: Vec<_> = queue
            .drain_in_admission_order()
            .into_iter()
            .map(|work| work.name)
            .collect();
        assert_eq!(drained, [1, 2, 3, 4, 5, 6]);
        assert_eq!(queue.len(), 0);
        assert_eq!(queue.next_deadline(), None);
        let observed = pop(&mut queue);
        assert_eq!(observed, None);
    }

    #[test]
    fn expiry_follows_deadlines_and_includes_the_boundary() {
        let origin = Instant::now();
        let after = |millis| Some(origin + Duration::from_millis(millis));
        let mut queue = queue(4);
        let mut arrivals = Arrivals::new();
        for expires_at in [after(3), after(1), None, after(2)] {
            let observed = queue.push(A, arrivals.next(expires_at));
            assert_eq!(observed, Ok(()));
        }
        assert_eq!(queue.next_deadline(), after(1));
        let now = origin + Duration::from_millis(2);
        let first_expired = queue.expire(now - Duration::from_millis(1));
        assert_eq!(first_expired.len(), 1);
        let expired: Vec<_> = queue
            .expire(now)
            .into_iter()
            .map(|work| work.name)
            .collect();
        assert_eq!(expired, [4]);
        assert_eq!(queue.next_deadline(), after(3));
        let observed = pop(&mut queue);
        assert_eq!(observed, Some((A, 1)));
        assert_eq!(queue.next_deadline(), None);
        let observed = pop(&mut queue);
        assert_eq!(observed, Some((A, 3)));
    }

    #[derive(Clone, Copy, Debug)]
    enum Input {
        Push { flow: u64, deadline_ms: Option<u64> },
        Pop,
        Requeue,
        Expire(u64),
    }

    fn input(flows: u64) -> impl Strategy<Value = Input> {
        let deadline = prop_oneof![Just(None), (1_u64..=12).prop_map(Some)];
        prop_oneof![
            4 => (0..flows, deadline).prop_map(|(flow, deadline_ms)| Input::Push { flow, deadline_ms }),
            3 => Just(Input::Pop),
            1 => Just(Input::Requeue),
            1 => (0_u64..=13).prop_map(Input::Expire),
        ]
    }

    /// The service order as a plain list of flows with their job names.
    fn replay(flows: Vec<Input>, capacity: usize) -> Result<(), TestCaseError> {
        let origin = Instant::now();
        let mut queue = queue(capacity);
        let mut arrivals = Arrivals::new();
        let mut service: VecDeque<(FlowId, Vec<Work>)> = VecDeque::new();
        let mut assigned = Vec::new();
        for input in flows {
            match input {
                Input::Push { flow, deadline_ms } => {
                    let flow = FlowId::new(flow);
                    let expires_at = deadline_ms.map(|ms| origin + Duration::from_millis(ms));
                    let work = arrivals.next(expires_at);
                    let waiting: usize = service.iter().map(|(_, works)| works.len()).sum();
                    if waiting >= capacity {
                        let rejected = queue.push(flow, work.clone());
                        prop_assert_eq!(rejected, Err(QueueFull(work)));
                        continue;
                    }
                    let accepted = queue.push(flow, work.clone());
                    prop_assert_eq!(accepted, Ok(()));
                    match service.iter_mut().find(|(served, _)| *served == flow) {
                        Some((_, works)) => works.push(work),
                        None => service.push_back((flow, vec![work])),
                    }
                }
                Input::Pop => {
                    let expected = service.pop_front().map(|(flow, mut works)| {
                        let item = works.remove(0);
                        if !works.is_empty() {
                            service.push_back((flow, works));
                        }
                        Queued { flow, item }
                    });
                    let popped = queue.pop();
                    prop_assert_eq!(&popped, &expected);
                    assigned.extend(popped);
                }
                Input::Requeue => {
                    let Some(queued) = assigned.pop() else {
                        continue;
                    };
                    match service
                        .iter_mut()
                        .find(|(served, _)| *served == queued.flow)
                    {
                        Some((_, works)) => {
                            works.push(queued.item.clone());
                            works.sort_by_key(|work| work.name);
                        }
                        None => service.push_back((queued.flow, vec![queued.item.clone()])),
                    }
                    queue.requeue_front(queued);
                }
                Input::Expire(now_ms) => {
                    let cutoff = origin + Duration::from_millis(now_ms);
                    let mut expected: Vec<Work> = service
                        .iter()
                        .flat_map(|(_, works)| works.iter())
                        .filter(|work| work.expires_at.is_some_and(|deadline| deadline <= cutoff))
                        .cloned()
                        .collect();
                    expected.sort_by_key(|work| (work.expires_at, work.ordinal));
                    for (_, works) in &mut service {
                        works.retain(|work| {
                            !work.expires_at.is_some_and(|deadline| deadline <= cutoff)
                        });
                    }
                    service.retain(|(_, works)| !works.is_empty());
                    let actual = queue.expire(cutoff);
                    prop_assert_eq!(actual, expected);
                }
            }
            let waiting: usize = service.iter().map(|(_, works)| works.len()).sum();
            let earliest = service
                .iter()
                .flat_map(|(_, works)| works.iter().filter_map(|work| work.expires_at))
                .min();
            prop_assert_eq!(queue.len(), waiting);
            prop_assert_eq!(queue.next_deadline(), earliest);
            prop_assert_eq!(
                queue.flows.values().map(VecDeque::len).sum::<usize>(),
                waiting
            );
            prop_assert_eq!(queue.flows.len(), service.len());
        }
        Ok(())
    }

    proptest! {
        /// Service order, per-flow FIFO, put-back position, expiry, and length
        /// against a list model.
        #[test]
        fn per_flow_fifo_holds(
            inputs in proptest::collection::vec(input(4), 0..200),
            capacity in prop_oneof![0_usize..12, Just(usize::MAX)],
        ) {
            replay(inputs, capacity)?;
        }

        #[test]
        fn single_flow_is_fifo(
            inputs in proptest::collection::vec(prop_oneof![Just(true), Just(false)], 0..200),
        ) {
            let mut queue = queue(usize::MAX);
            let mut arrivals = Arrivals::new();
            let mut order = BTreeMap::new();
            for pushes in inputs {
                if pushes {
                    let work = arrivals.next(None);
                    order.insert(work.ordinal, work.name);
                    let accepted = queue.push(FlowId::SHARED, work);
                    prop_assert_eq!(accepted, Ok(()));
                } else {
                    let observed = pop(&mut queue).map(|(_, name)| name);
                    let expected = order.pop_first().map(|(_, name)| name);
                    prop_assert_eq!(observed, expected);
                }
            }
        }
    }
}
