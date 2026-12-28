//! Bounded backlog served round-robin over flows.
//!
//! With one job per turn this is the per-source round-robin of Nagle, "On
//! Packet Switches With Infinite Storage", RFC 970 (1985). Between two
//! dequeues of a continuously backlogged flow, every other backlogged flow is
//! dequeued at most once.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::time::Instant;

use foldhash::fast::RandomState;
use hashlink::LinkedHashMap;
use hashlink::linked_hash_map::Entry;

use super::assignment::AdmissionOrdinal;
use super::{BacklogCapacity, FlowId};

/// The two facts of a job that decide its place and its stay in a queue.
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
/// flow is popped from its smallest ordinal. A job that is put back therefore
/// precedes every job of its flow that was admitted after it.
pub(in crate::templates) struct FairQueue<Item> {
    /// Backlogged flows in service order: the front flow is served next. A
    /// flow is present exactly while it holds at least one job.
    flows: LinkedHashMap<FlowId, BTreeMap<AdmissionOrdinal, Item>, RandomState>,
    /// The flow of every queued job, in admission order.
    positions: BTreeMap<AdmissionOrdinal, FlowId>,
    /// Every queued job that can expire, earliest deadline first.
    deadlines: BTreeSet<(Instant, AdmissionOrdinal)>,
    capacity: BacklogCapacity,
}

/// The place of one more job in a queue below its capacity.
#[must_use = "a vacancy admits one job when it is filled"]
pub(in crate::templates) struct Vacancy<'queue, Item>(&'queue mut FairQueue<Item>);

impl<Item: QueuedWork> Vacancy<'_, Item> {
    /// Admit the job behind every job of its flow.
    pub(in crate::templates) fn fill(self, queued: Queued<Item>) {
        self.0.insert(queued);
    }
}

impl<Item: QueuedWork> FairQueue<Item> {
    pub(in crate::templates) fn new(capacity: BacklogCapacity) -> Self {
        Self {
            flows: LinkedHashMap::default(),
            positions: BTreeMap::new(),
            deadlines: BTreeSet::new(),
            capacity,
        }
    }

    pub(in crate::templates) fn len(&self) -> usize {
        self.positions.len()
    }

    /// Jobs that [`Self::push`] still admits, or `None` when it admits none.
    pub(in crate::templates) fn room(&self) -> Option<NonZeroUsize> {
        self.capacity
            .maximum()
            .checked_sub(self.len())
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
    /// back, or leaves the service order if it has no job left.
    pub(in crate::templates) fn pop(&mut self) -> Option<Queued<Item>> {
        let (flow, mut backlog) = self.flows.pop_front()?;
        let (ordinal, item) = backlog.pop_first()?;
        if !backlog.is_empty() {
            self.flows.insert(flow, backlog);
        }
        self.forget(ordinal, &item);
        Some(Queued { flow, item })
    }

    /// Put back a job that [`Self::pop`] returned and no worker holds.
    ///
    /// It returns at its own admission position. A flow that left the service
    /// order rejoins at the back; the order of the other flows does not change.
    /// This is never refused, so the queue can exceed its capacity by at most
    /// the number of jobs that were with workers.
    pub(in crate::templates) fn requeue_front(&mut self, queued: Queued<Item>) {
        self.insert(queued);
    }

    /// Borrow one queued job.
    pub(in crate::templates) fn get(&self, ordinal: AdmissionOrdinal) -> Option<&Item> {
        self.flows.get(self.positions.get(&ordinal)?)?.get(&ordinal)
    }

    /// Remove one queued job.
    pub(in crate::templates) fn remove(
        &mut self,
        ordinal: AdmissionOrdinal,
    ) -> Option<Queued<Item>> {
        let flow = *self.positions.get(&ordinal)?;
        let backlog = self.flows.get_mut(&flow)?;
        let item = backlog.remove(&ordinal)?;
        if backlog.is_empty() {
            self.flows.remove(&flow);
        }
        self.forget(ordinal, &item);
        Some(Queued { flow, item })
    }

    /// The deadline that is reached first.
    pub(in crate::templates) fn next_deadline(&self) -> Option<Instant> {
        self.deadlines.first().map(|(deadline, _)| *deadline)
    }

    /// Remove every job whose deadline is at or before `now`, earliest first.
    pub(in crate::templates) fn expire(&mut self, now: Instant) -> Vec<Item> {
        let mut expired = Vec::new();
        while let Some((_, ordinal)) = self
            .deadlines
            .first()
            .copied()
            .filter(|(deadline, _)| *deadline <= now)
        {
            let Some(queued) = self.remove(ordinal) else {
                break;
            };
            expired.push(queued.item);
        }
        expired
    }

    /// Remove every queued job in ascending admission order.
    pub(in crate::templates) fn drain_in_admission_order(&mut self) -> Vec<Item> {
        let mut flows = std::mem::take(&mut self.flows);
        self.deadlines.clear();
        std::mem::take(&mut self.positions)
            .into_iter()
            .filter_map(|(ordinal, flow)| flows.get_mut(&flow)?.remove(&ordinal))
            .collect()
    }

    fn insert(&mut self, Queued { flow, item }: Queued<Item>) {
        let ordinal = item.admission_ordinal();
        self.positions.insert(ordinal, flow);
        if let Some(deadline) = item.expires_at() {
            self.deadlines.insert((deadline, ordinal));
        }
        // `Entry::or_insert_with` would move a waiting flow to the back.
        let backlog = match self.flows.entry(flow) {
            Entry::Occupied(waiting) => waiting.into_mut(),
            Entry::Vacant(absent) => absent.insert(BTreeMap::new()),
        };
        backlog.insert(ordinal, item);
    }

    fn forget(&mut self, ordinal: AdmissionOrdinal, item: &Item) {
        self.positions.remove(&ordinal);
        if let Some(deadline) = item.expires_at() {
            self.deadlines.remove(&(deadline, ordinal));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::templates::pool::assignment::AcceptedJobSequence;
    use proptest::prelude::*;
    use std::collections::VecDeque;
    use std::time::Duration;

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
        let mut queue = queue(2);
        let mut arrivals = Arrivals::new();
        let observed = queue.push(A, arrivals.next(None));
        assert_eq!(observed, Ok(()));
        let observed = queue.push(A, arrivals.next(None));
        assert_eq!(observed, Ok(()));
        let first = queue.pop().expect("the flow is backlogged");
        assert_eq!(first.item.name, 1);
        queue.requeue_front(first);
        let observed = pop(&mut queue);
        assert_eq!(observed, Some((A, 1)));
        let observed = pop(&mut queue);
        assert_eq!(observed, Some((A, 2)));
        let observed = pop(&mut queue);
        assert_eq!(observed, None);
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
            assert_eq!(queue.push(B, refused.clone()), Err(QueueFull(refused)));
            assert_eq!(queue.len(), capacity);
        }
        let mut queue = queue(usize::MAX);
        let observed = queue.push(A, Arrivals::new().next(None));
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
        assert_eq!(queue.expire(now - Duration::from_millis(1)).len(), 1);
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
        Push(u64),
        Pop,
        Requeue,
        Remove(usize),
    }

    fn input(flows: u64) -> impl Strategy<Value = Input> {
        prop_oneof![
            4 => (0..flows).prop_map(Input::Push),
            3 => Just(Input::Pop),
            1 => Just(Input::Requeue),
            1 => (0_usize..20).prop_map(Input::Remove),
        ]
    }

    /// The service order as a plain list of flows with their job names.
    fn replay(flows: Vec<Input>, capacity: usize) -> Result<(), TestCaseError> {
        let mut queue = queue(capacity);
        let mut arrivals = Arrivals::new();
        let mut service: VecDeque<(FlowId, Vec<Work>)> = VecDeque::new();
        let mut assigned = Vec::new();
        for input in flows {
            match input {
                Input::Push(flow) => {
                    let flow = FlowId::new(flow);
                    let work = arrivals.next(None);
                    let waiting: usize = service.iter().map(|(_, works)| works.len()).sum();
                    if waiting >= capacity {
                        prop_assert_eq!(queue.push(flow, work.clone()), Err(QueueFull(work)));
                        continue;
                    }
                    prop_assert_eq!(queue.push(flow, work.clone()), Ok(()));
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
                Input::Remove(position) => {
                    let mut waiting: Vec<_> = service
                        .iter()
                        .flat_map(|(_, works)| works.iter().cloned())
                        .collect();
                    waiting.sort_by_key(|work| work.name);
                    let Some(chosen) = waiting.get(position) else {
                        continue;
                    };
                    prop_assert_eq!(queue.get(chosen.ordinal), Some(chosen));
                    let removed = queue.remove(chosen.ordinal);
                    prop_assert_eq!(removed.as_ref().map(|queued| &queued.item), Some(chosen));
                    prop_assert_eq!(queue.get(chosen.ordinal), None);
                    for (_, works) in &mut service {
                        works.retain(|work| work != chosen);
                    }
                    service.retain(|(_, works)| !works.is_empty());
                }
            }
            let waiting: usize = service.iter().map(|(_, works)| works.len()).sum();
            prop_assert_eq!(queue.len(), waiting);
            prop_assert_eq!(
                queue.flows.values().map(BTreeMap::len).sum::<usize>(),
                waiting
            );
            prop_assert_eq!(queue.flows.len(), service.len());
        }
        Ok(())
    }

    proptest! {
        /// Service order, per-flow FIFO, put-back position and length against
        /// a list model.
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
                    prop_assert_eq!(queue.push(FlowId::SHARED, work), Ok(()));
                } else {
                    let observed = pop(&mut queue).map(|(_, name)| name);
                    prop_assert_eq!(observed, order.pop_first().map(|(_, name)| name));
                }
            }
        }
    }
}
