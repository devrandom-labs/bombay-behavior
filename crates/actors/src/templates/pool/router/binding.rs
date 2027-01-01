//! Binding capacity and generation-exact application evidence.

use core::hash::Hash;
use core::num::{NonZeroU64, NonZeroUsize};
use std::collections::HashMap;

use foldhash::fast::RandomState;
use hashlink::LruCache;

use crate::templates::capacity::{PositiveCapacity, ZeroCapacity};
use crate::templates::pool::PoolProvenance;
use crate::templates::roster::RoleName;

/// Policy applied when a submission for an unbound key arrives at a full binding table.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum KeyRetentionPolicy {
    /// Retain all bindings until explicitly unbound; reject new distinct keys
    /// with `KeyedAdmissionRejection::BindingCapacityExhausted`.
    #[default]
    RejectWhenFull,
    /// Evict the binding that has been idle longest to admit the new key.
    ///
    /// A binding is idle while its current generation has no queued or assigned
    /// job. If every retained binding has work, still reject with
    /// `KeyedAdmissionRejection::BindingCapacityExhausted`. A submission that is
    /// rejected for another reason evicts nothing.
    EvictIdleLru,
}

/// Positive maximum number of retained key bindings and eviction policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BindingCapacity {
    maximum: PositiveCapacity,
    retention: KeyRetentionPolicy,
}

impl BindingCapacity {
    /// Standard binding capacity (`1024`) with [`KeyRetentionPolicy::RejectWhenFull`].
    pub const DEFAULT: Self = Self::from_non_zero(NonZeroUsize::new(1024).unwrap());

    /// Validate the maximum number of retained bindings (defaulting to
    /// [`KeyRetentionPolicy::RejectWhenFull`]).
    ///
    /// # Errors
    ///
    /// Returns [`ZeroCapacity`] when `maximum` is zero.
    pub const fn new(maximum: usize) -> Result<Self, ZeroCapacity> {
        match PositiveCapacity::new(maximum) {
            Ok(maximum) => Ok(Self {
                maximum,
                retention: KeyRetentionPolicy::RejectWhenFull,
            }),
            Err(zero) => Err(zero),
        }
    }

    /// Construct a binding capacity directly from an already-validated positive count
    /// (defaulting to [`KeyRetentionPolicy::RejectWhenFull`]).
    #[must_use]
    pub const fn from_non_zero(maximum: NonZeroUsize) -> Self {
        Self {
            maximum: PositiveCapacity::from_non_zero(maximum),
            retention: KeyRetentionPolicy::RejectWhenFull,
        }
    }

    /// Select the retention/eviction policy applied when the binding table is full.
    #[must_use]
    pub const fn with_retention(mut self, retention: KeyRetentionPolicy) -> Self {
        self.retention = retention;
        self
    }

    /// Read the configured retention/eviction policy.
    #[must_use]
    pub const fn retention(self) -> KeyRetentionPolicy {
        self.retention
    }

    /// Return the validated positive maximum as [`NonZeroUsize`].
    #[must_use]
    pub const fn get(self) -> NonZeroUsize {
        self.maximum.non_zero()
    }

    /// Return the validated positive maximum.
    #[must_use]
    pub const fn maximum(self) -> usize {
        self.maximum.get()
    }
}

impl Default for BindingCapacity {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Opaque non-reused identity of one retained key binding.
///
/// Applications receive generations from pool outcomes and cannot mint them:
///
/// ```compile_fail,E0599
/// let _ = behavior_actors::pool::router::BindingGeneration::new(1);
/// ```
#[derive(Clone, Eq, PartialEq)]
pub struct BindingGeneration {
    ordinal: NonZeroU64,
    provenance: PoolProvenance,
}

impl BindingGeneration {
    const fn issued(ordinal: NonZeroU64, provenance: PoolProvenance) -> Self {
        Self {
            ordinal,
            provenance,
        }
    }

    /// Inspect the pool-local ordinal without gaining construction authority.
    #[must_use]
    pub const fn get(&self) -> u64 {
        self.ordinal.get()
    }
}

impl core::fmt::Debug for BindingGeneration {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_tuple("BindingGeneration")
            .field(&self.ordinal)
            .finish()
    }
}

/// Exact binding state expected by one rebalance or unbind command.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BindingExpectation {
    /// The key must have no retained binding.
    Absent,
    /// The key must retain this exact generation.
    Exact(BindingGeneration),
}

/// Non-authorizing role and generation evidence carried by accepted work.
///
/// The value intentionally contains no key. Cloning it cannot create a binding
/// or extend key retention.
pub struct BindingEvidence<Role> {
    generation: BindingGeneration,
    role: RoleName<Role>,
}

impl<Role> BindingEvidence<Role> {
    fn issued(generation: BindingGeneration, role: RoleName<Role>) -> Self {
        Self { generation, role }
    }

    /// Borrow the opaque generation accepted for this work.
    #[must_use]
    pub const fn generation(&self) -> &BindingGeneration {
        &self.generation
    }

    /// Borrow the immutable semantic role selected at admission.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.role.role()
    }
}

impl<Role> Clone for BindingEvidence<Role> {
    fn clone(&self) -> Self {
        Self {
            generation: self.generation.clone(),
            role: self.role.clone(),
        }
    }
}

impl<Role> core::fmt::Debug for BindingEvidence<Role>
where
    Role: core::fmt::Debug,
{
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("BindingEvidence")
            .field("generation", &self.generation)
            .field("role", self.role())
            .finish()
    }
}

/// Caller-authored correlation echoed by one binding-management reply.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct BindingRequestId(u64);

impl BindingRequestId {
    /// Name one rebalance or unbind command.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Inspect the caller-authored value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

struct GenerationSequence {
    next: Option<NonZeroU64>,
    provenance: PoolProvenance,
}

impl GenerationSequence {
    fn new() -> Self {
        Self {
            next: Some(NonZeroU64::MIN),
            provenance: PoolProvenance::issue(),
        }
    }

    fn issue(&mut self) -> Option<BindingGeneration> {
        let ordinal = self.next?;
        self.next = ordinal.checked_add(1);
        Some(BindingGeneration::issued(ordinal, self.provenance))
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum BindingReservationRejected<Key> {
    CapacityExhausted(Key),
    GenerationsExhausted(Key),
}

/// The jobs one generation has in the pool, queued or assigned.
struct Flight<Key> {
    key: Key,
    in_flight: NonZeroUsize,
}

/// Retained bindings and the work of every generation that still has some.
pub(super) struct BindingTable<Key, Role> {
    capacity: BindingCapacity,
    bound: HashMap<Key, BindingEvidence<Role>, RandomState>,
    /// A generation is present exactly while it has work in the pool. It can
    /// outlive its binding.
    flights: HashMap<NonZeroU64, Flight<Key>, RandomState>,
    /// The bound keys whose current generation has no work, idle longest first.
    idle: LruCache<Key, (), RandomState>,
    generations: GenerationSequence,
}

impl<Key, Role> BindingTable<Key, Role>
where
    Key: Clone + Eq + Hash,
{
    pub(super) fn new(capacity: BindingCapacity) -> Self {
        Self {
            capacity,
            bound: HashMap::default(),
            flights: HashMap::default(),
            idle: LruCache::with_hasher(usize::MAX, RandomState::default()),
            generations: GenerationSequence::new(),
        }
    }

    pub(super) fn binding(&self, key: &Key) -> Option<&BindingEvidence<Role>> {
        self.bound.get(key)
    }

    /// Look `key` up once for one submission or binding change.
    pub(super) fn entry(&mut self, key: Key) -> BindingEntry<'_, Key, Role> {
        match self.bound.get(&key).cloned() {
            Some(evidence) => BindingEntry::Retained(RetainedBinding {
                table: self,
                key,
                evidence,
            }),
            None => BindingEntry::Vacant(VacantBinding { table: self, key }),
        }
    }

    pub(super) fn remove(&mut self, key: &Key) -> Option<(Key, BindingEvidence<Role>)> {
        self.idle.remove(key);
        self.bound.remove_entry(key)
    }

    /// Remove every binding of `role`, in ascending generation order.
    pub(super) fn retire_role(&mut self, role: &Role) -> Vec<(Key, BindingEvidence<Role>)>
    where
        Role: Eq,
    {
        let retired = self
            .bound
            .extract_if(|_, evidence| evidence.role() == role)
            .collect::<Vec<_>>();
        for (key, _) in &retired {
            self.idle.remove(key);
        }
        Self::in_generation_order(retired)
    }

    /// Remove every binding, in ascending generation order.
    pub(super) fn drain(&mut self) -> Vec<(Key, BindingEvidence<Role>)> {
        self.idle.clear();
        Self::in_generation_order(self.bound.drain().collect())
    }

    fn in_generation_order(
        mut removed: Vec<(Key, BindingEvidence<Role>)>,
    ) -> Vec<(Key, BindingEvidence<Role>)> {
        removed.sort_unstable_by_key(|(_, evidence)| evidence.generation().ordinal);
        removed
    }

    /// Record that one job of `generation` left the pool.
    ///
    /// The binding becomes idle with its last job, unless its key was unbound
    /// or given another generation meanwhile.
    pub(super) fn release(&mut self, generation: &BindingGeneration) {
        let Some(flight) = self.flights.get_mut(&generation.ordinal) else {
            return;
        };
        if let Some(remaining) = flight
            .in_flight
            .get()
            .checked_sub(1)
            .and_then(NonZeroUsize::new)
        {
            flight.in_flight = remaining;
            return;
        }
        if let Some(Flight { key, .. }) = self.flights.remove(&generation.ordinal)
            && self
                .bound
                .get(&key)
                .is_some_and(|evidence| evidence.generation() == generation)
        {
            self.idle.insert(key, ());
        }
    }

    /// The flight count of `generation` with one more job, if representable.
    fn joined_flight(&self, generation: &BindingGeneration) -> Option<NonZeroUsize> {
        self.flights
            .get(&generation.ordinal)
            .map_or(Some(NonZeroUsize::MIN), |flight| {
                flight.in_flight.checked_add(1)
            })
    }

    fn record_flight(&mut self, key: Key, generation: &BindingGeneration, in_flight: NonZeroUsize) {
        self.idle.remove(&key);
        self.flights
            .insert(generation.ordinal, Flight { key, in_flight });
    }

    /// Bindings that can still be added before one has to be evicted.
    pub(super) fn vacancies(&self) -> Option<NonZeroUsize> {
        self.capacity
            .maximum()
            .checked_sub(self.bound.len())
            .and_then(NonZeroUsize::new)
    }
}

/// One key at the table: bound, or not bound yet.
pub(super) enum BindingEntry<'table, Key, Role> {
    Retained(RetainedBinding<'table, Key, Role>),
    Vacant(VacantBinding<'table, Key, Role>),
}

/// A bound key together with the table that binds it.
pub(super) struct RetainedBinding<'table, Key, Role> {
    table: &'table mut BindingTable<Key, Role>,
    key: Key,
    evidence: BindingEvidence<Role>,
}

impl<'table, Key, Role> RetainedBinding<'table, Key, Role>
where
    Key: Clone + Eq + Hash,
{
    pub(super) const fn slot(&self) -> usize {
        self.evidence.role.slot()
    }

    pub(super) fn role(&self) -> &Role {
        self.evidence.role()
    }

    pub(super) fn into_evidence(self) -> BindingEvidence<Role> {
        self.evidence
    }

    /// Give the key another role under a new generation, and return the prior
    /// and the current evidence. `None` changes nothing: no generation remains.
    ///
    /// No job carries the new generation yet, so the key becomes the most
    /// recently idle one. Jobs of the prior generation leave without affecting
    /// it.
    pub(super) fn rebind(
        self,
        role: RoleName<Role>,
    ) -> Option<(BindingEvidence<Role>, BindingEvidence<Role>)> {
        let Self {
            table,
            key,
            evidence: prior,
        } = self;
        let current = BindingEvidence::issued(table.generations.issue()?, role);
        table.idle.insert(key.clone(), ());
        table.bound.insert(key, current.clone());
        Some((prior, current))
    }

    /// Prove that this generation can count one more job. Returns the key if it
    /// cannot. Changes nothing.
    pub(super) fn reserve(self) -> Result<AdmissionBinding<'table, Key, Role>, Key> {
        let Self {
            table,
            key,
            evidence,
        } = self;
        match table.joined_flight(evidence.generation()) {
            Some(in_flight) => Ok(AdmissionBinding::Retained {
                table,
                key,
                evidence,
                in_flight,
            }),
            None => Err(key),
        }
    }
}

/// An unbound key together with the table that can bind it.
pub(super) struct VacantBinding<'table, Key, Role> {
    table: &'table mut BindingTable<Key, Role>,
    key: Key,
}

impl<'table, Key, Role> VacantBinding<'table, Key, Role>
where
    Key: Clone + Eq + Hash,
{
    pub(super) const fn key(&self) -> &Key {
        &self.key
    }

    pub(super) fn into_key(self) -> Key {
        self.key
    }

    /// Prove that a slot can be had for a submission: one is free, or the
    /// retention policy can evict an idle binding. Nothing is evicted before
    /// [`ReservedBinding::commit`].
    pub(super) fn reserve(
        self,
        role: RoleName<Role>,
    ) -> Result<ReservedBinding<'table, Key, Role>, BindingReservationRejected<Key>> {
        match (self.table.vacancies(), self.table.capacity.retention()) {
            (Some(_), _) => self.issue(role),
            (None, KeyRetentionPolicy::EvictIdleLru) if !self.table.idle.is_empty() => {
                self.issue(role)
            }
            (None, KeyRetentionPolicy::EvictIdleLru | KeyRetentionPolicy::RejectWhenFull) => {
                Err(BindingReservationRejected::CapacityExhausted(self.key))
            }
        }
    }

    /// Prove that a slot is free. A binding command never evicts another key.
    pub(super) fn reserve_free(
        self,
        role: RoleName<Role>,
    ) -> Result<ReservedBinding<'table, Key, Role>, BindingReservationRejected<Key>> {
        match self.table.vacancies() {
            Some(_) => self.issue(role),
            None => Err(BindingReservationRejected::CapacityExhausted(self.key)),
        }
    }

    fn issue(
        self,
        role: RoleName<Role>,
    ) -> Result<ReservedBinding<'table, Key, Role>, BindingReservationRejected<Key>> {
        let Self { table, key } = self;
        match table.generations.issue() {
            Some(generation) => Ok(ReservedBinding {
                table,
                key,
                evidence: BindingEvidence::issued(generation, role),
            }),
            None => Err(BindingReservationRejected::GenerationsExhausted(key)),
        }
    }
}

/// A slot that can be had, not yet taken.
///
/// It borrows the table until it commits, so the proof stays true. Dropping it
/// leaves every binding as it was; only its generation is never issued again.
#[must_use = "a reserved binding must commit or return its key"]
pub(super) struct ReservedBinding<'table, Key, Role> {
    table: &'table mut BindingTable<Key, Role>,
    key: Key,
    evidence: BindingEvidence<Role>,
}

/// The evidence of one committed binding, and the generation evicted for it.
#[must_use = "an eviction is reported to the pool's lifecycle route"]
pub(super) struct CommittedBinding<Role> {
    pub(super) evidence: BindingEvidence<Role>,
    pub(super) evicted: Option<BindingGeneration>,
}

impl<Key, Role> ReservedBinding<'_, Key, Role>
where
    Key: Clone + Eq + Hash,
{
    /// Take the slot, evicting the binding idle longest if the table is full.
    /// The new binding has no work and is itself idle.
    pub(super) fn commit(self) -> CommittedBinding<Role> {
        let Self {
            table,
            key,
            evidence,
        } = self;
        let evicted = match table.vacancies() {
            Some(_) => None,
            None => table
                .idle
                .remove_lru()
                .and_then(|(longest_idle, ())| table.bound.remove(&longest_idle))
                .map(|evicted| evicted.generation),
        };
        table.idle.insert(key.clone(), ());
        table.bound.insert(key, evidence.clone());
        CommittedBinding { evidence, evicted }
    }

    pub(super) fn reject(self) -> Key {
        self.key
    }
}

/// The binding of one submission that is not accepted yet.
#[must_use = "a submission's binding must commit or return its key"]
pub(super) enum AdmissionBinding<'table, Key, Role> {
    Retained {
        table: &'table mut BindingTable<Key, Role>,
        key: Key,
        evidence: BindingEvidence<Role>,
        in_flight: NonZeroUsize,
    },
    Reserved(ReservedBinding<'table, Key, Role>),
}

impl<Key, Role> AdmissionBinding<'_, Key, Role>
where
    Key: Clone + Eq + Hash,
{
    /// Admit the job: its generation has one more job in the pool.
    pub(super) fn commit(self) -> CommittedBinding<Role> {
        match self {
            Self::Retained {
                table,
                key,
                evidence,
                in_flight,
            } => {
                table.record_flight(key, evidence.generation(), in_flight);
                CommittedBinding {
                    evidence,
                    evicted: None,
                }
            }
            Self::Reserved(ReservedBinding {
                table,
                key,
                evidence,
            }) => {
                let committed = ReservedBinding {
                    table: &mut *table,
                    key: key.clone(),
                    evidence,
                }
                .commit();
                table.record_flight(key, committed.evidence.generation(), NonZeroUsize::MIN);
                committed
            }
        }
    }

    pub(super) fn reject(self) -> Key {
        match self {
            Self::Retained { key, .. } => key,
            Self::Reserved(binding) => binding.reject(),
        }
    }
}

#[cfg(test)]
mod tests {
    use core::num::{NonZeroU64, NonZeroUsize};
    use std::collections::BTreeMap;

    use proptest::prelude::*;

    use super::{
        AdmissionBinding, BindingCapacity, BindingEntry, BindingEvidence, BindingGeneration,
        BindingRequestId, BindingReservationRejected, BindingTable, CommittedBinding,
        GenerationSequence, KeyRetentionPolicy, ReservedBinding,
    };
    use crate::templates::capacity::ZeroCapacity;
    use crate::templates::pool::PoolProvenance;
    use crate::templates::roster::RoleName;

    #[derive(Clone, Debug, Eq, Hash, PartialEq)]
    struct Account(u8);

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum SearchRole {
        Primary,
        Replica,
    }

    fn bindings(maximum: usize) -> BindingTable<Account, SearchRole> {
        let capacity = BindingCapacity::new(maximum)
            .unwrap_or_else(|_| panic!("test binding capacity must be positive"));
        BindingTable::new(capacity)
    }

    fn evicting(maximum: usize) -> BindingTable<Account, SearchRole> {
        let capacity = BindingCapacity::new(maximum)
            .unwrap_or_else(|_| panic!("test binding capacity must be positive"))
            .with_retention(KeyRetentionPolicy::EvictIdleLru);
        BindingTable::new(capacity)
    }

    fn reserve(
        table: &mut BindingTable<Account, SearchRole>,
        account: Account,
        role: SearchRole,
    ) -> Result<ReservedBinding<'_, Account, SearchRole>, BindingReservationRejected<Account>> {
        match table.entry(account) {
            BindingEntry::Vacant(vacant) => vacant.reserve(RoleName::new(role)),
            BindingEntry::Retained(_) => panic!("the test key must not be bound"),
        }
    }

    fn commit(
        table: &mut BindingTable<Account, SearchRole>,
        account: Account,
        role: SearchRole,
    ) -> BindingEvidence<SearchRole> {
        reserve(table, account, role)
            .unwrap_or_else(|_| panic!("test binding reservation must succeed"))
            .commit()
            .evidence
    }

    /// Admit one job of `account`, or return the reason it was refused.
    fn admit(
        table: &mut BindingTable<Account, SearchRole>,
        account: Account,
        role: SearchRole,
    ) -> Result<CommittedBinding<SearchRole>, BindingReservationRejected<Account>> {
        match table.entry(account) {
            BindingEntry::Retained(retained) => Ok(retained
                .reserve()
                .unwrap_or_else(|_| panic!("test flights are few"))
                .commit()),
            BindingEntry::Vacant(vacant) => vacant
                .reserve(RoleName::new(role))
                .map(|reserved| AdmissionBinding::Reserved(reserved).commit()),
        }
    }

    fn admitted(
        table: &mut BindingTable<Account, SearchRole>,
        account: u8,
    ) -> CommittedBinding<SearchRole> {
        admit(table, Account(account), SearchRole::Primary)
            .unwrap_or_else(|_| panic!("the test submission must be admitted"))
    }

    /// Give a bound account another role. `None`: it is not bound, or no
    /// generation remains.
    fn rebind(
        table: &mut BindingTable<Account, SearchRole>,
        account: Account,
        role: SearchRole,
    ) -> Option<(BindingEvidence<SearchRole>, BindingEvidence<SearchRole>)> {
        match table.entry(account) {
            BindingEntry::Retained(retained) => retained.rebind(RoleName::new(role)),
            BindingEntry::Vacant(_) => None,
        }
    }

    fn first_generation() -> BindingGeneration {
        BindingGeneration {
            ordinal: NonZeroU64::MIN,
            provenance: PoolProvenance::issue(),
        }
    }

    #[test]
    fn independent_pools_cannot_share_a_numeric_generation() {
        let left = first_generation();
        let right = first_generation();

        assert_eq!(left.get(), right.get());
        assert_ne!(left, right);
    }

    #[test]
    fn evidence_clones_identity_without_owning_a_key() {
        let evidence = BindingEvidence {
            generation: first_generation(),
            role: RoleName::new(String::from("search")),
        };
        let cloned = evidence.clone();

        assert_eq!(evidence.generation(), cloned.generation());
        assert_eq!(evidence.role(), "search");
        assert_eq!(cloned.role(), "search");
        assert!(format!("{:?}", evidence.generation()).contains("BindingGeneration"));
        assert!(format!("{evidence:?}").contains("BindingEvidence"));
    }

    #[test]
    fn binding_capacity_defaults_and_getters_roundtrip_exact_counts_and_retention() {
        assert_eq!(BindingCapacity::new(0), Err(ZeroCapacity));
        assert_eq!(BindingCapacity::default(), BindingCapacity::DEFAULT);
        assert_eq!(BindingCapacity::DEFAULT.get().get(), 1024);
        assert_eq!(BindingCapacity::DEFAULT.maximum(), 1024);
        assert_eq!(
            BindingCapacity::DEFAULT.retention(),
            KeyRetentionPolicy::RejectWhenFull
        );

        let custom = BindingCapacity::from_non_zero(NonZeroUsize::new(16).expect("16 > 0"))
            .with_retention(KeyRetentionPolicy::EvictIdleLru);
        assert_eq!(custom.get().get(), 16);
        assert_eq!(custom.maximum(), 16);
        assert_eq!(custom.retention(), KeyRetentionPolicy::EvictIdleLru);

        assert_eq!(BindingRequestId::new(0).get(), 0);
        assert_eq!(BindingRequestId::new(42).get(), 42);
    }

    #[test]
    fn table_returns_rejected_keys_and_drains_in_generation_order() {
        let mut table = bindings(2);
        let second = commit(&mut table, Account(2), SearchRole::Replica);
        let first = commit(&mut table, Account(1), SearchRole::Primary);

        let found_first = table
            .binding(&Account(1))
            .unwrap_or_else(|| panic!("first binding must remain"));
        let found_second = table
            .binding(&Account(2))
            .unwrap_or_else(|| panic!("second binding must remain"));
        assert_eq!(found_first.generation(), first.generation());
        assert_eq!(found_first.role(), first.role());
        assert_eq!(found_second.generation(), second.generation());
        assert_eq!(found_second.role(), second.role());

        assert!(matches!(
            table.entry(Account(1)),
            BindingEntry::Retained(retained) if retained.role() == &SearchRole::Primary
        ));

        let full = reserve(&mut table, Account(3), SearchRole::Primary)
            .err()
            .unwrap_or_else(|| panic!("full table must reject the owned key"));
        assert!(matches!(
            full,
            BindingReservationRejected::CapacityExhausted(Account(3))
        ));

        let drained = table.drain();
        assert_eq!(
            drained
                .iter()
                .map(|(account, _)| account.0)
                .collect::<Vec<_>>(),
            vec![2, 1]
        );
    }

    #[test]
    fn rejected_admission_burns_its_generation_without_retaining_the_key() {
        let mut table = bindings(2);
        let rejected_key = reserve(&mut table, Account(1), SearchRole::Primary)
            .unwrap_or_else(|_| panic!("first reservation must succeed"))
            .reject();
        assert_eq!(rejected_key, Account(1));
        assert!(matches!(table.binding(&Account(1)), None));

        let evidence = commit(&mut table, Account(1), SearchRole::Primary);
        assert_eq!(evidence.generation().get(), 2);
    }

    #[test]
    fn generation_exhaustion_never_wraps_or_loses_the_key() {
        let maximum = NonZeroU64::new(u64::MAX)
            .unwrap_or_else(|| panic!("the maximum unsigned value is non-zero"));
        let mut sequence = GenerationSequence {
            next: Some(maximum),
            provenance: PoolProvenance::issue(),
        };
        let final_generation = sequence
            .issue()
            .unwrap_or_else(|| panic!("the last generation remains issuable"));
        assert_eq!(final_generation.get(), u64::MAX);
        let exhausted_generation = sequence.issue();
        assert!(matches!(exhausted_generation, None));

        let mut table = bindings(1);
        table.generations.next = None;
        let rejection = reserve(&mut table, Account(9), SearchRole::Primary)
            .err()
            .unwrap_or_else(|| panic!("exhaustion must reject the reservation"));
        assert!(matches!(
            rejection,
            BindingReservationRejected::GenerationsExhausted(Account(9))
        ));
    }

    #[test]
    fn role_retirement_and_unbind_return_complete_owned_bindings() {
        let mut table = bindings(3);
        commit(&mut table, Account(3), SearchRole::Primary);
        commit(&mut table, Account(1), SearchRole::Replica);
        commit(&mut table, Account(2), SearchRole::Primary);

        let retired = table.retire_role(&SearchRole::Primary);
        assert_eq!(
            retired
                .iter()
                .map(|(account, _)| account.0)
                .collect::<Vec<_>>(),
            vec![3, 2]
        );
        assert!(matches!(table.binding(&Account(2)), None));
        assert!(matches!(table.binding(&Account(3)), None));

        let (account, evidence) = table
            .remove(&Account(1))
            .unwrap_or_else(|| panic!("remaining binding must be removable"));
        assert_eq!(account, Account(1));
        assert_eq!(evidence.role(), &SearchRole::Replica);
        assert!(matches!(table.binding(&Account(1)), None));
    }

    #[test]
    fn role_change_commits_once_without_removing_the_binding() {
        let mut table = bindings(1);
        let original = commit(&mut table, Account(1), SearchRole::Primary);

        let (prior, current) = rebind(&mut table, Account(1), SearchRole::Replica)
            .unwrap_or_else(|| panic!("a fresh generation must remain"));

        assert_eq!(prior.generation(), original.generation());
        assert_eq!(prior.role(), &SearchRole::Primary);
        assert_eq!(current.generation().get(), 2);
        assert_eq!(current.role(), &SearchRole::Replica);
        let retained = table
            .binding(&Account(1))
            .unwrap_or_else(|| panic!("replacement cannot expose absence"));
        assert_eq!(retained.generation(), current.generation());
        assert_eq!(retained.role(), current.role());
    }

    #[test]
    fn exhausted_role_change_preserves_the_current_binding() {
        let mut table = bindings(1);
        let original = commit(&mut table, Account(1), SearchRole::Primary);
        table.generations.next = None;

        let replacement = rebind(&mut table, Account(1), SearchRole::Replica);
        assert!(matches!(replacement, None));

        let retained = table
            .binding(&Account(1))
            .unwrap_or_else(|| panic!("exhaustion cannot remove the binding"));
        assert_eq!(retained.generation(), original.generation());
        assert_eq!(retained.role(), &SearchRole::Primary);
    }

    #[test]
    fn eviction_is_refused_while_every_binding_has_work() {
        let mut table = evicting(2);
        let first = admitted(&mut table, 1).evidence;
        let second = admitted(&mut table, 2).evidence;

        let observed = admit(&mut table, Account(3), SearchRole::Primary)
            .map(|committed| committed.evidence.generation().get());
        assert_eq!(
            observed,
            Err(BindingReservationRejected::CapacityExhausted(Account(3)))
        );

        table.release(second.generation());
        let third = admitted(&mut table, 3);
        assert_eq!(third.evicted.as_ref(), Some(second.generation()));
        assert!(table.binding(&Account(2)).is_none());
        assert_eq!(
            table.binding(&Account(1)).map(BindingEvidence::generation),
            Some(first.generation())
        );
    }

    #[test]
    fn evicts_longest_idle_not_oldest_admitted() {
        let mut table = evicting(2);
        let admitted_first = admitted(&mut table, 1).evidence;
        let admitted_second = admitted(&mut table, 2).evidence;
        table.release(admitted_second.generation());
        table.release(admitted_first.generation());

        let evicted = admitted(&mut table, 3).evicted;

        assert_eq!(evicted.as_ref(), Some(admitted_second.generation()));
        assert!(table.binding(&Account(1)).is_some());
        assert!(table.binding(&Account(2)).is_none());
    }

    #[test]
    fn a_dropped_reservation_evicts_nothing() {
        let mut table = evicting(1);
        let idle = commit(&mut table, Account(1), SearchRole::Primary);

        let returned = reserve(&mut table, Account(2), SearchRole::Primary)
            .unwrap_or_else(|_| panic!("the idle binding can be evicted"))
            .reject();

        assert_eq!(returned, Account(2));
        assert_eq!(
            table.binding(&Account(1)).map(BindingEvidence::generation),
            Some(idle.generation())
        );
        assert!(table.idle.contains_key(&Account(1)));
    }

    #[test]
    fn a_binding_command_never_evicts() {
        let mut table = evicting(1);
        commit(&mut table, Account(1), SearchRole::Primary);

        let rejected = match table.entry(Account(2)) {
            BindingEntry::Vacant(vacant) => vacant
                .reserve_free(RoleName::new(SearchRole::Replica))
                .map(ReservedBinding::reject),
            BindingEntry::Retained(_) => panic!("the second key is not bound"),
        };

        assert_eq!(
            rejected,
            Err(BindingReservationRejected::CapacityExhausted(Account(2)))
        );
        assert!(table.binding(&Account(1)).is_some());
    }

    #[derive(Clone, Copy, Debug)]
    enum Step {
        Admit(u8, SearchRole),
        Release(usize),
        Rebalance(u8, SearchRole),
        Unbind(u8),
        RetireRole(SearchRole),
    }

    fn role() -> impl Strategy<Value = SearchRole> {
        prop_oneof![Just(SearchRole::Primary), Just(SearchRole::Replica)]
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => (0_u8..8, role()).prop_map(|(key, role)| Step::Admit(key, role)),
            4 => any::<usize>().prop_map(Step::Release),
            1 => (0_u8..8, role()).prop_map(|(key, role)| Step::Rebalance(key, role)),
            1 => (0_u8..8).prop_map(Step::Unbind),
            1 => role().prop_map(Step::RetireRole),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        /// The reference finds idle bindings as version 0.36 did: by scanning
        /// every job in the pool for the generation of each binding.
        #[test]
        fn prop_idle_set_equals_reference_scan(
            maximum in 1_usize..=4,
            steps in proptest::collection::vec(step(), 1..200),
        ) {
            let mut table = evicting(maximum);
            let mut bound = BTreeMap::<u8, (u64, SearchRole)>::new();
            let mut jobs = Vec::<BindingGeneration>::new();

            for step in steps {
                match step {
                    Step::Admit(key, role) => {
                        let idle = bound
                            .values()
                            .any(|(generation, _)| jobs.iter().all(|job| job.get() != *generation));
                        let admissible =
                            bound.contains_key(&key) || bound.len() < maximum || idle;
                        match admit(&mut table, Account(key), role) {
                            Ok(CommittedBinding { evidence, evicted }) => {
                                prop_assert!(admissible);
                                if let Some(evicted) = evicted {
                                    prop_assert!(jobs.iter().all(|job| job != &evicted));
                                    let before = bound.len();
                                    bound.retain(|_, (generation, _)| *generation != evicted.get());
                                    prop_assert_eq!(bound.len(), before - 1);
                                }
                                bound.insert(key, (evidence.generation().get(), *evidence.role()));
                                jobs.push(evidence.generation().clone());
                            }
                            Err(rejected) => {
                                prop_assert!(!admissible);
                                prop_assert_eq!(
                                    rejected,
                                    BindingReservationRejected::CapacityExhausted(Account(key))
                                );
                            }
                        }
                    }
                    Step::Release(index) => {
                        if !jobs.is_empty() {
                            let job = jobs.swap_remove(index % jobs.len());
                            table.release(&job);
                        }
                    }
                    Step::Rebalance(key, role) => {
                        let rebound =
                            rebind(&mut table, Account(key), role).map(|(_, current)| current);
                        prop_assert_eq!(rebound.is_some(), bound.contains_key(&key));
                        if let Some(current) = rebound {
                            bound.insert(key, (current.generation().get(), role));
                        }
                    }
                    Step::Unbind(key) => {
                        let removed = table.remove(&Account(key)).is_some();
                        let observed = bound.remove(&key).is_some();
                        prop_assert_eq!(removed, observed);
                    }
                    Step::RetireRole(role) => {
                        let retired = table
                            .retire_role(&role)
                            .iter()
                            .map(|(_, evidence)| evidence.generation().get())
                            .collect::<Vec<_>>();
                        let mut expected = bound
                            .extract_if(.., |_, (_, bound_role)| *bound_role == role)
                            .map(|(_, (generation, _))| generation)
                            .collect::<Vec<_>>();
                        expected.sort_unstable();
                        prop_assert_eq!(retired, expected);
                    }
                }

                let mut idle = table.idle.iter().map(|(key, ())| key.0).collect::<Vec<_>>();
                idle.sort_unstable();
                let scanned = bound
                    .iter()
                    .filter(|(_, (generation, _))| jobs.iter().all(|job| job.get() != *generation))
                    .map(|(key, _)| *key)
                    .collect::<Vec<_>>();
                prop_assert_eq!(idle, scanned);
                prop_assert_eq!(table.bound.len(), bound.len());
                prop_assert!(table.bound.len() <= maximum);
            }
        }
    }
}
