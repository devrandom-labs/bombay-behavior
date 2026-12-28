//! Customer custody retained by accepted keyed work.

use core::hash::Hash;

use super::BindingEvidence;
use super::binding::BindingTable;

/// The customer of one accepted job, counted in its binding's flight.
///
/// The reply route is obtained only by [`Self::release`], so no outcome can
/// reach the customer while the job still counts as work of its binding.
pub(super) struct KeyedCustomer<Role, Route> {
    binding: BindingEvidence<Role>,
    route: Route,
}

/// What the outcome of one job needs after the job left the pool.
pub(super) struct ReleasedCustomer<Role, Route> {
    pub(super) binding: BindingEvidence<Role>,
    pub(super) route: Route,
}

impl<Role, Route> KeyedCustomer<Role, Route> {
    pub(super) const fn new(binding: BindingEvidence<Role>, route: Route) -> Self {
        Self { binding, route }
    }

    /// Leave the pool: release this job from its binding's flight.
    pub(super) fn release<Key>(
        self,
        bindings: &mut BindingTable<Key, Role>,
    ) -> ReleasedCustomer<Role, Route>
    where
        Key: Clone + Eq + Hash,
    {
        let Self { binding, route } = self;
        bindings.release(binding.generation());
        ReleasedCustomer { binding, route }
    }
}
