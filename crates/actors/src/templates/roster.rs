//! Non-empty immutable worker-role order shared by atomic rosters.

use core::num::{NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static NEXT_ROLE_PROVENANCE: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct RoleProvenance(NonZeroU64);

impl RoleProvenance {
    fn issue() -> Self {
        // Memory ordering: `Relaxed` RMW is sufficient because `RoleProvenance`
        // publishes no dependent shared state; it requires only global uniqueness
        // of each issued `NonZeroU64` provenance token across threads.
        let issued = NEXT_ROLE_PROVENANCE
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .unwrap_or_else(|_| panic!("role provenance counter exhausted"));
        let Some(provenance) = NonZeroU64::new(issued) else {
            panic!("role provenance counter wrapped to zero");
        };
        Self(provenance)
    }
}

pub(crate) struct RoleName<Role> {
    role: Arc<Role>,
    slot: usize,
    provenance: RoleProvenance,
}

impl<Role> RoleName<Role> {
    #[cfg(test)]
    pub(crate) fn new(role: Role) -> Self {
        Self::indexed(0, role)
    }

    pub(crate) fn indexed(slot: usize, role: Role) -> Self {
        Self {
            role: Arc::new(role),
            slot,
            provenance: RoleProvenance::issue(),
        }
    }

    pub(crate) const fn slot(&self) -> usize {
        self.slot
    }

    pub(crate) fn into_role(self) -> Arc<Role> {
        self.role
    }

    pub(crate) fn role(&self) -> &Role {
        self.role.as_ref()
    }

    /// Whether both names share one declared role.
    pub(crate) fn names_same_role(&self, other: &Self) -> bool {
        self.provenance == other.provenance
    }
}

impl<Role> Clone for RoleName<Role> {
    fn clone(&self) -> Self {
        Self {
            role: Arc::clone(&self.role),
            slot: self.slot,
            provenance: self.provenance,
        }
    }
}

/// A non-empty sequence of distinct application roles in semantic order.
#[derive(Debug, Eq, PartialEq)]
pub struct OrderedRoles<Role> {
    declared: Vec<Role>,
}

/// A repeated role and every role value retained by failed roster validation.
#[derive(Debug, Eq, PartialEq)]
pub struct DuplicateRole<Role> {
    /// Roles accepted before the repetition.
    pub declared: Vec<Role>,
    /// The repeated role.
    pub duplicate: Role,
    /// Roles not examined after the repetition.
    pub remaining: Vec<Role>,
}

impl<Role> OrderedRoles<Role>
where
    Role: Eq,
{
    /// Validate one required first role followed by any number of later roles.
    pub fn new(
        first: Role,
        remaining: impl IntoIterator<Item = Role>,
    ) -> Result<Self, DuplicateRole<Role>> {
        let mut declared = vec![first];
        let mut remaining = remaining.into_iter();
        loop {
            let role = match remaining.next() {
                Some(role) => role,
                None => return Ok(Self { declared }),
            };
            match declared.iter().position(|candidate| candidate == &role) {
                Some(_) => {
                    return Err(DuplicateRole {
                        declared,
                        duplicate: role,
                        remaining: remaining.collect(),
                    });
                }
                None => declared.push(role),
            }
        }
    }
}

impl OrderedRoles<usize> {
    /// Construct the roles `0..count` in ascending order.
    ///
    /// Consecutive integers are distinct, so this constructor cannot fail.
    #[must_use]
    pub fn consecutive(count: NonZeroUsize) -> Self {
        Self {
            declared: (0..count.get()).collect(),
        }
    }
}

impl<Role> OrderedRoles<Role> {
    /// Construct a single-role roster without fallible uniqueness validation.
    #[must_use]
    pub fn single(role: Role) -> Self {
        Self {
            declared: vec![role],
        }
    }

    pub(crate) fn into_roles(self) -> Vec<Role> {
        self.declared
    }
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroUsize;

    use super::{DuplicateRole, OrderedRoles, RoleName};

    #[test]
    fn consecutive_roles_equal_the_validated_ascending_roster() {
        for count in [1, 2, 3, 64] {
            let consecutive =
                OrderedRoles::consecutive(NonZeroUsize::new(count).expect("the count is positive"));
            assert_eq!(OrderedRoles::new(0, 1..count), Ok(consecutive));
        }
    }

    #[test]
    fn role_name_tracks_slot_and_provenance_independently_of_role_value() {
        let first = RoleName::indexed(3, "gateway");
        let cloned = first.clone();
        let distinct = RoleName::indexed(3, "gateway");

        assert_eq!(first.slot(), 3);
        assert_eq!(cloned.slot(), 3);
        assert_eq!(*first.role(), "gateway");
        assert!(first.names_same_role(&cloned));
        assert!(!first.names_same_role(&distinct));
        let distinct_role = distinct.into_role();
        assert_eq!(*distinct_role, "gateway");

        let single = OrderedRoles::single("solo");
        let single_roles = single.into_roles();
        assert_eq!(single_roles, vec!["solo"]);
        assert_eq!(
            OrderedRoles::new("a", ["b", "a", "c"]),
            Err(DuplicateRole {
                declared: vec!["a", "b"],
                duplicate: "a",
                remaining: vec!["c"],
            })
        );
    }
}
