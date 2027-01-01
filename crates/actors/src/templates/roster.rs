//! Non-empty immutable worker-role order shared by atomic rosters.

use core::num::NonZeroUsize;
use std::sync::Arc;

pub(crate) struct RoleName<Role> {
    role: Arc<Role>,
    slot: usize,
}

impl<Role> RoleName<Role> {
    pub(crate) fn new(role: Role) -> Self {
        Self::indexed(0, role)
    }

    pub(crate) fn indexed(slot: usize, role: Role) -> Self {
        Self {
            role: Arc::new(role),
            slot,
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
        Arc::ptr_eq(&self.role, &other.role)
    }
}

impl<Role> Clone for RoleName<Role> {
    fn clone(&self) -> Self {
        Self {
            role: Arc::clone(&self.role),
            slot: self.slot,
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
    use super::OrderedRoles;
    use core::num::NonZeroUsize;

    #[test]
    fn consecutive_roles_equal_the_validated_ascending_roster() {
        for count in [1, 2, 3, 64] {
            let consecutive =
                OrderedRoles::consecutive(NonZeroUsize::new(count).expect("the count is positive"));
            assert_eq!(OrderedRoles::new(0, 1..count), Ok(consecutive));
        }
    }
}
