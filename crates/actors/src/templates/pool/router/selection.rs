//! Selection of the role that serves an unbound key.

/// Chooses the role for a key when it is bound.
///
/// Every `Fn(&Key) -> Role` selects by its return value. A selector that needs
/// state implements this trait on a named type, so a pool that holds it can be
/// named too:
///
/// ```
/// struct Shards(u64);
///
/// impl behavior_actors::pool::router::SelectRole<u64, u64> for Shards {
///     fn select(&self, key: &u64) -> u64 {
///         key % self.0
///     }
/// }
///
/// let shards = Shards(4);
/// assert_eq!(behavior_actors::pool::router::SelectRole::select(&shards, &9), 1);
/// ```
pub trait SelectRole<Key, Role> {
    /// Choose the role of `key`. The pool asks once per binding, and rejects
    /// the submission if its roster does not declare the chosen role.
    fn select(&self, key: &Key) -> Role;
}

impl<Key, Role, Select> SelectRole<Key, Role> for Select
where
    Select: Fn(&Key) -> Role,
{
    fn select(&self, key: &Key) -> Role {
        self(key)
    }
}
