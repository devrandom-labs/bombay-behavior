//! Validated maximum for the directory’s retained service entries.

use core::num::NonZeroUsize;

use crate::templates::capacity::{PositiveCapacity, ZeroCapacity};

/// Positive maximum number of entries retained by a dynamic supervisor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EntryCapacity {
    maximum: PositiveCapacity,
}

impl EntryCapacity {
    /// Validate a dynamic-supervisor entry capacity.
    ///
    /// # Errors
    ///
    /// Returns [`ZeroCapacity`] when `maximum` is zero.
    pub const fn new(maximum: usize) -> Result<Self, ZeroCapacity> {
        match PositiveCapacity::new(maximum) {
            Ok(maximum) => Ok(Self { maximum }),
            Err(zero) => Err(zero),
        }
    }

    /// Construct an entry capacity directly from an already-validated positive count.
    #[must_use]
    pub const fn from_non_zero(maximum: NonZeroUsize) -> Self {
        Self {
            maximum: PositiveCapacity::from_non_zero(maximum),
        }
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

#[cfg(test)]
mod tests {
    use core::num::NonZeroUsize;

    use super::EntryCapacity;
    use crate::templates::capacity::ZeroCapacity;

    #[test]
    fn entry_capacity_validates_positive_counts_and_exposes_exact_getters() {
        assert_eq!(EntryCapacity::new(0), Err(ZeroCapacity));

        let checked = EntryCapacity::new(5).expect("positive entry capacity");
        assert_eq!(checked.get().get(), 5);
        assert_eq!(checked.maximum(), 5);

        let direct = EntryCapacity::from_non_zero(NonZeroUsize::new(9).expect("9 > 0"));
        assert_eq!(direct.get().get(), 9);
        assert_eq!(direct.maximum(), 9);
    }
}
