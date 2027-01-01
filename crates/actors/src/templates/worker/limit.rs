//! Capacity for unresolved worker startup authorizations.

use core::num::NonZeroUsize;

use crate::templates::capacity::{PositiveCapacity, ZeroCapacity};

/// Positive maximum for unresolved worker startup authorizations.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StartupLimit {
    maximum: PositiveCapacity,
}

impl StartupLimit {
    /// Select the maximum number of unresolved startup authorizations.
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

    /// Construct a startup limit directly from an already-validated positive count.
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

    use super::StartupLimit;
    use crate::templates::capacity::ZeroCapacity;

    #[test]
    fn startup_limit_validates_positive_counts_and_exposes_exact_getters() {
        assert_eq!(StartupLimit::new(0), Err(ZeroCapacity));

        let checked = StartupLimit::new(4).expect("positive startup limit");
        assert_eq!(checked.get().get(), 4);
        assert_eq!(checked.maximum(), 4);

        let direct = StartupLimit::from_non_zero(NonZeroUsize::new(7).expect("7 > 0"));
        assert_eq!(direct.get().get(), 7);
        assert_eq!(direct.maximum(), 7);
    }
}
