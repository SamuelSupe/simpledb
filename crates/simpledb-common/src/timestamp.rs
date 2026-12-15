use crate::Lsn;
use serde::{Deserialize, Serialize};
use std::fmt;
pub const TSO_LOGICAL_BITS: u32 = 18;
pub const TSO_LOGICAL_MASK: u64 = (1u64 << TSO_LOGICAL_BITS) - 1;
pub const TSO_MAX_LOGICAL: u32 = TSO_LOGICAL_MASK as u32;
pub const TSO_MAX_PHYSICAL_MS: u64 = u64::MAX >> TSO_LOGICAL_BITS;
/// 64-bit Hybrid Logical Timestamp: `(physical_ms << 18) | logical_18bit`.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct GlobalTs(pub u64);
macro_rules! def_ts {
    ($(pub const fn $n:ident($($p:tt)*) -> $r:ty { $e:expr })*) => {
        impl GlobalTs {
            pub const ZERO: Self = Self(0);
            pub const MAX: Self = Self(u64::MAX);
            $(pub const fn $n($($p)*) -> $r { $e })*
        }
        impl From<u64> for GlobalTs { fn from(v: u64) -> Self { Self(v) } }
        impl From<GlobalTs> for u64 { fn from(v: GlobalTs) -> Self { v.0 } }
        impl fmt::Display for GlobalTs {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{}:{}", self.physical_ms(), self.logical()) }
        }
    };
}
def_ts! {
    pub const fn compose(p: u64, l: u32) -> Self { Self(((if p > TSO_MAX_PHYSICAL_MS { TSO_MAX_PHYSICAL_MS } else { p }) << TSO_LOGICAL_BITS) | ((l as u64) & TSO_LOGICAL_MASK)) }
    pub const fn physical_ms(self) -> u64 { self.0 >> TSO_LOGICAL_BITS }
    pub const fn logical(self) -> u32 { (self.0 & TSO_LOGICAL_MASK) as u32 }
    pub const fn as_u64(self) -> u64 { self.0 }
    pub const fn from_lsn(lsn: Lsn) -> Self { Self(lsn) }
    pub const fn is_zero(self) -> bool { self.0 == 0 }
    pub const fn saturating_add_logical(self, d: u32) -> Self { Self(self.0.saturating_add(d as u64)) }
    pub const fn next(self) -> Self { Self(self.0.saturating_add(1)) }
}
