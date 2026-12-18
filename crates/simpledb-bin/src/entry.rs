#[cfg(feature = "managed")]
include!("main.rs");
#[cfg(not(feature = "managed"))]
include!("native.rs");
