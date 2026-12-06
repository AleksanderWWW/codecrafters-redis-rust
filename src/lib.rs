pub mod entry;
pub mod errors;
pub mod handlers;
pub mod log;
pub mod parser;
pub mod stream;
pub mod tx;

pub const AUTO_SENTINEL: u64 = u64::MAX;
pub const MAX_ID_SENTINEL: u64 = u64::MAX - 1;
