pub mod app_info;
pub mod entry;
pub mod errors;
pub mod handlers;
pub mod log;
pub mod parser;
pub mod stream;
pub mod tx;
pub mod tcp;

pub const AUTO_SENTINEL: u64 = u64::MAX;
pub const MAX_ID_SENTINEL: u64 = u64::MAX - 1;
pub const NON_EXISTENT_BEFORE_WATCH_SENTINER: u128 = u128::MAX;
