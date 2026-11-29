//! Local volume layout, durability, references and space accounting.
pub(crate) mod backend;
pub mod capacity;
pub(crate) mod durable;
pub(crate) mod file_io;
pub mod lifecycle;
pub mod rolling;
pub(crate) mod volume;

pub use volume::{Layer, Result, State, Volume, demo};
