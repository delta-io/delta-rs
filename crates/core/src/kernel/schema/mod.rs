use std::any::Any;

pub mod cast;
pub(crate) mod column_mapping;
pub mod partitions;
#[allow(clippy::module_inception)]
mod schema;

pub use cast::*;
pub use schema::*;

/// A trait for all kernel types that are used as part of data checking
pub trait DataCheck {
    /// The name of the specific check
    fn get_name(&self) -> &str;
    /// The SQL expression to use for the check
    fn get_expression(&self) -> &str;

    /// Upcast to [`Any`] so callers can downcast to the concrete check implementation.
    fn as_any(&self) -> &dyn Any;
}
