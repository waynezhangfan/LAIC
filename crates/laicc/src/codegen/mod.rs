//! Code generation dispatcher.

pub mod python;
pub mod rust;
pub mod typescript;

pub use python::generate_python;
pub use rust::generate_rust;
pub use typescript::generate_typescript;
