//! DSRV syntax, parsing, validation and type checking.

pub mod ast;
pub mod diagnostics;
mod elaborate;
pub mod errors;
pub(crate) mod expand;
pub mod inspection;
pub mod modules;
pub mod parser;
pub mod patterns;
mod pipeline;
pub(crate) mod runtime_expression;
pub mod source;
pub mod source_map;
pub mod span;
mod syntax;
pub mod type_checker;
pub mod validation;

#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod tests;

pub use elaborate::ElaboratedDsrvSpecification;
pub use errors::{DsrvSourceError, DsrvSourceErrorKind};
pub use expand::language::{
    CoreDsrvSpecification, Dialect, Feature, IfPolicy, LanguageConfig, LanguageError, MetaFeature,
};
pub use parser::check_core_source;
#[cfg(test)]
pub(crate) use pipeline::{reset_test_pipeline_counts, test_pipeline_counts};
