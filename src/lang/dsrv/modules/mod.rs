//! Module collection, embedded libraries, and module-level definitions.
//!
//! Loading runs before expansion, but it builds each module's definition
//! tables with expansion's own rules, so it calls into `expand` through
//! these items only:
//!
//! - `expand::environment`, the vocabulary the tables are written in:
//!   `ExpansionBindings`, `FunctionDefinition`, `FunctionBody`,
//!   `LexicalContext`, `LexicalId` and `TypedConstant`;
//! - `expand::inline`: `inline_expression`, which inlines each def body
//!   once, when its table is built, and the functions that normalise the
//!   stream function calls in a module's text before then;
//! - `expand::stream_functions`: `build_entry`, `refuse_uses` and
//!   `StreamFunctionEntry`, which check each stream function once and store
//!   it for its callers;
//! - `expand::equation_where::lower`, which lowers the `where` clauses of a
//!   module's equations before its tables are built;
//! - `expand::constants::fold_constant`, which checks and folds each
//!   constant once;
//! - `expand::language`, which resolves and admits each file's settings.
//!
//! In the other direction, `expand` names one item of this module:
//! `ModuleBindings`, the finished table of what one module's text may call.

mod collect;
mod constants;
mod errors;
mod filesystem;
mod functions;
mod imports;
mod load;
mod namespaces;
mod registry;

use collect::ModuleRequestKind;
pub use collect::{ModuleCollector, ModuleSources};
pub use errors::{ImportError, ModuleError};
pub use filesystem::{
    ActivatedModule, LoadedSpecification, ModuleOrigin, collect_modules_from_file,
    load_specification_file,
};
pub(crate) use functions::ModuleBindings;
pub use imports::{Import, ImportItems, imports_of};
pub(crate) use load::load;
pub use registry::{EmbeddedLibrary, EmbeddedModule, LibraryRegistry};

use super::ast::imports::ModuleName;
pub use super::ast::imports::ModulePath;

/// A path as a diagnostic should print it.
pub fn show_path(path: &[ModuleName]) -> String {
    if path.is_empty() {
        return "the root module".to_owned();
    }
    path.iter()
        .map(ModuleName::as_str)
        .collect::<Vec<_>>()
        .join("::")
}

/// The file a module path names, relative to the root file's directory.
///
/// `a::b` is `a/b.dsrv`, so a module with submodules sits beside the
/// directory holding them.
pub fn module_file(path: &[ModuleName]) -> String {
    let mut file = path
        .iter()
        .map(ModuleName::as_str)
        .collect::<Vec<_>>()
        .join("/");
    file.push_str(".dsrv");
    file
}
