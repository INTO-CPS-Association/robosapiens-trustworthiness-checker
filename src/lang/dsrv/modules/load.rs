//! Resolve collected modules: settings, namespaces and definition tables.

use std::collections::BTreeMap;

use crate::lang::dsrv::errors::DsrvSourceError;

use crate::lang::dsrv::{
    expand::language::{Dialect, LanguageConfig},
    modules::{ModulePath, ModuleSources},
    syntax::ParsedSpecification,
};

use crate::lang::dsrv::expand::environment::LexicalContext;

/// Resolve namespaces/settings and prepare owned definition tables.
pub(crate) fn load(
    sources: ModuleSources,
    requested_dialect: Option<Dialect>,
) -> Result<(ParsedSpecification, LexicalContext), DsrvSourceError> {
    use super::{ModulePath, constants, functions, namespaces};
    use crate::lang::dsrv::ast::AstShared;
    let settings = admit_sources(&sources, requested_dialect)?;
    let (order, imports) = namespaces::dependency_order(&sources)?;
    let namespaces = namespaces::build(&sources, &order, &settings, &imports)?;
    let root = ModulePath::new();
    let context = AstShared::clone(namespaces.get(&root).expect("the root has a namespace"));
    let constants = AstShared::new(constants::build_table(
        &sources,
        &order,
        &namespaces,
        &imports,
    )?);
    let functions = AstShared::new(functions::build_table(
        &sources,
        &order,
        &namespaces,
        &constants,
        &imports,
        context.language().dialect(),
    )?);
    let bindings = functions::ModuleBindings::new(functions, &root);
    let bindings = (!bindings.is_empty()).then(|| AstShared::new(bindings));
    Ok((sources.into_root(), LexicalContext { context, bindings }))
}

/// Resolve and admit every defining file before any dependency traversal.
pub(super) fn admit_sources(
    sources: &ModuleSources,
    requested_dialect: Option<Dialect>,
) -> Result<BTreeMap<ModulePath, LanguageConfig>, DsrvSourceError> {
    // Embedded libraries keep their own header; application requests apply
    // only to supplied modules.
    let mut settings = BTreeMap::new();
    for path in sources.paths() {
        let parsed = sources.get(path).expect("a collected path has source");
        let request = if sources.is_embedded(path) {
            None
        } else {
            requested_dialect
        };
        let language = admit_file(parsed, request)
            .map_err(|error| sources.contextualize(path, error.into()))?;
        settings.insert(path.to_vec(), language);
    }
    Ok(settings)
}

/// Check a single file using the same admission rules before expansion.
fn admit_file(
    parsed: &ParsedSpecification,
    requested_dialect: Option<Dialect>,
) -> Result<LanguageConfig, crate::lang::dsrv::expand::language::LanguageError> {
    use crate::lang::dsrv::expand::language;
    use contiguous_tree::TreeCursorExt;

    let language = language::resolve_language(parsed.declarations(), requested_dialect)?;
    language::check_declarations(parsed.declarations(), &language)?;
    for tree in parsed.roots() {
        for node in tree.as_ref().postorder() {
            language::check_parsed_node_experiments(node, &language)?;
        }
    }
    Ok(language)
}
