//! Every module's namespace, built in dependency order.
//!
//! A module's `SourceContext` is self-contained: the names it imports
//! are copied into it, so looking one up needs no graph and a node carries
//! one `Rc` as before. Imports are applied in tiers so that a local
//! declaration shadows a glob silently while an explicit clash is an error.

use std::collections::{BTreeMap, BTreeSet};

use ecow::{EcoString, EcoVec};

use crate::lang::dsrv::ast::AstShared as Rc;
use crate::lang::dsrv::ast::imports::TypePath;
use crate::lang::dsrv::modules::{Import, ImportItems, ModulePath, ModuleSources, show_path};
use crate::lang::dsrv::source::{
    AliasDeclaration, AliasKind, NewtypeInstance, SourceAlternative, SourceContext,
    SourceResolveError, SourceType, TypeName, substitute_source,
};
use crate::lang::dsrv::span::Span;
use crate::lang::dsrv::syntax::ParsedDeclaration;

use super::ModuleError;
use super::imports::{Imports, ModuleImports};
use crate::lang::dsrv::errors::{DsrvSourceError, ResolutionError};
#[cfg(test)]
use crate::lang::dsrv::expand::language::Dialect;
use crate::lang::dsrv::expand::language::{self, LanguageConfig};

/// One namespace per module, keyed by absolute path.
pub(crate) type ModuleGraph = BTreeMap<ModulePath, Rc<SourceContext>>;

/// Build every module's namespace, importers after the modules they import.
pub(crate) fn build(
    sources: &ModuleSources,
    order: &[ModulePath],
    settings: &BTreeMap<ModulePath, LanguageConfig>,
    imports: &Imports,
) -> Result<ModuleGraph, DsrvSourceError> {
    let mut graph: ModuleGraph = BTreeMap::new();
    for path in order {
        let config = settings
            .get(path)
            .expect("every module's settings were admitted");
        let context = build_module(path, sources, &graph, config, &imports[path])
            .map_err(|error| sources.contextualize(path, error))?;
        graph.insert(path.clone(), Rc::new(context));
    }
    Ok(graph)
}

#[cfg(test)]
fn build_for_test(
    sources: &ModuleSources,
    request: Option<Dialect>,
) -> Result<ModuleGraph, DsrvSourceError> {
    let settings = super::load::admit_sources(sources, request)?;
    let (order, imports) = dependency_order(sources)?;
    build(sources, &order, &settings, &imports)
}

/// Modules ordered so that each follows everything it imports.
///
/// A cycle is an error naming the path: alias-only modules would
/// sometimes admit a fixpoint, but the simpler rule is the agreed one.
pub(super) fn dependency_order(
    sources: &ModuleSources,
) -> Result<(Vec<ModulePath>, Imports), DsrvSourceError> {
    let mut order = Vec::new();
    let mut done: BTreeSet<ModulePath> = BTreeSet::new();
    let mut active: Vec<ModulePath> = Vec::new();
    let mut imports = Imports::new();
    for path in sources.paths() {
        visit(
            &path.to_vec(),
            sources,
            &mut order,
            &mut done,
            &mut active,
            &mut imports,
        )?;
    }
    Ok((order, imports))
}

fn visit(
    path: &ModulePath,
    sources: &ModuleSources,
    order: &mut Vec<ModulePath>,
    done: &mut BTreeSet<ModulePath>,
    active: &mut Vec<ModulePath>,
    imports: &mut Imports,
) -> Result<(), DsrvSourceError> {
    if done.contains(path) {
        return Ok(());
    }
    if let Some(start) = active.iter().position(|entry| entry == path) {
        let mut chain: Vec<String> = active[start..].iter().map(|p| show_path(p)).collect();
        chain.push(show_path(path));
        return Err(sources.contextualize(
            path,
            ModuleError::ModuleCycle {
                path: chain.join(" -> "),
            }
            .into(),
        ));
    }
    active.push(path.clone());
    let parsed = sources
        .get(path)
        .expect("every path in the graph was collected");
    // Resolve the whole file before visiting its dependencies, retaining
    // the previous import-error ordering.
    let resolved = ModuleImports::from_declarations(path, parsed.declarations())
        .map_err(|error| sources.contextualize(path, error.into()))?;
    for import in &resolved.items {
        // A module may import its own items, which is not a cycle: it is
        // how `use self::T::{Tag}` brings a local union's tags into scope.
        if import.module == *path {
            continue;
        }
        if !sources.contains(&import.module) {
            return Err(sources.contextualize(
                path,
                DsrvSourceError::from(ModuleError::UnknownModule {
                    path: show_path(&import.module),
                    importer: show_path(path),
                })
                .with_span(import.span),
            ));
        }
        visit(&import.module, sources, order, done, active, imports)?;
    }
    active.pop();
    done.insert(path.clone());
    imports.insert(path.clone(), resolved);
    order.push(path.clone());
    Ok(())
}

/// The items one import contributes, keyed as the importer will write them.
///
/// A resolved alias travels as its type; a generic alias travels as a declaration
/// whose body was resolved in the module that declared it.
fn contributed(
    import: &Import,
    graph: &ModuleGraph,
    sources: &ModuleSources,
) -> Result<BTreeMap<TypePath, AliasDeclaration>, DsrvSourceError> {
    let Some(exporter) = graph.get(&import.module) else {
        return Ok(BTreeMap::new());
    };
    let mut taken = BTreeMap::new();
    let mut add = |key: TypePath, under: TypePath| -> Result<(), DsrvSourceError> {
        // An internal name stays in the module that declared it.
        if exporter.is_internal(&key) {
            return Err(DsrvSourceError::from(ResolutionError::Inaccessible {
                name: format!("{}::{key}", show_path(&import.module)),
            })
            .with_span(import.span));
        }
        if let Some(ty) = exporter.get(&key) {
            taken.insert(
                under,
                AliasDeclaration {
                    name: key.name().clone(),
                    parameters: EcoVec::new(),
                    internal: false,
                    // A resolved newtype travels as its instance, which
                    // carries its brand.
                    kind: AliasKind::Structural,
                    ty: SourceType::from(ty.clone()),
                    span: import.span,
                },
            );
            return Ok(());
        }
        if let Some(generic_alias) = exporter.generic().get(&key) {
            // Copied body spans must belong to the receiving file.
            let mut active = vec![key.clone()];
            let body = resolve_generic_alias(
                &generic_alias.ty,
                &generic_alias.parameters,
                exporter,
                &mut active,
                import.span,
            )
            .map_err(|error| sources.contextualize(&import.module, error))?;
            taken.insert(
                under,
                AliasDeclaration {
                    name: key.name().clone(),
                    parameters: generic_alias.parameters.clone(),
                    internal: false,
                    // A generic newtype keeps the stem it was declared
                    // with, so every importer makes the same brands.
                    kind: generic_alias.kind.clone(),
                    ty: body,
                    span: import.span,
                },
            );
        }
        Ok(())
    };

    // Every name the exporter declares, resolved or generic.
    let exported = || -> Vec<TypePath> {
        exporter
            .aliases()
            .keys()
            .chain(exporter.generic().keys())
            .filter(|key| !key.is_qualified() && !exporter.is_internal(key))
            .cloned()
            .collect()
    };

    match &import.items {
        // `use a::b::*` — every item, under local names.
        ImportItems::All => {
            for key in exported() {
                add(key.clone(), key)?;
            }
        }
        // `use a::b` — every item, reachable as `b::X`.
        ImportItems::Module => {
            let Some(last) = import.module.last() else {
                return Ok(taken);
            };
            for key in exported() {
                let under = TypePath::new(EcoVec::from([last.clone()]), key.name().clone());
                add(key, under)?;
            }
        }
        // `use a::b::T` — one item.
        ImportItems::Type(name) => {
            let key = TypePath::local(name.clone());
            add(key.clone(), key)?;
        }
        // Constructors carry no type of their own; they are recorded
        // separately once the importing module's aliases are built.
        ImportItems::Constructor { .. } | ImportItems::Constructors(_) => {}
    }
    Ok(taken)
}

fn build_module(
    path: &ModulePath,
    sources: &ModuleSources,
    graph: &ModuleGraph,
    config: &LanguageConfig,
    imports: &ModuleImports,
) -> Result<SourceContext, DsrvSourceError> {
    let parsed = sources
        .get(path)
        .expect("every path in the graph was collected");
    let declarations = parsed.declarations();

    // Three tiers, merged by precedence: a local declaration shadows a glob
    // silently, and an explicit clash is an error.
    let mut glob: BTreeMap<TypePath, AliasDeclaration> = BTreeMap::new();
    let mut explicit: BTreeMap<TypePath, AliasDeclaration> = BTreeMap::new();
    for import in &imports.items {
        let into = match import.items {
            ImportItems::All => &mut glob,
            _ => &mut explicit,
        };
        for (key, declared) in contributed(import, graph, sources)? {
            if into.insert(key.clone(), declared).is_some()
                && !matches!(import.items, ImportItems::All)
            {
                return Err(
                    crate::lang::dsrv::source::SourceResolveError::DuplicateAlias {
                        name: key.name().clone(),
                        first_span: import.span,
                        span: import.span,
                    }
                    .into(),
                );
            }
        }
    }

    let mut builder = SourceContext::builder();
    let local: BTreeSet<TypePath> = declarations
        .iter()
        .filter_map(|declaration| match declaration {
            ParsedDeclaration::Alias(alias) => Some(TypePath::local(alias.name.clone())),
            _ => None,
        })
        .collect();
    for (key, declared) in glob {
        // A local declaration wins over a glob without complaint.
        if local.contains(&key) || explicit.contains_key(&key) {
            continue;
        }
        builder.insert_keyed(key, declared)?;
    }
    for (key, declared) in explicit {
        builder.insert_keyed(key, declared)?;
    }
    let module = path
        .iter()
        .map(|segment| segment.as_str())
        .collect::<Vec<_>>()
        .join("::");
    for declaration in declarations {
        if let ParsedDeclaration::Alias(alias) = declaration {
            language::check_alias(alias, &config)?;
            builder.insert_source(alias.clone().placed_in(&module))?;
        }
    }
    builder.language(config.clone());
    let context = builder.build()?;

    // Constructor imports are resolved last: a module may import its own
    // tags, whose union only exists once its aliases are built.
    let mut constructors: BTreeMap<EcoString, TypePath> = BTreeMap::new();
    for import in &imports.items {
        let (ty, wanted) = match &import.items {
            ImportItems::Constructor { ty, tag } => (ty, Some(tag)),
            ImportItems::Constructors(ty) => (ty, None),
            _ => continue,
        };
        let key = TypePath::local(ty.clone());
        // A module's own union is in the namespace just built; another
        // module's is in the graph.
        let found = if import.module == *path {
            context.get(&key)
        } else {
            graph.get(&import.module).and_then(|other| other.get(&key))
        };
        let Some(crate::core::StreamType::Union(union)) = found else {
            return Err(DsrvSourceError::from(ResolutionError::UnknownConstructor {
                tag: wanted.map_or_else(|| "*".to_owned(), ToString::to_string),
                ty: format!("{}::{ty}", show_path(&import.module)),
            })
            .with_span(import.span));
        };
        let tags: Vec<EcoString> = union
            .alternatives()
            .iter()
            .map(|alternative| alternative.tag().clone())
            .collect();
        match wanted {
            Some(tag) => {
                let tag_name = EcoString::from(tag.as_str());
                if !tags.contains(&tag_name) {
                    return Err(DsrvSourceError::from(ResolutionError::UnknownConstructor {
                        tag: tag.to_string(),
                        ty: format!("{}::{ty}", show_path(&import.module)),
                    })
                    .with_span(import.span));
                }
                constructors.insert(tag_name, key.clone());
            }
            None => {
                for tag in tags {
                    constructors.insert(tag, key.clone());
                }
            }
        }
    }
    Ok(context.with_constructors(constructors))
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::core::StreamType;
    use crate::lang::dsrv::ast::imports::ModuleName;
    use crate::lang::dsrv::modules::{ModuleCollector, module_file};
    use TypeName;
    use test_log::test;

    const HEADER: &str = "use experimental::{modules}\n";

    fn name(s: &str) -> ModuleName {
        ModuleName::new(s).expect("a lowercase name")
    }

    fn local(s: &str) -> TypePath {
        TypePath::local(TypeName::new(s).expect("a type name"))
    }

    fn qualified(module: &str, s: &str) -> TypePath {
        TypePath::new(
            EcoVec::from([name(module)]),
            TypeName::new(s).expect("a type name"),
        )
    }

    /// Collect a program from a table, then build every module's namespace.
    fn graph_of(root: &str, sources: &[(&str, &str)]) -> Result<ModuleGraph, DsrvSourceError> {
        let mut collector = ModuleCollector::new(root).expect("a parsable root");
        while let Some(path) = collector.next_request().map(<[ModuleName]>::to_vec) {
            let wanted = show_path(&path);
            let source = sources
                .iter()
                .find(|(name, _)| *name == wanted)
                .unwrap_or_else(|| panic!("no source for {wanted}"))
                .1;
            collector.supply(source).expect("a parsable module");
        }
        build_for_test(&collector.finish().expect("collected"), None)
    }

    fn root_of(graph: &ModuleGraph) -> &Rc<SourceContext> {
        graph.get(&ModulePath::new()).expect("a root namespace")
    }

    #[test]
    fn a_module_keeps_its_own_names_to_itself() {
        let graph = graph_of(
            &format!("{HEADER}mod store\nin x: Int\n"),
            &[("store", &format!("{HEADER}type Colour = Int\n"))],
        )
        .expect("built");
        assert!(
            root_of(&graph).get(&local("Colour")).is_none(),
            "the root did not import it",
        );
    }

    #[test]
    fn a_named_import_brings_one_type() {
        let graph = graph_of(
            &format!("{HEADER}mod store\nuse store::Colour\nin x: Int\n"),
            &[(
                "store",
                &format!("{HEADER}type Colour = Int\ntype Other = Str\n"),
            )],
        )
        .expect("built");
        assert_eq!(
            root_of(&graph).get(&local("Colour")),
            Some(&StreamType::Int)
        );
        assert!(root_of(&graph).get(&local("Other")).is_none());
    }

    #[test]
    fn a_glob_brings_every_type() {
        let graph = graph_of(
            &format!("{HEADER}mod store\nuse store::*\nin x: Int\n"),
            &[(
                "store",
                &format!("{HEADER}type Colour = Int\ntype Other = Str\n"),
            )],
        )
        .expect("built");
        assert_eq!(
            root_of(&graph).get(&local("Colour")),
            Some(&StreamType::Int)
        );
        assert_eq!(root_of(&graph).get(&local("Other")), Some(&StreamType::Str));
    }

    /// `use a` reaches its items as `a::X` rather than bringing them in bare.
    #[test]
    fn importing_a_module_qualifies_its_names() {
        let graph = graph_of(
            &format!("{HEADER}mod store\nuse store\nin x: Int\n"),
            &[("store", &format!("{HEADER}type Colour = Int\n"))],
        )
        .expect("built");
        assert_eq!(
            root_of(&graph).get(&qualified("store", "Colour")),
            Some(&StreamType::Int),
        );
        assert!(root_of(&graph).get(&local("Colour")).is_none());
    }

    /// A declaration in the file displaces a glob import without
    /// complaint.
    #[test]
    fn a_local_declaration_shadows_a_glob_silently() {
        let graph = graph_of(
            &format!("{HEADER}mod store\nuse store::*\ntype Colour = Str\nin x: Int\n"),
            &[("store", &format!("{HEADER}type Colour = Int\n"))],
        )
        .expect("built");
        assert_eq!(
            root_of(&graph).get(&local("Colour")),
            Some(&StreamType::Str)
        );
    }

    #[test]
    fn a_named_import_clashing_with_a_declaration_is_an_error() {
        let error = graph_of(
            &format!("{HEADER}mod store\nuse store::Colour\ntype Colour = Str\nin x: Int\n"),
            &[("store", &format!("{HEADER}type Colour = Int\n"))],
        )
        .expect_err("a clash");
        assert!(
            matches!(
                &error.kind,
                crate::lang::dsrv::errors::DsrvSourceErrorKind::Declaration(
                    crate::lang::dsrv::errors::DeclarationError::Alias(
                        crate::lang::dsrv::source::SourceResolveError::DuplicateAlias { .. }
                    )
                )
            ),
            "got {error:?}",
        );
    }

    #[test]
    fn a_module_may_import_from_another_module() {
        let graph = graph_of(
            &format!("{HEADER}mod a\nmod b\nin x: Int\n"),
            &[
                (
                    "a",
                    &format!("{HEADER}use b::Colour\ntype Twice = Colour\n"),
                ),
                ("b", &format!("{HEADER}type Colour = Int\n")),
            ],
        )
        .expect("built");
        let a = graph.get(&vec![name("a")]).expect("a namespace");
        assert_eq!(a.get(&local("Twice")), Some(&StreamType::Int));
    }

    #[test]
    fn modules_importing_each_other_are_refused() {
        let error = graph_of(
            &format!("{HEADER}mod a\nmod b\nin x: Int\n"),
            &[
                ("a", &format!("{HEADER}use b::Colour\ntype T = Int\n")),
                ("b", &format!("{HEADER}use a::T\ntype Colour = Int\n")),
            ],
        )
        .expect_err("a cycle");
        assert!(
            matches!(&error.kind, crate::lang::dsrv::errors::DsrvSourceErrorKind::Module(ModuleError::ModuleCycle { path }) if path.contains("->")),
            "got {error:?}",
        );
    }

    #[test]
    fn importing_a_module_that_was_never_declared_is_refused() {
        let error = graph_of(&format!("{HEADER}use absent::Colour\nin x: Int\n"), &[])
            .expect_err("unknown module");
        assert!(
            matches!(&error.kind, crate::lang::dsrv::errors::DsrvSourceErrorKind::Module(ModuleError::UnknownModule { path, .. }) if path == "absent"),
            "got {error:?}",
        );
    }

    const UNIONS: &str = "use experimental::{modules, tagged_unions}\n";

    fn tag(s: &str) -> EcoString {
        EcoString::from(s)
    }

    /// Importing a tag records the union it builds, so a bare
    /// constructor resolves where nothing else says which union it is.
    #[test]
    fn importing_a_tag_records_the_union_it_builds() {
        let graph = graph_of(
            &format!("{UNIONS}mod store\nuse store::Colour::Red\nin x: Int\n"),
            &[(
                "store",
                &format!("{UNIONS}type Colour = Union<Red: Int, Green>\n"),
            )],
        )
        .expect("built");
        assert_eq!(
            root_of(&graph).constructor_union(&tag("Red")),
            Some(&local("Colour")),
        );
        assert!(
            root_of(&graph).constructor_union(&tag("Green")).is_none(),
            "only the imported tag was recorded",
        );
    }

    #[test]
    fn a_tag_glob_records_every_constructor() {
        let graph = graph_of(
            &format!("{UNIONS}mod store\nuse store::Colour::*\nin x: Int\n"),
            &[(
                "store",
                &format!("{UNIONS}type Colour = Union<Red: Int, Green>\n"),
            )],
        )
        .expect("built");
        assert_eq!(
            root_of(&graph).constructor_union(&tag("Green")),
            Some(&local("Colour")),
        );
    }

    /// A module may import its own tags, which is why constructors are
    /// resolved after the module's aliases rather than alongside them.
    #[test]
    fn a_module_may_import_its_own_tags() {
        let graph = graph_of(
            &format!("{UNIONS}mod store\nin x: Int\n"),
            &[(
                "store",
                &format!(
                    "{UNIONS}type Colour = Union<Red: Int, Green>\nuse self::Colour::{{Red}}\n"
                ),
            )],
        )
        .expect("built");
        let store = graph.get(&vec![name("store")]).expect("a namespace");
        assert_eq!(store.constructor_union(&tag("Red")), Some(&local("Colour")));
    }

    #[test]
    fn importing_a_tag_that_is_not_an_alternative_is_refused() {
        let error = graph_of(
            &format!("{UNIONS}mod store\nuse store::Colour::Blue\nin x: Int\n"),
            &[(
                "store",
                &format!("{UNIONS}type Colour = Union<Red: Int, Green>\n"),
            )],
        )
        .expect_err("an unknown tag");
        assert!(
            matches!(&error.kind, crate::lang::dsrv::errors::DsrvSourceErrorKind::Resolution(ResolutionError::UnknownConstructor { tag, .. }) if tag == "Blue"),
            "got {error:?}",
        );
    }

    #[test]
    fn importing_a_tag_of_something_that_is_not_a_union_is_refused() {
        let error = graph_of(
            &format!("{UNIONS}mod store\nuse store::Colour::Red\nin x: Int\n"),
            &[("store", &format!("{UNIONS}type Colour = Int\n"))],
        )
        .expect_err("not a union");
        assert!(
            matches!(
                &error.kind,
                crate::lang::dsrv::errors::DsrvSourceErrorKind::Resolution(
                    ResolutionError::UnknownConstructor { .. }
                )
            ),
            "got {error:?}",
        );
    }

    const GENERIC: &str = "use experimental::{modules, generics}\n";

    /// The alias a use site of an imported generic alias resolves to, read back
    /// from the importing module's namespace.
    fn applied(root: &str, sources: &[(&str, &str)]) -> StreamType {
        let graph = graph_of(root, sources).expect("built");
        root_of(&graph)
            .get(&local("Used"))
            .expect("Used resolves")
            .clone()
    }

    #[test]
    fn a_generic_alias_can_be_imported_and_applied() {
        assert_eq!(
            applied(
                &format!(
                    "{GENERIC}mod store\nuse store::Boxed\ntype Used = Boxed<Int>\nin x: Int\n"
                ),
                &[("store", &format!("{GENERIC}type Boxed<A> = List<A>\n"))],
            ),
            StreamType::List(Box::new(StreamType::Int)),
        );
    }

    /// A name private to the exporter is resolved away, so the importer
    /// never needs it in scope.
    #[test]
    fn a_generic_aliases_private_names_are_resolved_before_it_travels() {
        let StreamType::Struct(fields, _) = applied(
            &format!("{GENERIC}mod store\nuse store::Boxed\ntype Used = Boxed<Str>\nin x: Int\n"),
            &[(
                "store",
                &format!("{GENERIC}type Helper = Int\ntype Boxed<A> = Struct<v: A, h: Helper>\n"),
            )],
        ) else {
            panic!("expected a struct");
        };
        assert_eq!(
            fields
                .iter()
                .find(|(name, _)| name == "h")
                .map(|(_, ty)| ty),
            Some(&StreamType::Int),
            "Helper was resolved away",
        );
    }

    /// The shape the journal library forces: a generic alias applying another
    /// generic alias to its own free parameters, which cannot be resolved to a
    /// structural type and so must be inlined.
    #[test]
    fn a_generic_alias_may_apply_another_to_its_own_parameters() {
        let StreamType::Struct(fields, _) = applied(
            &format!("{GENERIC}mod store\nuse store::Outer\ntype Used = Outer<Int>\nin x: Int\n"),
            &[(
                "store",
                &format!(
                    "{GENERIC}type Inner<B> = List<B>\ntype Outer<A> = Struct<got: Inner<A>>\n"
                ),
            )],
        ) else {
            panic!("expected a struct");
        };
        assert_eq!(
            fields
                .iter()
                .find(|(name, _)| name == "got")
                .map(|(_, ty)| ty),
            Some(&StreamType::List(Box::new(StreamType::Int))),
        );
    }

    #[test]
    fn a_glob_brings_generic_aliases_too() {
        assert_eq!(
            applied(
                &format!("{GENERIC}mod store\nuse store::*\ntype Used = Boxed<Int>\nin x: Int\n"),
                &[("store", &format!("{GENERIC}type Boxed<A> = List<A>\n"))],
            ),
            StreamType::List(Box::new(StreamType::Int)),
        );
    }

    #[test]
    fn a_module_import_qualifies_a_generic_alias_too() {
        let graph = graph_of(
            &format!("{GENERIC}mod store\nuse store\ntype Used = store::Boxed<Int>\nin x: Int\n"),
            &[("store", &format!("{GENERIC}type Boxed<A> = List<A>\n"))],
        )
        .expect("built");
        assert_eq!(
            root_of(&graph).get(&local("Used")),
            Some(&StreamType::List(Box::new(StreamType::Int))),
        );
    }

    /// An internal name is usable inside its module and invisible to
    /// every importer.
    #[test]
    fn an_internal_name_is_not_brought_in_by_a_glob() {
        let graph = graph_of(
            &format!("{HEADER}mod store\nuse store::*\nin x: Int\n"),
            &[(
                "store",
                &format!("{HEADER}internal type Hidden = Int\ntype Shown = Str\n"),
            )],
        )
        .expect("built");
        assert_eq!(root_of(&graph).get(&local("Shown")), Some(&StreamType::Str));
        assert!(root_of(&graph).get(&local("Hidden")).is_none());
    }

    #[test]
    fn naming_an_internal_type_in_an_import_is_refused() {
        let error = graph_of(
            &format!("{HEADER}mod store\nuse store::Hidden\nin x: Int\n"),
            &[("store", &format!("{HEADER}internal type Hidden = Int\n"))],
        )
        .expect_err("an internal import");
        assert!(
            matches!(&error.kind, crate::lang::dsrv::errors::DsrvSourceErrorKind::Resolution(ResolutionError::Inaccessible { name }) if name.contains("Hidden")),
            "got {error:?}",
        );
    }

    #[test]
    fn an_internal_name_is_still_usable_inside_its_own_module() {
        let graph = graph_of(
            &format!("{HEADER}mod store\nin x: Int\n"),
            &[(
                "store",
                &format!("{HEADER}internal type Hidden = Int\ntype Shown = Hidden\n"),
            )],
        )
        .expect("built");
        let store = graph.get(&vec![name("store")]).expect("a namespace");
        assert_eq!(store.get(&local("Shown")), Some(&StreamType::Int));
    }

    /// A generic alias is resolved rather than copied because an
    /// exported generic alias may rest on an internal name, which the importer
    /// must never need.
    #[test]
    fn an_exported_generic_alias_may_rest_on_an_internal_name() {
        let graph = graph_of(
            &format!("{GENERIC}mod store\nuse store::Boxed\ntype Used = Boxed<Str>\nin x: Int\n"),
            &[(
                "store",
                &format!(
                    "{GENERIC}internal type Hidden = Int\ntype Boxed<A> = Struct<v: A, h: Hidden>\n"
                ),
            )],
        )
        .expect("built");
        let StreamType::Struct(fields, _) = root_of(&graph).get(&local("Used")).expect("resolves")
        else {
            panic!("expected a struct");
        };
        assert_eq!(
            fields
                .iter()
                .find(|(name, _)| name == "h")
                .map(|(_, ty)| ty),
            Some(&StreamType::Int),
        );
        assert!(root_of(&graph).get(&local("Hidden")).is_none());
    }

    #[test]
    fn a_module_file_is_named_after_its_path() {
        assert_eq!(module_file(&[name("a"), name("b")]), "a/b.dsrv");
    }
}

/// A generic alias with every non-parameter name resolved in the module that
/// declared it, so it can be copied into another namespace.
///
/// A parameter stays free. An application of another of the exporter's
/// generic aliases are inlined, because it cannot be resolved to a structural type
/// while its arguments are free.
fn resolve_generic_alias(
    ty: &SourceType,
    parameters: &[TypeName],
    exporter: &SourceContext,
    active: &mut Vec<TypePath>,
    import_span: Span,
) -> Result<SourceType, DsrvSourceError> {
    use crate::lang::dsrv::source::SourceTypeKind as Kind;

    let recur = |ty: &SourceType, active: &mut Vec<TypePath>| {
        resolve_generic_alias(ty, parameters, exporter, active, import_span)
    };
    let kind = match &ty.kind {
        Kind::Named(path, arguments) if arguments.is_empty() => {
            // A parameter of this generic alias stays as written.
            if !path.is_qualified() && parameters.contains(path.name()) {
                Kind::Named(path.clone(), EcoVec::new())
            } else if let Some(resolved) = exporter.get(path) {
                return Ok(SourceType::from(resolved.clone()));
            } else {
                return Err(ResolutionError::UnknownExport {
                    name: path.to_string(),
                }
                .into());
            }
        }
        Kind::Named(path, arguments) => {
            // Applying one of the exporter's generic_aliases: inline it, since the
            // arguments may themselves be free parameters.
            let Some(declaration) = exporter.generic().get(path) else {
                return Err(ResolutionError::UnknownExport {
                    name: path.to_string(),
                }
                .into());
            };
            if let Some(start) = active.iter().position(|entry| entry == path) {
                let mut cycle = active[start..].to_vec();
                cycle.push(path.clone());
                return Err(SourceResolveError::AliasCycle {
                    path: cycle,
                    span: ty.span,
                }
                .into());
            }
            let arguments = arguments
                .iter()
                .map(|argument| recur(argument, active))
                .collect::<Result<Vec<_>, _>>()?;
            if declaration.parameters.len() != arguments.len() {
                return Err(ResolutionError::UnknownExport {
                    name: format!(
                        "{path} takes {} type arguments, given {}",
                        declaration.parameters.len(),
                        arguments.len()
                    ),
                }
                .into());
            }
            // A generic newtype is not inlined: its instance keeps its
            // identity, and resolves once the arguments are known.
            if let Some(stem) = declaration.kind.newtype_stem() {
                active.push(path.clone());
                let repr = resolve_generic_alias(
                    &declaration.ty,
                    &declaration.parameters,
                    exporter,
                    active,
                    import_span,
                )?;
                active.pop();
                return Ok(SourceType {
                    kind: Kind::NewtypeInstance(Box::new(NewtypeInstance {
                        stem: stem.clone(),
                        parameters: declaration.parameters.clone(),
                        arguments: arguments.into_iter().collect(),
                        repr,
                    })),
                    span: import_span,
                });
            }
            let bound: BTreeMap<&TypeName, &SourceType> = declaration
                .parameters
                .iter()
                .zip(arguments.iter())
                .collect();
            let inlined = substitute_source(&declaration.ty, &bound);
            active.push(path.clone());
            let resolved = recur(&inlined, active)?;
            active.pop();
            return Ok(resolved);
        }
        Kind::List(inner) => Kind::List(Box::new(recur(inner, active)?)),
        Kind::Map(inner) => Kind::Map(Box::new(recur(inner, active)?)),
        Kind::Expr(inner) => Kind::Expr(Box::new(recur(inner, active)?)),
        Kind::Tuple(types) => Kind::Tuple(
            types
                .iter()
                .map(|inner| recur(inner, active))
                .collect::<Result<_, _>>()?,
        ),
        Kind::Struct(fields, open) => Kind::Struct(
            fields
                .iter()
                .map(|(field, inner)| Ok((field.clone(), recur(inner, active)?)))
                .collect::<Result<_, DsrvSourceError>>()?,
            *open,
        ),
        Kind::Function(arguments, result) => Kind::Function(
            arguments
                .iter()
                .map(|inner| recur(inner, active))
                .collect::<Result<_, _>>()?,
            Box::new(recur(result, active)?),
        ),
        Kind::Union(alternatives) => Kind::Union(
            alternatives
                .iter()
                .map(|alternative| {
                    Ok(SourceAlternative {
                        tag: alternative.tag.clone(),
                        payload: alternative
                            .payload
                            .as_ref()
                            .map(|inner| recur(inner, active))
                            .transpose()?,
                        span: import_span,
                    })
                })
                .collect::<Result<_, DsrvSourceError>>()?,
        ),
        other => other.clone(),
    };
    Ok(SourceType {
        kind,
        span: import_span,
    })
}

#[cfg(test)]
mod function_tests {
    use super::*;

    use crate::lang::dsrv::ast::imports::ModuleName;
    use crate::lang::dsrv::modules::ModuleCollector;
    use crate::lang::dsrv::modules::functions::build_tables;
    use test_log::test;

    const F: &str = "use experimental::{modules, functions}\n";

    fn table_of(root: &str, sources: &[(&str, &str)]) -> Result<(), DsrvSourceError> {
        let mut collector = ModuleCollector::new(root).expect("a parsable root");
        while let Some(path) = collector.next_request().map(<[ModuleName]>::to_vec) {
            let wanted = show_path(&path);
            let source = sources
                .iter()
                .find(|(name, _)| *name == wanted)
                .unwrap_or_else(|| panic!("no source for {wanted}"))
                .1;
            collector.supply(source).expect("a parsable module");
        }
        let sources = collector.finish().expect("collected");
        let settings = super::super::load::admit_sources(&sources, None)?;
        let (order, imports) = dependency_order(&sources)?;
        let graph = build(&sources, &order, &settings, &imports)?;
        build_tables(&sources, &order, &graph, &imports, Default::default()).map(|_| ())
    }

    #[test]
    fn a_modules_defs_reach_the_table() {
        table_of(
            &format!("{F}mod store\nin x: Int\n"),
            &[("store", &format!("{F}def twice(n: Int) -> Int = n * 2\n"))],
        )
        .expect("built");
    }

    /// A def may call one from a module it imports, and the body stored for
    /// it is already inlined.
    #[test]
    fn a_def_may_call_an_imported_def() {
        table_of(
            &format!("{F}mod a\nmod b\nin x: Int\n"),
            &[
                (
                    "a",
                    &format!("{F}use b::*\ndef quad(n: Int) -> Int = twice(twice(n))\n"),
                ),
                ("b", &format!("{F}def twice(n: Int) -> Int = n * 2\n")),
            ],
        )
        .expect("built");
    }

    #[test]
    fn a_def_may_be_called_through_its_module() {
        table_of(
            &format!("{F}mod a\nmod b\nin x: Int\n"),
            &[
                (
                    "a",
                    &format!("{F}use b\ndef quad(n: Int) -> Int = b::twice(b::twice(n))\n"),
                ),
                ("b", &format!("{F}def twice(n: Int) -> Int = n * 2\n")),
            ],
        )
        .expect("built");
    }

    /// For functions, a glob skips an internal def silently, exactly as
    /// it skips an internal type. The call is left alone and fails later as
    /// an unknown name.
    #[test]
    fn a_glob_does_not_bring_an_internal_def() {
        table_of(
            &format!("{F}mod a\nmod b\nin x: Int\n"),
            &[
                ("a", &format!("{F}use b::*\ndef quad(n: Int) -> Int = n\n")),
                (
                    "b",
                    &format!("{F}internal def twice(n: Int) -> Int = n * 2\n"),
                ),
            ],
        )
        .expect("a glob simply skips it");
    }

    /// Naming it outright is the case that must be refused, and the message
    /// names the function.
    #[test]
    fn calling_an_internal_def_through_its_module_is_refused() {
        let error = table_of(
            &format!("{F}mod a\nmod b\nin x: Int\n"),
            &[
                (
                    "a",
                    &format!("{F}use b\ndef quad(n: Int) -> Int = b::twice(n)\n"),
                ),
                (
                    "b",
                    &format!("{F}internal def twice(n: Int) -> Int = n * 2\n"),
                ),
            ],
        )
        .expect_err("internal stays home");
        assert!(
            matches!(&error.kind, crate::lang::dsrv::errors::DsrvSourceErrorKind::Resolution(ResolutionError::UnknownFunction { name }) if name == "b::twice"),
            "got {error:?}",
        );
    }
    /// Settings requested for the application are the application's. A
    /// requested dialect reaches the root and not the embedded module, which
    /// would otherwise be read as Core and refused for declaring a type.
    #[test]
    fn requested_settings_do_not_reach_the_embedded_module() {
        const HEADER: &str =
            "use experimental::{modules, generics, tagged_unions}\nuse std::option::*\n";
        use crate::lang::dsrv::LanguageError;
        use crate::lang::dsrv::errors::DsrvSourceErrorKind;
        use crate::lang::dsrv::parser::parse_str_with;
        let root = format!("{HEADER}in x: Int\n");
        let sources = ModuleCollector::new(&root)
            .expect("parsed")
            .finish()
            .expect("collected");
        let request = Some(Dialect::Distributed);
        let graph = build_for_test(&sources, request).expect("built");
        assert_eq!(
            graph[&Vec::new()].language().dialect(),
            Dialect::Distributed
        );
        assert_eq!(
            graph[&vec![
                ModuleName::new("std").unwrap(),
                ModuleName::new("option").unwrap(),
            ]]
                .language()
                .dialect(),
            Dialect::Full
        );

        // A Core request refuses the root's experiments, not the library's alias.
        let core = Some(Dialect::Core);
        match parse_str_with(&root, core) {
            Err(crate::lang::dsrv::errors::DsrvSourceError {
                kind: DsrvSourceErrorKind::Language(LanguageError::ExperimentsInCore { span }),
                ..
            }) => {
                assert_eq!(&root[span.to_range()], HEADER.lines().next().unwrap());
            }
            other => panic!("expected the root's experiments to be refused, got {other:?}"),
        }
    }
}
