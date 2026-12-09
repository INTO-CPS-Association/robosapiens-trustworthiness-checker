//! Fold literal, arithmetic and container constants once at load time.
//!
//! Initializers are checked at their declared types before folding. Each use
//! retains that type, so a named constant never becomes a fresh literal.

use std::collections::BTreeMap;

use contiguous_tree::TreeCursorExt;

use crate::VarName;
use crate::core::StreamType;
use crate::lang::dsrv::ast::AstShared;
use crate::lang::dsrv::ast::imports::{ModuleName, ValuePath};
use crate::lang::dsrv::modules::{ModulePath, ModuleSources};
use crate::lang::dsrv::source::SourceContext;
use crate::lang::dsrv::source_map::{SourceId, SourceMap};
use crate::lang::dsrv::syntax::parsed::{ParsedExprKind, ParsedExprRef};
use crate::lang::dsrv::syntax::{ParsedDeclaration, ParsedSpecification};

use super::imports::{Imports, ModuleImports, ValueKey, VisibleNames};
use super::namespaces::ModuleGraph;
use crate::lang::dsrv::errors::ConstantError;
use crate::lang::dsrv::errors::DsrvSourceError;
use crate::lang::dsrv::expand::environment::{
    ExpansionBindings, FunctionDefinition, TypedConstant,
};
use crate::lang::dsrv::expand::language;

/// One constant, already folded.
#[derive(Debug)]
pub(crate) struct ConstEntry {
    /// Hidden from importers, usable inside its own module.
    pub(crate) internal: bool,
    pub(crate) value: TypedConstant,
}

/// Every constant of a program, by the module that declared it.
#[derive(Debug, Default)]
pub(crate) struct ConstantTable {
    entries: BTreeMap<ValueKey, ConstEntry>,
}

impl ConstantTable {
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Every constant a module exports, which is all but its internal ones.
    fn exported<'a>(
        &'a self,
        module: &'a [ModuleName],
    ) -> impl Iterator<Item = (&'a VarName, &'a ConstEntry)> {
        self.declared(module).filter(|(_, entry)| !entry.internal)
    }

    /// Every constant a module declared, the internal ones included: what
    /// that module's own text may name.
    fn declared<'a>(
        &'a self,
        module: &'a [ModuleName],
    ) -> impl Iterator<Item = (&'a VarName, &'a ConstEntry)> {
        self.entries
            .iter()
            .filter(move |((path, _), _)| path.as_slice() == module)
            .map(|((_, name), entry)| (name, entry))
    }
}

/// Build every module's constants, importers after what they import.
pub(crate) fn build_table(
    sources: &ModuleSources,
    order: &[ModulePath],
    graph: &ModuleGraph,
    imports: &Imports,
) -> Result<ConstantTable, DsrvSourceError> {
    let mut table = ConstantTable::default();
    for path in order {
        let parsed = sources
            .get(path)
            .expect("every path in the order was collected");
        let context = graph
            .get(path)
            .expect("every path in the order has a namespace");
        let source = parsed
            .source()
            .and_then(|source| sources.origins().file(source))
            .map(|file| file.label().to_string())
            .unwrap_or_else(|| crate::lang::dsrv::modules::show_path(path));
        add_module(
            &mut table,
            path,
            parsed,
            context,
            imports.get(path).expect("every ordered module has imports"),
            Some(sources.origins()),
            &source,
        )
        .map_err(|error| sources.contextualize(path, error))?;
    }
    Ok(table)
}

/// Add one module's constants to `table`, folding each against what the
/// module imported and against the module's own constants.
///
/// Every module this one imports must already be in `table`, which is what
/// the dependency order gives.
fn add_module(
    table: &mut ConstantTable,
    path: &ModulePath,
    parsed: &ParsedSpecification,
    context: &AstShared<SourceContext>,
    imports: &ModuleImports,
    origins: Option<&SourceMap>,
    source: &str,
) -> Result<(), DsrvSourceError> {
    let declarations = parsed.declarations();
    let held = parsed.roots();
    let trees: Vec<ParsedExprRef<'_>> = held.iter().map(|tree| tree.as_ref()).collect();

    let mut local = Vec::new();
    let mut root = 0usize;
    for declaration in declarations {
        match declaration {
            ParsedDeclaration::Const {
                name, ty, internal, ..
            } => {
                let typ = (|| -> Result<_, DsrvSourceError> {
                    language::check_type_experiments(ty, context.language())?;
                    Ok(context.resolve_type(ty)?)
                })()
                .map_err(|error| error.in_constant(name))?;
                local.push((name.clone(), root, *internal, typ));
                root += 1;
            }
            ParsedDeclaration::Def { .. }
            | ParsedDeclaration::Equation(..)
            | ParsedDeclaration::Output(_, _, Some(_), _)
            | ParsedDeclaration::Aux(_, _, Some(_), _) => root += 1,
            _ => {}
        }
    }
    if local.is_empty() {
        return Ok(());
    }

    // Folding uses the last sorted glob; retained lookup uses the first.
    // Pending local constants are resolved separately and take precedence.
    let mut scope = ConstScope {
        own: path.clone(),
        imported: VisibleNames::imported(imports, |module| {
            table.exported(module).map(|(name, _)| name)
        }),
        table,
        local: BTreeMap::new(),
    };

    // A constant may be written before or after the one it names, so the
    // bodies are folded by need rather than in declaration order.
    let folder = Folder {
        pending: local
            .iter()
            .map(|(name, index, _, typ)| (name.clone(), (*index, typ)))
            .collect(),
        trees: &trees,
        source: parsed.source(),
        context,
        origins,
        label: source,
    };
    let mut active = Vec::new();
    for (name, ..) in &local {
        folder
            .resolve_constant(name, &mut scope, &mut active)
            .map_err(|error| error.in_constant(name))?;
    }
    let folded = scope.local;
    for (name, _, internal, _) in local {
        let value = folded
            .get(&name)
            .expect("every local constant was folded")
            .clone();
        table
            .entries
            .insert((path.clone(), name), ConstEntry { internal, value });
    }
    Ok(())
}

/// The pending constants and typing namespace of one module.
struct Folder<'a, 'tree> {
    pending: BTreeMap<VarName, (usize, &'a StreamType)>,
    trees: &'a [ParsedExprRef<'tree>],
    source: Option<SourceId>,
    context: &'a AstShared<SourceContext>,
    origins: Option<&'a SourceMap>,
    label: &'a str,
}

impl Folder<'_, '_> {
    /// Fold one of this module's own constants, and whatever it names,
    /// first.
    fn resolve_constant(
        &self,
        name: &VarName,
        scope: &mut ConstScope<'_>,
        active: &mut Vec<VarName>,
    ) -> Result<(), DsrvSourceError> {
        if scope.local.contains_key(name) {
            return Ok(());
        }
        let Some((index, expected)) = self.pending.get(name) else {
            return Ok(());
        };
        if active.contains(name) {
            return Err(ConstantError::Recursive {
                name: name.name().to_string(),
            }
            .into());
        }
        active.push(name.clone());
        let body = self.trees[*index];
        crate::lang::dsrv::expand::constants::check_initializer(body)?;
        for node in body.postorder() {
            let named = match node.kind() {
                ParsedExprKind::Var(name) => Some(name),
                ParsedExprKind::ModuleItem(path) if path.module() == scope.own.as_slice() => {
                    Some(path.name())
                }
                _ => None,
            };
            if let Some(named) = named {
                self.resolve_constant(named, scope, active)
                    .map_err(|error| error.in_constant(named))?;
            }
        }
        let literal = crate::lang::dsrv::expand::constants::fold_constant(
            name,
            body,
            expected,
            scope,
            self.context,
            self.source,
            self.origins,
            self.label,
        )?;
        let value = TypedConstant {
            literal,
            typ: AstShared::new((*expected).clone()),
        };
        active.pop();
        scope.local.insert(name.clone(), value);
        Ok(())
    }
}

/// What a constant's body may name.
struct ConstScope<'a> {
    own: ModulePath,
    imported: VisibleNames,
    table: &'a ConstantTable,
    /// The names this module declared itself, which have been folded.
    local: BTreeMap<VarName, TypedConstant>,
}

impl ExpansionBindings for ConstScope<'_> {
    fn function(&self, _: &ValuePath) -> Option<FunctionDefinition<'_>> {
        None
    }

    fn constant(&self, path: &ValuePath) -> Option<&TypedConstant> {
        if path.module().is_empty()
            && let Some(value) = self.local.get(path.name())
        {
            return Some(value);
        }
        if !path.module().is_empty() && path.module() == self.own.as_slice() {
            return self.local.get(path.name());
        }
        self.imported
            .key(path)
            .and_then(|key| self.table.entries.get(key))
            .map(|entry| &entry.value)
    }
}

/// The constants one module may name, in a form that can be stored.
#[derive(Clone, Debug, Default)]
pub(crate) struct Constants {
    table: AstShared<ConstantTable>,
    own: ModulePath,
    visible: VisibleNames,
}

impl Constants {
    pub(crate) fn new(
        table: AstShared<ConstantTable>,
        path: &ModulePath,
        imports: &ModuleImports,
    ) -> Self {
        let mut visible = VisibleNames::imported_first(imports, |module| {
            table.exported(module).map(|(name, _)| name)
        });
        for (name, _) in table.declared(path) {
            visible.insert(path, name, true);
        }
        Self {
            table,
            own: path.clone(),
            visible,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.table.is_empty()
    }

    /// What this module may name, written into a node's identity.
    pub(crate) fn describe(&self, out: &mut String) {
        use std::fmt::Write as _;
        if self.is_empty() {
            return;
        }
        // Keep the established local-first order, even when an imported
        // module sorts before the module whose environment this describes.
        for (name, entry) in self.table.declared(&self.own) {
            let _ = write!(out, "{}={:?};", name.name(), entry.value);
        }
        for key @ (module, name) in &self.visible.qualified {
            if *module != self.own {
                let value = &self.table.entries[key].value;
                let _ = write!(
                    out,
                    "{}::{}={value:?};",
                    crate::lang::dsrv::modules::show_path(module),
                    name.name(),
                );
            }
        }
        // Local constants are always bare. Record imported bare selections
        // separately: qualified visibility alone does not determine them.
        for (name, (module, _)) in &self.visible.bare {
            if *module != self.own {
                let _ = write!(
                    out,
                    "bare({},{})=",
                    serde_json::to_string(&name.name()).expect("name is serializable"),
                    serde_json::to_string(&crate::lang::dsrv::modules::show_path(module))
                        .expect("module path is serializable")
                );
            }
        }
    }
}

impl Constants {
    /// What a name in this module stands for, bare or through a module.
    pub(crate) fn bare(&self, name: &VarName) -> Option<&TypedConstant> {
        self.visible
            .bare
            .get(name)
            .and_then(|key| self.table.entries.get(key))
            .map(|entry| &entry.value)
    }

    pub(crate) fn through_module(
        &self,
        module: &[ModuleName],
        name: &VarName,
    ) -> Option<&TypedConstant> {
        self.visible
            .qualified
            .get(&(module.to_vec(), name.clone()))
            .and_then(|key| self.table.entries.get(key))
            .map(|entry| &entry.value)
    }
}

/// Two are the same where they offer the same constants, which sharing a
/// table and standing in the same module is what says: a module's imports,
/// and so what it may name, are its own.
impl PartialEq for Constants {
    fn eq(&self, other: &Self) -> bool {
        if self.is_empty() && other.is_empty() {
            return true;
        }
        AstShared::ptr_eq(&self.table, &other.table) && self.own == other.own
    }
}

#[cfg(test)]
mod descriptor_tests {
    use super::*;
    use crate::lang::dsrv::ast::SyntaxLiteral;

    #[test]
    fn local_constants_precede_imports_and_only_imported_bare_names_extend_identity() {
        let local = vec![ModuleName::new("z").unwrap()];
        let imported = vec![ModuleName::new("a").unwrap()];
        let name = VarName::new("value");
        let entry = |n| ConstEntry {
            internal: false,
            value: TypedConstant {
                literal: SyntaxLiteral::Int(n),
                typ: AstShared::new(StreamType::Int),
            },
        };
        let mut table = ConstantTable::default();
        table
            .entries
            .insert((local.clone(), name.clone()), entry(1));
        table
            .entries
            .insert((imported.clone(), name.clone()), entry(2));
        let table = AstShared::new(table);
        let mut visible = VisibleNames::default();
        visible.insert(&imported, &name, false);
        visible.insert(&local, &name, true);
        let constants = Constants {
            table: AstShared::clone(&table),
            own: local.clone(),
            visible,
        };
        let mut description = String::new();
        constants.describe(&mut description);
        let expected = format!(
            "value={:?};a::value={:?};",
            table.entries[&(local, name.clone())].value,
            table.entries[&(imported, name)].value
        );
        assert_eq!(description, expected);
    }
}
