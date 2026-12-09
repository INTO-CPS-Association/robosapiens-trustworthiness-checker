//! Fold literal, arithmetic and container constants once at load time.
//!
//! Initializers are checked at their declared types before folding. Each use
//! retains that type, so a named constant never becomes a fresh literal.

use std::collections::{BTreeMap, BTreeSet};

use contiguous_tree::TreeCursor;

use crate::VarName;
use crate::core::StreamType;
use crate::lang::dsrv::ast::AstShared;
use crate::lang::dsrv::ast::imports::{ModuleName, ValuePath};
use crate::lang::dsrv::modules::ModulePath;
use crate::lang::dsrv::source_map::{SourceId, SourceMap};
use crate::lang::dsrv::syntax::parsed::{ParsedExprKind, ParsedExprRef};
use crate::lang::dsrv::syntax::{ParsedDeclaration, ParsedSpecification};

use super::imports::{ModuleImports, ValueKey, VisibleNames};
use crate::lang::dsrv::errors::ConstantError;
use crate::lang::dsrv::errors::DsrvSourceError;
use crate::lang::dsrv::expand::environment::{
    ExpansionBindings, FunctionBody, FunctionDefinition, LexicalContext, TypedConstant,
};
use crate::lang::dsrv::expand::language;

/// One constant, already folded.
#[derive(Clone, Debug)]
pub(crate) struct ConstEntry {
    /// Hidden from importers, usable inside its own module.
    pub(crate) internal: bool,
    pub(crate) value: TypedConstant,
}

/// Every constant of a program, by the module that declared it.
#[derive(Clone, Debug, Default)]
pub(crate) struct ConstantTable {
    entries: BTreeMap<ValueKey, ConstEntry>,
}

impl ConstantTable {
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

/// Fold a module against earlier modules and its own functions.
pub(super) fn fold_module(
    table: &ConstantTable,
    path: &ModulePath,
    parsed: &ParsedSpecification,
    imports: &ModuleImports,
    functions: &dyn ExpansionBindings,
    environment: &LexicalContext,
    origins: &SourceMap,
) -> Result<Option<ConstantTable>, DsrvSourceError> {
    let held = parsed.roots();
    let mut local = BTreeMap::new();
    let mut root = 0;
    for declaration in parsed.declarations() {
        if let ParsedDeclaration::Const {
            name, ty, internal, ..
        } = declaration
        {
            let resolve = || -> Result<_, DsrvSourceError> {
                language::check_type_experiments(ty, environment.context.language())?;
                Ok(environment.context.resolve_type(ty)?)
            };
            let typ = resolve().map_err(|error| error.in_constant(name))?;
            local.insert(name.clone(), (held[root].as_ref(), *internal, typ));
        }
        root += declaration.root_count();
    }
    if local.is_empty() {
        return Ok(None);
    }

    // Folding uses the last sorted glob; retained lookup uses the first.
    // Pending local constants are resolved separately and take precedence.
    let mut scope = ConstScope {
        own: path,
        imported: VisibleNames::imported(imports, |module| {
            table.exported(module).map(|(name, _)| name)
        }),
        table,
        local: BTreeMap::new(),
        functions,
    };
    let folder = Folder {
        pending: &local,
        source: parsed.source(),
        environment,
        origins,
    };
    let mut active = Vec::new();
    for name in local.keys() {
        folder
            .resolve_constant(name, &mut scope, &mut active)
            .map_err(|error| error.in_constant(name))?;
    }
    let mut table = table.clone();
    for (name, value) in scope.local {
        table.entries.insert(
            (path.clone(), name.clone()),
            ConstEntry {
                internal: local[&name].1,
                value,
            },
        );
    }
    Ok(Some(table))
}

struct Folder<'a, 'tree> {
    pending: &'a BTreeMap<VarName, (ParsedExprRef<'tree>, bool, StreamType)>,
    source: Option<SourceId>,
    environment: &'a LexicalContext,
    origins: &'a SourceMap,
}

impl Folder<'_, '_> {
    fn resolve_constant(
        &self,
        name: &VarName,
        scope: &mut ConstScope<'_>,
        active: &mut Vec<VarName>,
    ) -> Result<(), DsrvSourceError> {
        if scope.local.contains_key(name) {
            return Ok(());
        }
        let Some((body, _, expected)) = self.pending.get(name) else {
            return Ok(());
        };
        if active.contains(name) {
            return Err(ConstantError::Recursive {
                name: name.to_string(),
            }
            .into());
        }
        active.push(name.clone());
        let mut dependencies = BTreeSet::new();
        names_in(
            *body,
            scope,
            &mut Vec::new(),
            &mut BTreeSet::new(),
            &mut dependencies,
        );
        for dependency in dependencies {
            self.resolve_constant(&dependency, scope, active)
                .map_err(|error| error.in_constant(&dependency))?;
        }
        let literal = crate::lang::dsrv::expand::constants::fold_constant(
            name,
            *body,
            expected,
            scope,
            self.environment,
            self.source,
            Some(self.origins),
        )?;
        let value = TypedConstant {
            literal,
            typ: AstShared::new(expected.clone()),
        };
        active.pop();
        scope.local.insert(name.clone(), value);
        Ok(())
    }
}

struct ConstScope<'a> {
    own: &'a ModulePath,
    imported: VisibleNames,
    table: &'a ConstantTable,
    local: BTreeMap<VarName, TypedConstant>,
    functions: &'a dyn ExpansionBindings,
}

impl ExpansionBindings for ConstScope<'_> {
    fn function(&self, path: &ValuePath) -> Option<FunctionDefinition<'_>> {
        self.functions.function(path)
    }

    fn stream_function(&self, path: &ValuePath) -> bool {
        self.functions.stream_function(path)
    }

    fn constant(&self, path: &ValuePath) -> Option<&TypedConstant> {
        if (path.module().is_empty() || path.module() == self.own.as_slice())
            && let Some(value) = self.local.get(path.name())
        {
            return Some(value);
        }
        self.imported
            .key(path)
            .and_then(|key| self.table.entries.get(key))
            .map(|entry| &entry.value)
    }
}

fn names_in(
    cursor: ParsedExprRef<'_>,
    scope: &ConstScope<'_>,
    bound: &mut Vec<VarName>,
    entered: &mut BTreeSet<VarName>,
    found: &mut BTreeSet<VarName>,
) {
    match cursor.kind() {
        ParsedExprKind::Var(name) if !bound.contains(name) => {
            found.insert(name.clone());
        }
        ParsedExprKind::ModuleItem(path) if path.module() == scope.own.as_slice() => {
            found.insert(path.name().clone());
        }
        ParsedExprKind::Lambda(parameters, body) => {
            let count = bound.len();
            bound.extend(parameters.iter().map(|(name, _)| name.clone()));
            names_in(cursor.child(*body), scope, bound, entered, found);
            bound.truncate(count);
            return;
        }
        ParsedExprKind::Match(scrutinee, arms, shape) => {
            names_in(cursor.child(*scrutinee), scope, bound, entered, found);
            let mut children = arms.iter();
            for arm in shape {
                let count = bound.len();
                bound.extend(arm.pattern.bound_names());
                for _ in 0..arm.children() {
                    let child = children.next().expect("match shape covers its children");
                    names_in(cursor.child(*child), scope, bound, entered, found);
                }
                bound.truncate(count);
            }
            return;
        }
        ParsedExprKind::Matches(scrutinee, guard, pattern) => {
            names_in(cursor.child(*scrutinee), scope, bound, entered, found);
            let count = bound.len();
            bound.extend(pattern.bound_names());
            for child in guard {
                names_in(cursor.child(*child), scope, bound, entered, found);
            }
            bound.truncate(count);
            return;
        }
        ParsedExprKind::Apply(function, arguments) => {
            let path = match cursor.child(*function).kind() {
                ParsedExprKind::Var(name) if !bound.contains(name) => {
                    Some(ValuePath::local(name.clone()))
                }
                ParsedExprKind::ModuleItem(path) => Some(path.clone()),
                _ => None,
            };
            if let Some(path) = &path
                && let Some(def) = scope.function(path)
                && let FunctionBody::Source { expr, .. } = def.body
                && entered.insert(path.name().clone())
            {
                let mut parameters = def
                    .parameters
                    .iter()
                    .map(|(name, _)| name.clone())
                    .collect();
                names_in(expr, scope, &mut parameters, entered, found);
            }
            for argument in arguments {
                names_in(cursor.child(*argument), scope, bound, entered, found);
            }
            // The callee itself is only a constant if it names no def.
            if path
                .as_ref()
                .is_none_or(|path| scope.function(path).is_none())
            {
                names_in(cursor.child(*function), scope, bound, entered, found);
            }
            return;
        }
        _ => {}
    }
    for child in cursor.child_ids() {
        names_in(cursor.child(child), scope, bound, entered, found);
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
        self.visible.qualified.is_empty()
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
    pub(crate) fn get(&self, path: &ValuePath) -> Option<&TypedConstant> {
        self.visible
            .key(path)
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
        AstShared::ptr_eq(&self.table, &other.table)
            && self.own == other.own
            && self.visible.qualified == other.visible.qualified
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
