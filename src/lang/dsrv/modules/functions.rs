//! Every `def` of a program, with its body already inlined.
//!
//! A def's body is an expression, and an expression cannot be erased into a
//! structural form the way a type can. So a body travels as a **tree
//! of its own**: built once per module, fully inlined against what its
//! imports gave it, and copied into each caller from there.
//!
//! Entries are built in the same dependency order the namespaces are, since
//! function imports follow the same `use` edges as type imports.
//!
//! A body keeps the lexical environment of the module that wrote it: that
//! module's namespace and settings, the constants it may name and the
//! modules it imported. The table holds one [`Lexical`] per module, and a
//! node copied out of a body names its environment by [`LexicalId`], so
//! the syntax it uses is judged by its own module's header and the names
//! it resolves are that module's, wherever it is called from.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use contiguous_tree::TreeCursorExt;

use ecow::EcoVec;

use crate::VarName;
use crate::lang::dsrv::ast::AstShared;
use crate::lang::dsrv::modules::{ModulePath, ModuleSources, show_path};
use crate::lang::dsrv::source::{SourceContext, SourceType, TypeName};
use crate::lang::dsrv::source_map::{ArchiveToken, SourceId, SourceMap};
use crate::lang::dsrv::syntax::parsed::{ParsedExpr, ParsedExprRef, origin_of};
use crate::lang::dsrv::syntax::{ParsedDeclaration, ParsedSpecification};

use super::constants::{ConstantTable, Constants};
use super::imports::{Imports, ModuleImports, ValueKey, VisibleNames};
use super::namespaces::ModuleGraph;
use crate::lang::dsrv::ast::imports::ValuePath;
use crate::lang::dsrv::errors::DsrvSourceError;
use crate::lang::dsrv::expand::environment::{
    ExpansionBindings, FunctionBody, FunctionDefinition, LexicalContext, LexicalId, TypedConstant,
};
use crate::lang::dsrv::expand::inline::inline_expression;
use crate::lang::dsrv::expand::language::Dialect;

/// What one module's text is read in: its namespace and settings, the
/// constants it may name, and which modules it imported.
#[derive(Debug)]
pub(crate) struct Lexical {
    module: ModulePath,
    /// The module's own namespace and settings, with the dialect of the
    /// program it is part of: which runtimes may ensure_runtime_support code is the
    /// program's to decide, wherever that code was written.
    context: AstShared<SourceContext>,
    /// What a name in this module stands for, folded once (19b).
    constants: Constants,
    functions: VisibleNames,
}

/// One function, with a body that stands on its own.
#[derive(Debug)]
pub(crate) struct Entry {
    pub(crate) parameters: EcoVec<(VarName, SourceType)>,
    pub(crate) type_parameters: EcoVec<TypeName>,
    pub(crate) result: SourceType,
    /// Hidden from importers, usable inside its own module.
    pub(crate) internal: bool,
    /// The body, inlined, in a tree this entry owns.
    pub(crate) body: ParsedExpr,
    /// The archived file that declared it, by ID: an entry holds no file.
    pub(crate) source: Option<SourceId>,
    /// The environment of the module that declared it.
    pub(crate) lexical: LexicalId,
}

/// Every def of a program, by the module that declared it, and every
/// module's lexical environment.
#[derive(Debug, Default)]
pub(crate) struct FunctionTable {
    entries: BTreeMap<ValueKey, Entry>,
    /// The archive whose IDs the entries carry.
    archive: Option<ArchiveToken>,
    /// By [`LexicalId`].
    lexicals: Vec<Lexical>,
}

impl FunctionTable {
    fn entry(&self, key: &ValueKey) -> &Entry {
        self.entries
            .get(key)
            .expect("a completed function selection names a prepared entry")
    }

    fn lexical(&self, id: LexicalId) -> Option<&Lexical> {
        self.lexicals.get(id.index())
    }

    /// The environment of `module`, which every module added to the table
    /// has.
    fn lexical_of(&self, module: &[ModuleName]) -> Option<LexicalId> {
        self.lexicals
            .iter()
            .position(|lexical| lexical.module.as_slice() == module)
            .map(LexicalId::from_index)
    }

    /// Every def a module exports, which is all but its internal ones.
    fn exported<'a>(
        &'a self,
        module: &'a [ModuleName],
    ) -> impl Iterator<Item = (&'a VarName, &'a Entry)> {
        self.declared(module).filter(|(_, entry)| !entry.internal)
    }

    /// Every def a module declared, the internal ones included: what that
    /// module's own text may call.
    fn declared<'a>(
        &'a self,
        module: &'a [ModuleName],
    ) -> impl Iterator<Item = (&'a VarName, &'a Entry)> {
        self.entries
            .iter()
            .filter(move |((path, _), _)| path.as_slice() == module)
            .map(|((_, name), entry)| (name, entry))
    }
}

use crate::lang::dsrv::ast::imports::ModuleName;

/// Fold each module's constants and prepare its defs, importers after what
/// they import, each in the namespace `graph` gives its module and admitted
/// as `dialect`, the program's.
///
/// A constant may call a def, and a def's body has the constants it names
/// written in, so the two tables are built together.
pub(crate) fn build_tables(
    sources: &ModuleSources,
    order: &[ModulePath],
    graph: &ModuleGraph,
    imports: &Imports,
    dialect: Dialect,
) -> Result<AstShared<FunctionTable>, DsrvSourceError> {
    let mut table = AstShared::new(FunctionTable {
        archive: Some(sources.origins().token()),
        ..FunctionTable::default()
    });
    let mut constants = AstShared::new(ConstantTable::default());
    for path in order {
        let parsed = sources
            .get(path)
            .expect("every path in the order was collected");
        let context = graph
            .get(path)
            .expect("every path in the order has a namespace");
        let context = if context.language().dialect() == dialect {
            AstShared::clone(context)
        } else {
            AstShared::new(context.admitted_as(dialect))
        };
        add_module(
            &mut table,
            &mut constants,
            path,
            parsed,
            context,
            &imports[path],
            sources.origins(),
        )
        .map_err(|error| sources.contextualize(path, error))?;
    }
    Ok(table)
}

/// The table, to add to. Folding a constant shares the table with the
/// trees it expands, and none of them outlives the fold.
fn unshared(table: &mut AstShared<FunctionTable>) -> &mut FunctionTable {
    AstShared::get_mut(table).expect("no bindings escape definition preparation")
}

/// Add one module's environment, constants and defs to the tables, folding
/// each constant and inlining each body against what the module imported
/// and against the module's own defs and constants.
///
/// Every module this one imports must already be in both tables, which is
/// what the dependency order gives.
fn add_module(
    table: &mut AstShared<FunctionTable>,
    constants: &mut AstShared<ConstantTable>,
    path: &ModulePath,
    parsed: &ParsedSpecification,
    context: AstShared<SourceContext>,
    imports: &ModuleImports,
    origins: &SourceMap,
) -> Result<(), DsrvSourceError> {
    let imported = VisibleNames::imported(imports, |module| {
        table.exported(module).map(|(name, _)| name)
    });
    let id = LexicalId::from_index(table.lexicals.len());
    let held = parsed.roots();
    let trees: Vec<ParsedExprRef<'_>> = held.iter().map(|tree| tree.as_ref()).collect();
    let mut local = BTreeMap::new();
    let mut root = 0usize;
    for declaration in parsed.declarations() {
        if let ParsedDeclaration::Def {
            name,
            type_parameters,
            parameters,
            result,
            internal,
            ..
        } = declaration
        {
            local.insert(
                name.clone(),
                (
                    FunctionDefinition {
                        parameters: parameters.clone(),
                        type_parameters: type_parameters.clone(),
                        result: result.clone(),
                        body: FunctionBody::Source {
                            expr: trees[root],
                            source: parsed.source(),
                        },
                    },
                    *internal,
                ),
            );
        }
        root += declaration.root_count();
    }

    // The module's environment is in the table while its constants are
    // folded, since a call they make is expanded in it; the constants it
    // may name are settled once they are.
    let lexical = |constants: &AstShared<ConstantTable>| Lexical {
        module: path.clone(),
        context: AstShared::clone(&context),
        constants: Constants::new(AstShared::clone(constants), path, imports),
        functions: imported.clone(),
    };
    unshared(table).lexicals.push(lexical(constants));
    let scope = Scope {
        table,
        imported: &imported,
        constants: None,
        local: &local,
    };
    let environment = LexicalContext {
        context: AstShared::clone(&context),
        bindings: Some(AstShared::new(ModuleBindings::new(
            AstShared::clone(table),
            path,
        ))),
    };
    if let Some(folded) = super::constants::fold_module(
        constants,
        path,
        parsed,
        imports,
        &scope,
        &environment,
        origins,
    )? {
        *constants = AstShared::new(folded);
    }
    drop(environment);

    // What this module's own bodies may call: its imports, then its own
    // defs, so a local name wins as it does for types. A constant they
    // name is this module's, folded here rather than at a caller that may
    // name something else by it.
    let mut lexical = lexical(constants);
    let scope = Scope {
        table,
        imported: &imported,
        constants: Some(&lexical.constants),
        local: &local,
    };
    let mut built = Vec::with_capacity(local.len());
    for (name, (def, internal)) in &local {
        let body = inline_expression(
            def.body.expression(),
            &scope,
            def.parameters.iter().map(|(name, _)| name.clone()),
        )
        .map_err(|error| error.in_function(name))?;
        built.push((
            (path.clone(), name.clone()),
            Entry {
                parameters: def.parameters.clone(),
                type_parameters: def.type_parameters.clone(),
                result: def.result.clone(),
                internal: *internal,
                body,
                source: parsed.source(),
                lexical: id,
            },
        ));
    }
    for ((module, name), _) in &built {
        lexical.functions.insert(module, name, true);
    }
    let table = unshared(table);
    table.entries.extend(built);
    table.lexicals[id.index()] = lexical;
    Ok(())
}

/// The functions one module may call, in a form that can be stored.
///
/// This owns the table and selects a completed lexical environment, which
/// lets `dynamic` and `defer` text call a def after loading has finished.
#[derive(Clone, Debug, Default)]
pub(crate) struct ModuleBindings {
    table: AstShared<FunctionTable>,
    /// The environment of the module whose text this is. Its own defs are
    /// bindings bare, the ones it keeps internal included.
    own: LexicalId,
    /// Whether these are the bindings of text supplied at run time to a
    /// `dynamic` or `defer` node. Such text may use what the module could,
    /// but it was never written by the module, so it may not build or read
    /// the module's newtype representations.
    runtime_text: bool,
}

impl ModuleBindings {
    /// What text written in `module` may call.
    ///
    /// # Panics
    ///
    /// If `module` was never added to `table`.
    pub(crate) fn new(table: AstShared<FunctionTable>, module: &ModulePath) -> Self {
        let own = table
            .lexical_of(module)
            .unwrap_or_else(|| panic!("{} is in the table", show_path(module)));
        Self {
            table,
            own,
            runtime_text: false,
        }
    }

    /// The same bindings, for text supplied at run time.
    pub(crate) fn for_runtime_text(&self) -> Self {
        Self {
            runtime_text: true,
            ..self.clone()
        }
    }

    /// Whether these are the bindings of text supplied at run time.
    pub(crate) fn is_runtime_text(&self) -> bool {
        self.runtime_text
    }

    /// The path of the module whose text this is, spelled as a newtype
    /// brand spells it.
    pub(crate) fn module_name(&self) -> String {
        self.lexical()
            .map(|lexical| {
                lexical
                    .module
                    .iter()
                    .map(ModuleName::as_str)
                    .collect::<Vec<_>>()
                    .join("::")
            })
            .unwrap_or_default()
    }

    fn lexical(&self) -> Option<&Lexical> {
        self.table.lexical(self.own)
    }

    /// Whether functions or constants are available, which is what says a node needs
    /// to carry this on into the text it is given.
    pub(crate) fn is_empty(&self) -> bool {
        self.table.entries.is_empty()
            && self
                .lexical()
                .is_none_or(|lexical| lexical.constants.is_empty())
    }

    /// The environment `id` names in this binding handle’s table: the namespace
    /// code written there is expanded in, and what text supplied to it may
    /// call, which is `None` where it may call nothing.
    ///
    /// # Panics
    ///
    /// If `id` was issued by another table.
    pub(crate) fn capture_lexical_context(&self, id: LexicalId) -> LexicalContext {
        let lexical = self
            .table
            .lexical(id)
            .expect("a lexical ID belongs to the table of the bindings that reached it");
        let bindings = Self {
            table: AstShared::clone(&self.table),
            own: id,
            runtime_text: false,
        };
        // Retained even where nothing is callable: newtype representation
        // access depends on which module wrote the text.
        let bindings = Some(AstShared::new(bindings));
        LexicalContext {
            context: AstShared::clone(&lexical.context),
            bindings,
        }
    }

    /// Whether `id` names this binding handle’s own environment.
    pub(crate) fn is_own(&self, id: LexicalId) -> bool {
        self.own == id
    }

    /// Environments whose callables may be needed by text accepted through
    /// this binding handle. A runtime-expression occurrence in an inlined body
    /// retains the environment where that occurrence was written.
    fn runtime_environment_closure(&self) -> BTreeSet<LexicalId> {
        let mut pending = vec![self.own];
        let mut reached = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !reached.insert(id) {
                continue;
            }
            for entry in self.visible_entries(id) {
                for node in entry.body.as_ref().postorder() {
                    if matches!(
                        node.kind(),
                        crate::lang::dsrv::syntax::parsed::ParsedExprKind::Dynamic(..)
                            | crate::lang::dsrv::syntax::parsed::ParsedExprKind::Defer(..)
                    ) {
                        pending.push(origin_of(node).lexical.unwrap_or(entry.lexical));
                    }
                }
            }
        }
        reached
    }

    /// What the text given to a node could call, written into the node's
    /// identity. Two nodes offering different defs are not the same node,
    /// however much else about them agrees, and neither are defs whose
    /// bodies were written under different settings or namespaces.
    pub(crate) fn describe(&self, out: &mut String) {
        if self.is_empty() {
            return;
        }
        let mut reached = BTreeSet::new();
        self.describe_environment(out, self.own, &mut reached);
        // Runtime expression source accepted by a reachable definition may itself contain
        // dynamic/defer. Its lexical bindings is semantic input even though
        // those helper definitions are not statically inlined here.
        let mut runtime_environments = self
            .runtime_environment_closure()
            .into_iter()
            .filter(|id| *id != self.own)
            .collect::<Vec<_>>();
        runtime_environments.sort_by_key(|id| {
            self.table
                .lexical(*id)
                .map(|lexical| lexical.module.clone())
                .unwrap_or_default()
        });
        for id in runtime_environments {
            let Some(lexical) = self.table.lexical(id) else {
                continue;
            };
            let _ = write!(out, "runtime-env {};", show_path(&lexical.module));
            self.describe_environment(out, id, &mut reached);
        }
        // Modules are named rather than numbered, so the description does
        // not depend on the order the table happened to add them in.
        let mut environments = reached
            .into_iter()
            .filter_map(|id| self.table.lexical(id))
            .collect::<Vec<_>>();
        environments.sort_by(|left, right| left.module.cmp(&right.module));
        for lexical in environments {
            let _ = write!(
                out,
                "env {}={};",
                show_path(&lexical.module),
                serde_json::to_string(lexical.context.fingerprint())
                    .expect("source fingerprints are serializable")
            );
        }
    }

    fn describe_environment(
        &self,
        out: &mut String,
        id: LexicalId,
        reached: &mut BTreeSet<LexicalId>,
    ) {
        let Some(lexical) = self.table.lexical(id) else {
            return;
        };
        lexical.constants.describe(out);
        for (name, key) in &lexical.functions.bare {
            let _ = write!(out, "{}", name.name());
            self.describe_def(out, self.table.entry(key), reached);
        }
        for key @ (module, name) in &lexical.functions.qualified {
            let _ = write!(out, "{}::{}", show_path(module), name.name());
            self.describe_def(out, self.table.entry(key), reached);
        }
    }

    /// One def of the description: what calling it substitutes, and the
    /// module whose environment each part of it was written in.
    fn describe_def(&self, out: &mut String, def: &Entry, reached: &mut BTreeSet<LexicalId>) {
        describe_def(out, def);
        let module = |id: LexicalId| {
            self.table
                .lexical(id)
                .map_or_else(String::new, |lexical| show_path(&lexical.module))
        };
        reached.insert(def.lexical);
        let _ = write!(out, "@{};", module(def.lexical));
        for (index, node) in def.body.as_ref().postorder().enumerate() {
            if let Some(id) = origin_of(node).lexical {
                reached.insert(id);
                let _ = write!(out, "{index}@{};", module(id));
            }
        }
    }

    /// The archive whose IDs these definitions carry, if any.
    pub(crate) fn archive(&self) -> Option<ArchiveToken> {
        self.table.archive
    }

    fn visible_entries(&self, id: LexicalId) -> impl Iterator<Item = &Entry> {
        self.table
            .lexical(id)
            .into_iter()
            .flat_map(|lexical| lexical.functions.keys())
            .map(|key| self.table.entry(key))
    }
}

/// Two callables are the same where they offer the same defs, which
/// sharing a table and standing in the same module is what says. A def's
/// body is a tree, which has no equality of its own, so two tables built
/// separately are taken to differ even where they hold the same defs.
impl PartialEq for ModuleBindings {
    fn eq(&self, other: &Self) -> bool {
        // Offering nothing is offering nothing, whichever table said so.
        if self.is_empty() && other.is_empty() {
            return true;
        }
        AstShared::ptr_eq(&self.table, &other.table)
            && self.own == other.own
            && self.runtime_text == other.runtime_text
    }
}

impl Entry {
    fn as_def(&self) -> FunctionDefinition<'_> {
        FunctionDefinition {
            parameters: self.parameters.clone(),
            type_parameters: self.type_parameters.clone(),
            result: self.result.clone(),
            body: FunctionBody::Inlined {
                expr: self.body.as_ref(),
                source: self.source,
                lexical: self.lexical,
            },
        }
    }
}

/// Temporary source definitions overlay the completed imported selection.
struct Scope<'a, 'tree> {
    table: &'a FunctionTable,
    imported: &'a VisibleNames,
    /// The module's own constants, once they are folded.
    constants: Option<&'a Constants>,
    local: &'a BTreeMap<VarName, (FunctionDefinition<'tree>, bool)>,
}

impl ExpansionBindings for Scope<'_, '_> {
    fn function(&self, path: &ValuePath) -> Option<FunctionDefinition<'_>> {
        if path.module().is_empty()
            && let Some((def, _)) = self.local.get(path.name())
        {
            return Some(def.clone());
        }
        self.imported
            .key(path)
            .map(|key| self.table.entry(key).as_def())
    }

    fn constant(&self, path: &ValuePath) -> Option<&TypedConstant> {
        self.constants?.get(path)
    }
}

impl ExpansionBindings for ModuleBindings {
    fn function(&self, path: &ValuePath) -> Option<FunctionDefinition<'_>> {
        self.lexical()?
            .functions
            .key(path)
            .map(|key| self.table.entry(key).as_def())
    }

    fn constant(&self, path: &ValuePath) -> Option<&TypedConstant> {
        self.lexical()?.constants.get(path)
    }
}

/// One def of a `ModuleBindings`'s description: what calling it substitutes.
fn describe_def(out: &mut String, def: &Entry) {
    if !def.type_parameters.is_empty() {
        let names = def
            .type_parameters
            .iter()
            .map(|name| name.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let _ = write!(out, "<{names}>");
    }
    let parameters = def
        .parameters
        .iter()
        .map(|(name, ty)| format!("{}:{ty:?}", name.name()))
        .collect::<Vec<_>>()
        .join(",");
    let _ = write!(
        out,
        "({parameters})->{:?}={:?};",
        def.result,
        def.body.as_ref()
    );
}
