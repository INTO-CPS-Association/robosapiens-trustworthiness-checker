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
use crate::lang::dsrv::source_map::{ArchiveToken, SourceId};
use crate::lang::dsrv::syntax::parsed::{ParsedExpr, origin_of};
use crate::lang::dsrv::syntax::{ParsedDeclaration, ParsedSpecification};

use super::constants::{ConstantTable, Constants};
use super::imports::{Imports, ModuleImports, ValueKey, VisibleNames};
use super::namespaces::ModuleGraph;
use crate::lang::dsrv::ast::imports::{TypePath, ValuePath};
use crate::lang::dsrv::errors::{DsrvSourceError, StreamError};
use crate::lang::dsrv::expand::environment::{
    ExpansionBindings, FunctionBody, FunctionDefinition, LexicalContext, LexicalId, TypedConstant,
};
use crate::lang::dsrv::expand::inline::inline_expression;
use crate::lang::dsrv::expand::language::Dialect;
use crate::lang::dsrv::expand::{
    equation_where, inline,
    stream_functions::{self, StreamFunctionEntry},
};
use crate::lang::dsrv::source_map::SourceMap;

/// What one module's text is read in: its namespace and settings, the
/// constants it may name, and which modules it imported.
#[derive(Debug)]
pub(crate) struct Lexical {
    module: ModulePath,
    module_name: String,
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
    stream_functions: BTreeMap<ValueKey, StreamFunctionEntry>,
    /// The archive whose IDs the entries carry.
    archive: Option<ArchiveToken>,
    /// By [`LexicalId`].
    lexicals: Vec<Lexical>,
}

impl FunctionTable {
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

    fn exported_names<'a>(&'a self, module: &'a [ModuleName]) -> impl Iterator<Item = &'a VarName> {
        self.entries
            .iter()
            .filter(move |((path, _), entry)| path.as_slice() == module && !entry.internal)
            .map(|((_, name), _)| name)
            .chain(
                self.stream_functions
                    .iter()
                    .filter(move |((path, _), entry)| path.as_slice() == module && !entry.internal)
                    .map(|((_, name), _)| name),
            )
    }
}

use crate::lang::dsrv::ast::imports::ModuleName;

/// Fold each module's constants and prepare its definitions after its dependencies.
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
        let build = || {
            let parsed = equation_where::lower(parsed.clone(), context.language())?;
            add_module(
                &mut table,
                &mut constants,
                path,
                parsed,
                context,
                &imports[path],
                sources.origins(),
            )
        };
        build().map_err(|error| sources.contextualize(path, error))?;
    }
    Ok(table)
}

fn unshared(table: &mut AstShared<FunctionTable>) -> &mut FunctionTable {
    AstShared::get_mut(table).expect("no bindings escape definition preparation")
}

fn add_module(
    table: &mut AstShared<FunctionTable>,
    constants: &mut AstShared<ConstantTable>,
    path: &ModulePath,
    parsed: ParsedSpecification,
    context: AstShared<SourceContext>,
    imports: &ModuleImports,
    origins: &SourceMap,
) -> Result<(), DsrvSourceError> {
    let imported = VisibleNames::imported(imports, |module| table.exported_names(module));
    let stream_paths = discover_stream_functions(table, path, &parsed, &imported)?;
    let normalised = inline::normalise_stream_functions(parsed, &stream_paths)?;
    let stream_values = inline::parsed_stream_names(normalised.declarations());
    let mut local = BTreeMap::new();
    let mut stream_declarations = Vec::new();
    let id = LexicalId::from_index(table.lexicals.len());
    let held = normalised.roots();
    let trees: Vec<_> = held.iter().map(|tree| tree.as_ref()).collect();
    let mut root = 0;
    for declaration in normalised.declarations() {
        if let ParsedDeclaration::Def {
            name,
            type_parameters,
            parameters,
            result,
            fixed,
            internal,
            span,
            ..
        } = declaration
        {
            if stream_paths.contains(&ValuePath::local(name.clone())) {
                stream_declarations.push((stream_declaration(declaration)?, root));
            } else {
                if !fixed.is_empty() {
                    return Err(StreamError::InvalidStreamFunction {
                        stream_function: name.to_string(),
                        problem: "fixed parameters require a stream function".into(),
                        span: *span,
                    }
                    .into());
                }
                stream_functions::refuse_uses(trees[root], "a `def`")
                    .map_err(|error| error.in_function(name))?;
                local.insert(
                    name.clone(),
                    (
                        FunctionDefinition {
                            parameters: parameters.clone(),
                            type_parameters: type_parameters.clone(),
                            result: result.clone(),
                            body: FunctionBody::Source {
                                expr: trees[root],
                                source: normalised.source(),
                            },
                        },
                        *internal,
                    ),
                );
            }
        }
        root += declaration.root_count();
    }

    let lexical = |constants: &AstShared<ConstantTable>| Lexical {
        module: path.clone(),
        module_name: path
            .iter()
            .map(ModuleName::as_str)
            .collect::<Vec<_>>()
            .join("::"),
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
        module: path,
        stream_paths: &stream_paths,
        stream_values: &stream_values,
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
        &normalised,
        imports,
        &scope,
        &environment,
        origins,
    )? {
        *constants = AstShared::new(folded);
    }
    drop(environment);

    let mut lexical = lexical(constants);
    let scope = Scope {
        table,
        imported: &imported,
        constants: Some(&lexical.constants),
        local: &local,
        module: path,
        stream_paths: &stream_paths,
        stream_values: &stream_values,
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
                source: normalised.source(),
                lexical: id,
            },
        ));
    }
    let mut streams = Vec::new();
    for (declaration, first) in stream_declarations {
        let name = VarName::from(declaration.name.as_str());
        let entry = stream_functions::build_entry(
            &declaration,
            &trees[first..first + declaration.body.len()],
            &scope,
            context.language(),
            path,
            normalised.source(),
            id,
        )
        .map_err(|error| error.in_function(&name))?;
        streams.push(((path.clone(), name), entry));
    }
    for ((module, name), _) in &built {
        lexical.functions.insert(module, name, true);
    }
    for ((module, name), _) in &streams {
        lexical.functions.insert(module, name, true);
    }
    let table = unshared(table);
    table.entries.extend(built);
    table.stream_functions.extend(streams);
    table.lexicals[id.index()] = lexical;
    Ok(())
}

fn discover_stream_functions(
    table: &FunctionTable,
    path: &ModulePath,
    parsed: &ParsedSpecification,
    imported: &VisibleNames,
) -> Result<BTreeSet<ValuePath>, DsrvSourceError> {
    let mut paths = BTreeSet::new();
    for (name, key) in &imported.bare {
        if table.stream_functions.contains_key(key) {
            paths.insert(ValuePath::local(name.clone()));
        }
    }
    for key @ (module, name) in imported.keys() {
        if table.stream_functions.contains_key(key) {
            paths.insert(ValuePath::new(
                module.iter().cloned().collect(),
                name.clone(),
            ));
        }
    }
    let insert = |paths: &mut BTreeSet<ValuePath>, name: &VarName| {
        paths.insert(ValuePath::local(name.clone()));
        paths.insert(ValuePath::new(path.iter().cloned().collect(), name.clone()));
    };
    let held = parsed.roots();
    let mut local_names = BTreeSet::new();
    let mut candidates = Vec::new();
    let mut root = 0;
    for declaration in parsed.declarations() {
        if let ParsedDeclaration::Def {
            name, span, locals, ..
        } = declaration
        {
            if !local_names.insert(name) {
                return Err(StreamError::InvalidStreamFunction {
                    stream_function: name.to_string(),
                    problem: "the def name is declared twice".into(),
                    span: *span,
                }
                .into());
            }
            paths.remove(&ValuePath::local(name.clone()));
            if locals.is_some() {
                insert(&mut paths, name);
            } else {
                candidates.push((
                    name,
                    held[root].as_ref(),
                    inline::declaration_bindings(declaration),
                ));
            }
        }
        root += declaration.root_count();
    }
    loop {
        let before = paths.len();
        for (name, tree, bound) in &candidates {
            let normalised = inline::normalise_stream_expression(*tree, &paths, bound.clone())?;
            if normalised.as_ref().postorder().any(|node| {
                matches!(
                    node.kind(),
                    crate::lang::dsrv::syntax::parsed::ParsedExprKind::StreamFunctionCall(..)
                )
            }) {
                insert(&mut paths, name);
            }
        }
        if before == paths.len() {
            return Ok(paths);
        }
    }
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

    fn lexical(&self) -> Option<&Lexical> {
        self.table.lexical(self.own)
    }

    /// Whether functions or constants are available, which is what says a node needs
    /// to carry this on into the text it is given.
    pub(crate) fn is_empty(&self) -> bool {
        self.table.entries.is_empty()
            && self.table.stream_functions.is_empty()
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

    pub(crate) fn module_name(&self) -> &str {
        self.lexical()
            .map_or("", |lexical| lexical.module_name.as_str())
    }

    pub(crate) fn is_runtime_text(&self) -> bool {
        self.runtime_text
    }

    pub(crate) fn for_runtime_text(&self) -> Self {
        Self {
            runtime_text: true,
            ..self.clone()
        }
    }

    pub(crate) fn own(&self) -> LexicalId {
        self.own
    }

    pub(crate) fn context(&self, id: LexicalId) -> &SourceContext {
        &self
            .table
            .lexical(id)
            .expect("the ID belongs to this table")
            .context
    }

    pub(crate) fn resolve_def(&self, id: LexicalId, path: &ValuePath) -> Option<ValueKey> {
        let key = self.visible(id)?.key(path)?;
        self.table.entries.contains_key(key).then(|| key.clone())
    }

    pub(crate) fn def(&self, key: &ValueKey) -> Option<FunctionDefinition<'_>> {
        self.table.entries.get(key).map(Entry::as_def)
    }

    pub(crate) fn stream_function(
        &self,
        id: LexicalId,
        path: &TypePath,
    ) -> Option<&StreamFunctionEntry> {
        let path = ValuePath::new(
            path.module().iter().cloned().collect(),
            VarName::from(path.name().as_str()),
        );
        self.table
            .stream_functions
            .get(self.visible(id)?.key(&path)?)
    }

    fn visible(&self, id: LexicalId) -> Option<&VisibleNames> {
        self.table.lexical(id).map(|lexical| &lexical.functions)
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
        let visible = self
            .visible(id)
            .expect("the lexical environment is present");
        lexical.constants.describe(out);
        for (name, key) in &visible.bare {
            let Some(entry) = self.table.entries.get(key) else {
                continue;
            };
            let _ = write!(out, "{}", name.name());
            self.describe_def(out, entry, reached);
        }
        for key @ (module, name) in &visible.qualified {
            let Some(entry) = self.table.entries.get(key) else {
                continue;
            };
            let _ = write!(out, "{}::{}", show_path(module), name.name());
            self.describe_def(out, entry, reached);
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
        self.visible(id)
            .into_iter()
            .flat_map(VisibleNames::keys)
            .filter_map(|key| self.table.entries.get(key))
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
struct Scope<'a> {
    table: &'a FunctionTable,
    imported: &'a VisibleNames,
    constants: Option<&'a Constants>,
    local: &'a BTreeMap<VarName, (FunctionDefinition<'a>, bool)>,
    module: &'a ModulePath,
    stream_paths: &'a BTreeSet<ValuePath>,
    stream_values: &'a BTreeSet<VarName>,
}

impl ExpansionBindings for Scope<'_> {
    fn function(&self, path: &ValuePath) -> Option<FunctionDefinition<'_>> {
        if (path.module().is_empty() || path.module() == self.module.as_slice())
            && let Some((def, _)) = self.local.get(path.name())
        {
            return Some(def.clone());
        }
        self.imported
            .key(path)
            .and_then(|key| self.table.entries.get(key))
            .map(Entry::as_def)
    }

    fn constant(&self, path: &ValuePath) -> Option<&TypedConstant> {
        self.constants?.get(path)
    }

    fn stream_function(&self, path: &ValuePath) -> bool {
        self.stream_paths.contains(path)
    }

    fn is_stream_value(&self, name: &VarName) -> bool {
        self.stream_values.contains(name)
    }
}

impl ExpansionBindings for ModuleBindings {
    fn function(&self, path: &ValuePath) -> Option<FunctionDefinition<'_>> {
        self.def(&self.resolve_def(self.own, path)?)
    }

    fn constant(&self, path: &ValuePath) -> Option<&TypedConstant> {
        self.lexical()?.constants.get(path)
    }

    fn stream_function(&self, path: &ValuePath) -> bool {
        self.visible(self.own)
            .and_then(|visible| visible.key(path))
            .is_some_and(|key| self.table.stream_functions.contains_key(key))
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

/// Assemble split local declarations while retaining source equation order.
fn stream_declaration(
    declaration: &ParsedDeclaration,
) -> Result<crate::lang::dsrv::syntax::parsed::StreamFunctionDeclaration, DsrvSourceError> {
    use crate::lang::dsrv::syntax::parsed::{LocalEquation, StreamFunctionDeclaration};
    let ParsedDeclaration::Def {
        name,
        type_parameters,
        fixed,
        parameters,
        result,
        body,
        locals,
        internal,
        span,
    } = declaration
    else {
        unreachable!()
    };
    let invalid = |problem: String, span| {
        StreamError::InvalidStreamFunction {
            stream_function: name.to_string(),
            problem,
            span,
        }
        .into()
    };
    let mut annotations = BTreeMap::new();
    let mut equations = Vec::new();
    let mut defined = BTreeSet::new();
    for local in locals.iter().flatten() {
        match local {
            ParsedDeclaration::Aux(name, ty, root, span) => {
                if annotations.insert(name.clone(), ty.clone()).is_some() {
                    return Err(invalid(
                        format!("local stream `{name}` is declared twice"),
                        *span,
                    ));
                }
                if let Some(root) = root {
                    if !defined.insert(name.clone()) {
                        return Err(invalid(
                            format!("local stream `{name}` is defined twice"),
                            *span,
                        ));
                    }
                    equations.push((name.clone(), *root, *span));
                }
            }
            ParsedDeclaration::Equation(name, root, span) => {
                if !defined.insert(name.clone()) {
                    return Err(invalid(
                        format!("local stream `{name}` is defined twice"),
                        *span,
                    ));
                }
                equations.push((name.clone(), *root, *span));
            }
            _ => unreachable!("local grammar admits only aux declarations and equations"),
        }
    }
    for local in annotations.keys() {
        if !defined.contains(local) {
            return Err(invalid(
                format!("local stream `{local}` has no equation"),
                *span,
            ));
        }
    }
    let mut equations_body: EcoVec<LocalEquation> = EcoVec::new();
    equations_body.push(LocalEquation {
        output: true,
        name: VarName::from("$result"),
        ty: Some(result.clone()),
        root: *body,
        span: *span,
    });
    for (name, root, span) in equations {
        equations_body.push(LocalEquation {
            output: false,
            ty: annotations.remove(&name).flatten(),
            name,
            root,
            span,
        });
    }
    Ok(StreamFunctionDeclaration {
        internal: *internal,
        name: TypeName::new(name.name()).unwrap(),
        type_parameters: type_parameters.clone(),
        fixed: fixed.clone(),
        streams: parameters.clone(),
        result: Some(result.clone()),
        body: equations_body,
        span: *span,
    })
}
