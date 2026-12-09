//! Replacing a call to a `def` with the function's body.
//!
//! A def is inlined as an **immediate lambda application**: `f(a)` becomes
//! `(\p -> body)(a)`. Binding the parameters with a lambda rather than
//! substituting them avoids capture entirely — the lambda's own scope does
//! what a careful substitution would have had to.
//!
//! This runs on the parsed tree, before expansion resolves any name, which
//! is where the pipeline puts inlining. Each call site gets its own copy of
//! the body, so a def called twice is expanded twice.
//!
//! A prepared body takes the call's span in the calling tree: its own
//! offsets belong to its definition. Each node records where it was
//! written as its definition site, which
//! survives further inlining unchanged, so code reached through several
//! modules names the module that wrote it. Arguments are the caller's
//! text and keep the caller's provenance.
//!
//! Such a body also keeps its lexical environment. It was inlined where it
//! was written, so nothing the caller can name reaches into it: a caller's
//! constant or def of the same name as something in the body is not
//! substituted there. Each of its nodes records the environment it was
//! written in, which survives further inlining as the definition site does,
//! and expansion reads that node in that environment. Arguments are read in
//! the caller's.

use std::collections::{BTreeMap, BTreeSet};

use contiguous_tree::{TreeCursor, TreeNodeMut};
use ecow::EcoVec;

use crate::VarName;
use crate::lang::dsrv::ast::imports::{ModuleName, TypePath, ValuePath};
use crate::lang::dsrv::source::{SourceType, SourceTypeKind, TypeName};
use crate::lang::dsrv::source_map::{SourceId, SourceSite};
use crate::lang::dsrv::span::Span;

use super::environment::{ExpansionBindings, FunctionBody, FunctionDefinition, LexicalId};

use super::super::syntax::parsed::{
    self, ParsedExpr, ParsedExprBuilder, ParsedExprId, ParsedExprKind, ParsedExprRef, ParsedOrigin,
};

use super::super::syntax::{ParsedDeclaration, ParsedSpecification};
use super::DsrvSourceError;
use super::stream_error::StreamError;
use crate::lang::dsrv::errors::{ConstantError, FunctionError, ResolutionError};

/// How a subtree grafted from a prepared def is placed: at the
/// call's span, remembering the file and environment it was written in.
#[derive(Clone, Copy)]
pub(crate) struct Stamp {
    pub(crate) span: Span,
    pub(crate) definition: Option<SourceId>,
    pub(crate) lexical: Option<LexicalId>,
}

impl Stamp {
    /// Where the copy of `cursor` is placed.
    pub(crate) fn place(stamp: Option<Self>, cursor: ParsedExprRef<'_>) -> ParsedOrigin {
        let origin = parsed::origin_of(cursor);
        match stamp {
            None => origin,
            Some(stamp) => ParsedOrigin {
                span: stamp.span,
                // Code inlined into the def was written elsewhere again,
                // and keeps naming where.
                definition: origin.definition.or_else(|| {
                    stamp
                        .definition
                        .map(|source| SourceSite::new(source, origin.span))
                }),
                lexical: origin.lexical.or(stamp.lexical),
                generic_def: origin.generic_def,
                duration_seconds: origin.duration_seconds,
            },
        }
    }
}

impl FunctionDefinition<'_> {
    pub(crate) fn ascription(&self, ty: &SourceType) -> Option<SourceType> {
        (!self.mentions_a_type_parameter(ty)).then(|| ty.clone())
    }

    fn mentions_a_type_parameter(&self, ty: &SourceType) -> bool {
        let mentions = |ty| self.mentions_a_type_parameter(ty);
        match &ty.kind {
            SourceTypeKind::Named(path, arguments) => {
                (!path.is_qualified() && self.type_parameters.contains(path.name()))
                    || arguments.iter().any(mentions)
            }
            SourceTypeKind::List(ty) | SourceTypeKind::Map(ty) | SourceTypeKind::Expr(ty) => {
                mentions(ty)
            }
            SourceTypeKind::Tuple(types) => types.iter().any(mentions),
            SourceTypeKind::Struct(fields, _) => fields.iter().any(|(_, ty)| mentions(ty)),
            SourceTypeKind::Function(arguments, result) => {
                arguments.iter().any(mentions) || mentions(result)
            }
            SourceTypeKind::Union(alternatives) => alternatives
                .iter()
                .any(|alternative| alternative.payload.as_ref().is_some_and(mentions)),
            SourceTypeKind::NewtypeInstance(instance) => instance.arguments.iter().any(mentions),
            _ => false,
        }
    }
}

/// Rewrite only the stream equations. Definitions were prepared during loading.
pub(crate) fn inline_specification(
    parsed: ParsedSpecification,
    bindings: &impl ExpansionBindings,
) -> Result<ParsedSpecification, DsrvSourceError> {
    if bindings.is_empty() {
        return Ok(parsed);
    }
    let stream_names = parsed_stream_names(parsed.declarations());
    rewrite_specification(parsed, |declaration, tree, builder| {
        let values = StreamValues {
            bindings,
            names: &stream_names,
        };
        let scope: &dyn ExpansionBindings = if matches!(
            declaration,
            ParsedDeclaration::Output(..)
                | ParsedDeclaration::Aux(..)
                | ParsedDeclaration::Equation(..)
        ) {
            &values
        } else {
            &COPY_SYNTAX
        };
        rewrite_subtree(tree, scope, builder, &mut Vec::new(), &mut Vec::new(), None)
    })
}

pub(crate) fn normalise_stream_functions(
    parsed: ParsedSpecification,
    stream_functions: &BTreeSet<ValuePath>,
) -> Result<ParsedSpecification, DsrvSourceError> {
    if stream_functions.is_empty() {
        return Ok(parsed);
    }
    let scope = SyntaxRewrite {
        stream_functions: Some(stream_functions),
        renames: None,
    };
    rewrite_specification(parsed, |declaration, tree, builder| {
        rewrite_subtree(
            tree,
            &scope,
            builder,
            &mut Vec::new(),
            &mut declaration_bindings(declaration),
            None,
        )
    })
}

fn rewrite_specification(
    parsed: ParsedSpecification,
    mut rewrite: impl FnMut(
        &ParsedDeclaration,
        ParsedExprRef<'_>,
        &mut ParsedExprBuilder,
    ) -> Result<ParsedExprId, DsrvSourceError>,
) -> Result<ParsedSpecification, DsrvSourceError> {
    let origins = parsed.origins.clone();
    let (forest, declarations, source) = parsed.into_parts();
    let mut builder = ParsedExprBuilder::with_capacity(forest.nodes().count());
    let mut trees = forest.into_roots();
    let mut roots = Vec::new();
    for declaration in &declarations {
        for _ in 0..declaration.root_count() {
            let tree = trees
                .next()
                .expect("each expression declaration owns its roots");
            roots.push(rewrite(declaration, tree.as_ref(), &mut builder)?);
        }
    }
    finish_rewrite(builder, &declarations, roots, source, origins)
}

pub(crate) fn parsed_stream_names(declarations: &[ParsedDeclaration]) -> BTreeSet<VarName> {
    declarations
        .iter()
        .filter_map(|declaration| match declaration {
            ParsedDeclaration::Input(name, ..)
            | ParsedDeclaration::Output(name, ..)
            | ParsedDeclaration::Aux(name, ..)
            | ParsedDeclaration::Equation(name, ..) => Some(name.clone()),
            _ => None,
        })
        .collect()
}

pub(crate) fn declaration_bindings(declaration: &ParsedDeclaration) -> Vec<VarName> {
    let ParsedDeclaration::Def {
        parameters,
        fixed,
        locals,
        ..
    } = declaration
    else {
        return Vec::new();
    };
    parameters
        .iter()
        .chain(fixed)
        .map(|(name, _)| name.clone())
        .chain(locals.iter().flatten().filter_map(|local| match local {
            ParsedDeclaration::Aux(name, ..) | ParsedDeclaration::Equation(name, ..) => {
                Some(name.clone())
            }
            _ => None,
        }))
        .collect()
}

pub(crate) fn normalise_stream_expression(
    tree: ParsedExprRef<'_>,
    paths: &BTreeSet<ValuePath>,
    bound: Vec<VarName>,
) -> Result<ParsedExpr, DsrvSourceError> {
    inline_expression(
        tree,
        &SyntaxRewrite {
            stream_functions: Some(paths),
            renames: None,
        },
        bound,
    )
}

fn finish_rewrite(
    builder: ParsedExprBuilder,
    declarations: &[ParsedDeclaration],
    roots: Vec<ParsedExprId>,
    source: Option<SourceId>,
    origins: crate::lang::dsrv::ast::AstShared<crate::lang::dsrv::source_map::SourceMap>,
) -> Result<ParsedSpecification, DsrvSourceError> {
    // Declarations name their root by id, so each takes the id its tree was
    // rewritten to, in the same order.
    let mut next = roots.into_iter();
    let declarations: EcoVec<ParsedDeclaration> = declarations
        .iter()
        .map(|declaration| match declaration.clone() {
            ParsedDeclaration::Equation(name, _, span) => {
                ParsedDeclaration::Equation(name, next.next().expect("one root each"), span)
            }
            ParsedDeclaration::Output(name, ty, Some(_), span) => {
                ParsedDeclaration::Output(name, ty, Some(next.next().expect("one root each")), span)
            }
            ParsedDeclaration::Aux(name, ty, Some(_), span) => {
                ParsedDeclaration::Aux(name, ty, Some(next.next().expect("one root each")), span)
            }
            ParsedDeclaration::Def {
                name,
                type_parameters,
                parameters,
                fixed,
                mut locals,
                result,
                internal,
                span,
                ..
            } => {
                let body = next.next().expect("one result root");
                if let Some(locals) = &mut locals {
                    for declaration in locals.make_mut() {
                        match declaration {
                            ParsedDeclaration::Aux(_, _, Some(root), _)
                            | ParsedDeclaration::Equation(_, root, _) => {
                                *root = next.next().expect("one local equation root")
                            }
                            _ => {}
                        }
                    }
                }
                ParsedDeclaration::Def {
                    name,
                    type_parameters,
                    parameters,
                    result,
                    body,
                    fixed,
                    locals,
                    internal,
                    span,
                }
            }
            ParsedDeclaration::Const {
                name,
                ty,
                internal,
                span,
                ..
            } => ParsedDeclaration::Const {
                name,
                ty,
                body: next.next().expect("one root each"),
                internal,
                span,
            },
            other => other,
        })
        .collect();
    debug_assert!(next.next().is_none());
    let inlined = ParsedSpecification::new(builder, declarations)?;
    Ok(match source {
        Some(source) => inlined.with_source(source),
        None => inlined,
    }
    .with_origins(origins))
}

struct StreamValues<'a> {
    bindings: &'a dyn ExpansionBindings,
    names: &'a BTreeSet<VarName>,
}

impl ExpansionBindings for StreamValues<'_> {
    fn function(&self, path: &ValuePath) -> Option<FunctionDefinition<'_>> {
        self.bindings.function(path)
    }

    fn constant(&self, path: &ValuePath) -> Option<&super::environment::TypedConstant> {
        self.bindings.constant(path)
    }

    fn stream_function(&self, path: &ValuePath) -> bool {
        self.bindings.stream_function(path)
    }

    fn is_stream_value(&self, name: &VarName) -> bool {
        self.names.contains(name)
    }
}

struct SyntaxRewrite<'a> {
    stream_functions: Option<&'a BTreeSet<ValuePath>>,
    renames: Option<&'a BTreeMap<VarName, VarName>>,
}

const COPY_SYNTAX: SyntaxRewrite<'static> = SyntaxRewrite {
    stream_functions: None,
    renames: None,
};

impl ExpansionBindings for SyntaxRewrite<'_> {
    fn function(&self, _: &ValuePath) -> Option<FunctionDefinition<'_>> {
        None
    }

    fn constant(&self, _: &ValuePath) -> Option<&super::environment::TypedConstant> {
        None
    }

    fn stream_function(&self, path: &ValuePath) -> bool {
        self.stream_functions
            .is_some_and(|paths| paths.contains(path))
    }

    fn rename(&self, name: &VarName) -> Option<&VarName> {
        self.renames?.get(name)
    }

    fn syntax_only(&self) -> bool {
        true
    }
}

pub(crate) fn rename_tree(
    cursor: ParsedExprRef<'_>,
    names: &BTreeMap<VarName, VarName>,
    builder: &mut ParsedExprBuilder,
) -> Result<ParsedExprId, DsrvSourceError> {
    let scope = SyntaxRewrite {
        stream_functions: None,
        renames: Some(names),
    };
    rewrite_subtree(
        cursor,
        &scope,
        builder,
        &mut Vec::new(),
        &mut Vec::new(),
        None,
    )
}

struct EmptyBindings;
impl ExpansionBindings for EmptyBindings {
    fn function(&self, _: &ValuePath) -> Option<FunctionDefinition<'_>> {
        None
    }
    fn constant(&self, _: &ValuePath) -> Option<&super::environment::TypedConstant> {
        None
    }
}

/// One inlined body as a tree of its own, which a caller can copy.
pub(crate) fn inline_expression(
    cursor: ParsedExprRef<'_>,
    scope: &dyn ExpansionBindings,
    bound: impl IntoIterator<Item = VarName>,
) -> Result<ParsedExpr, DsrvSourceError> {
    let mut builder = ParsedExprBuilder::with_capacity(cursor.subtree_ids().len());
    let mut active = Vec::new();
    let mut bound = bound.into_iter().collect();
    let root = rewrite_subtree(cursor, scope, &mut builder, &mut active, &mut bound, None)?;
    let forest = builder
        .finish_forest([root])
        .map_err(DsrvSourceError::from)?;
    Ok(forest.into_roots().next().expect("one body makes one tree"))
}

/// Copy a subtree into the builder, inlining any call to a def as it goes.
///
/// The builder requires a node's children to be the trailing roots, so this
/// descends: each child is allocated immediately before its parent, and an
/// inlined call allocates its lambda before its arguments because the
/// function is `Apply`'s first child.
fn rewrite_subtree(
    cursor: ParsedExprRef<'_>,
    scope: &dyn ExpansionBindings,
    builder: &mut ParsedExprBuilder,
    active: &mut Vec<VarName>,
    bound: &mut Vec<VarName>,
    stamp: Option<Stamp>,
) -> Result<ParsedExprId, DsrvSourceError> {
    rewrite_node(cursor, scope, builder, active, bound, stamp)
        .map_err(|error| error.with_span(parsed::span_of(cursor)))
}

fn rewrite_node(
    cursor: ParsedExprRef<'_>,
    scope: &dyn ExpansionBindings,
    builder: &mut ParsedExprBuilder,
    active: &mut Vec<VarName>,
    bound: &mut Vec<VarName>,
    stamp: Option<Stamp>,
) -> Result<ParsedExprId, DsrvSourceError> {
    let rename = |name| {
        (!bound.contains(name))
            .then(|| scope.rename(name))
            .flatten()
    };
    let renamed = match cursor.kind() {
        ParsedExprKind::Var(name) => rename(name).map(|name| ParsedExprKind::Var(name.clone())),
        ParsedExprKind::SIndex(name, offset) => {
            rename(name).map(|name| ParsedExprKind::SIndex(name.clone(), offset.clone()))
        }
        _ => None,
    };
    if let Some(kind) = renamed {
        return Ok(builder.alloc(kind, Stamp::place(stamp, cursor)));
    }
    if !scope.syntax_only() {
        let duration = match cursor.kind() {
            ParsedExprKind::DurationLiteral(seconds) => Some(*seconds),
            ParsedExprKind::Neg(value) => match cursor.child(*value).kind() {
                ParsedExprKind::DurationLiteral(seconds) => Some(-*seconds),
                _ => None,
            },
            _ => None,
        };
        if let Some(seconds) = duration {
            let mut literal = ParsedExprBuilder::with_capacity(3);
            let origin = parsed::origin_of(cursor);
            let factory = literal.alloc(
                ParsedExprKind::ModuleItem(ValuePath::new(
                    [
                        ModuleName::new("std").unwrap(),
                        ModuleName::new("time").unwrap(),
                    ]
                    .into(),
                    VarName::from("seconds"),
                )),
                origin.clone(),
            );
            let argument = literal.alloc(ParsedExprKind::Val(seconds.into()), origin.clone());
            let root = literal.alloc(
                ParsedExprKind::Apply(factory, [argument].into()),
                ParsedOrigin {
                    duration_seconds: Some(seconds),
                    ..origin
                },
            );
            let literal = literal.finish(root).expect("duration factory tree");
            return rewrite_subtree(literal.as_ref(), scope, builder, active, bound, stamp);
        }
    }

    let path_of = |node: ParsedExprRef<'_>| match node.kind() {
        ParsedExprKind::Var(name) if !bound.contains(name) => Some(ValuePath::local(name.clone())),
        ParsedExprKind::ModuleItem(path) => Some(path.clone()),
        _ => None,
    };
    if let ParsedExprKind::Apply(function, arguments) = cursor.kind()
        && let Some(path) = path_of(cursor.child(*function))
        && scope.stream_function(&path)
    {
        let arguments = arguments
            .iter()
            .map(|argument| {
                rewrite_subtree(
                    cursor.child(*argument),
                    scope,
                    builder,
                    active,
                    bound,
                    stamp,
                )
            })
            .collect::<Result<EcoVec<_>, _>>()?;
        let path = TypePath::new(
            path.module().iter().cloned().collect(),
            TypeName::new(path.name().name()).expect("a stream function name"),
        );
        return Ok(builder.alloc(
            ParsedExprKind::StreamFunctionCall(arguments, path, 0),
            Stamp::place(stamp, cursor),
        ));
    }
    if !scope.syntax_only()
        && let Some(path) = path_of(cursor)
        && scope.stream_function(&path)
        && (!path.module().is_empty() || !scope.is_stream_value(path.name()))
    {
        return Err(StreamError::MisplacedStreamFunctionCall {
            stream_function: path.to_string(),
            construct: "a function value or callback",
            span: parsed::span_of(cursor),
        }
        .into());
    }
    // A bare name a binder introduced is that binder's, not a def's: a
    // lambda parameter, a pattern's name, or a def's own parameter called as
    // a function is the value bound there. This is the rule a constant
    // follows below, and the two agree by using the same `bound` names.
    if let ParsedExprKind::Apply(function, arguments) = cursor.kind()
        && let ParsedExprKind::Var(name) = cursor.child(*function).kind()
        && !bound.contains(name)
        && scope.function(&ValuePath::local(name.clone())).is_some()
    {
        let name = name.clone();
        let arguments = arguments.clone();
        return inline_local_call(
            &name, cursor, &arguments, scope, builder, active, bound, stamp,
        );
    }
    if let ParsedExprKind::Apply(function, arguments) = cursor.kind()
        && let ParsedExprKind::ModuleItem(path) = cursor.child(*function).kind()
        && !scope.syntax_only()
    {
        let path = path.clone();
        let arguments = arguments.clone();
        let def = scope
            .function(&path)
            .ok_or_else(|| ResolutionError::UnknownFunction {
                name: path.to_string(),
            })?;
        let named = path.to_string();
        let guard = if matches!(def.body, FunctionBody::Source { .. }) {
            if active.contains(path.name()) {
                return Err(FunctionError::Recursive { name: named }.into());
            }
            Some(path.name().clone())
        } else {
            None
        };
        return build_inlined_call(
            &def, guard, named, cursor, &arguments, scope, builder, active, bound, stamp,
        );
    }
    // A constant is a value, not a fresh literal: retain its declared type
    // in an internal ascription at the name's source location.
    {
        if let ParsedExprKind::Var(name) = cursor.kind()
            && !bound.contains(name)
            && let Some(value) = scope.constant(&ValuePath::local(name.clone()))
        {
            let origin = Stamp::place(stamp, cursor);
            let literal = builder.alloc(ParsedExprKind::Val(value.literal.clone()), origin.clone());
            return Ok(builder.alloc(
                ParsedExprKind::Constant(literal, value.typ.as_ref().clone().into()),
                origin,
            ));
        }
        if let ParsedExprKind::ModuleItem(path) = cursor.kind()
            && let Some(value) = scope.constant(path)
        {
            let origin = Stamp::place(stamp, cursor);
            let literal = builder.alloc(ParsedExprKind::Val(value.literal.clone()), origin.clone());
            return Ok(builder.alloc(
                ParsedExprKind::Constant(literal, value.typ.as_ref().clone().into()),
                origin,
            ));
        }
        if let ParsedExprKind::SIndex(variable, offset) = cursor.kind() {
            let span = parsed::span_of(cursor);
            if !bound.contains(variable)
                && scope
                    .constant(&ValuePath::local(variable.clone()))
                    .is_some()
            {
                return Err(ConstantError::Indexed {
                    name: variable.to_string(),
                    span,
                }
                .into());
            }
            if let parsed::SourceOffset::Named(path) = offset {
                let found = if path.module().is_empty() {
                    // A binder's name is not a constant here either, so an
                    // offset written with a shadowed name stands unfolded and
                    // is refused where offsets are resolved.
                    (!bound.contains(path.name()))
                        .then(|| scope.constant(path))
                        .flatten()
                } else {
                    scope.constant(path)
                };
                if let Some(value) = found {
                    let offset = constant_to_offset(&value.literal, path, span)?;
                    return Ok(builder.alloc(
                        ParsedExprKind::SIndex(
                            variable.clone(),
                            parsed::SourceOffset::Literal(offset),
                        ),
                        Stamp::place(stamp, cursor),
                    ));
                }
            }
        }
    }
    if let ParsedExprKind::Lambda(parameters, body) = cursor.kind() {
        let count = bound.len();
        bound.extend(parameters.iter().map(|(name, _)| name.clone()));
        let body = rewrite_subtree(cursor.child(*body), scope, builder, active, bound, stamp)?;
        bound.truncate(count);
        return Ok(builder.alloc(
            ParsedExprKind::Lambda(parameters.clone(), body),
            Stamp::place(stamp, cursor),
        ));
    }
    if let ParsedExprKind::Match(scrutinee, arms, shape) = cursor.kind() {
        let scrutinee = rewrite_subtree(
            cursor.child(*scrutinee),
            scope,
            builder,
            active,
            bound,
            stamp,
        )?;
        let mut source_arms = arms.iter();
        let mut grafted_arms = EcoVec::new();
        for arm in shape {
            let count = bound.len();
            bound.extend(arm.pattern.bound_names());
            for _ in 0..arm.children() {
                let child = source_arms.next().expect("match shape covers its children");
                grafted_arms.push(rewrite_subtree(
                    cursor.child(*child),
                    scope,
                    builder,
                    active,
                    bound,
                    stamp,
                )?);
            }
            bound.truncate(count);
        }
        return Ok(builder.alloc(
            ParsedExprKind::Match(scrutinee, grafted_arms, shape.clone()),
            Stamp::place(stamp, cursor),
        ));
    }
    if let ParsedExprKind::Matches(scrutinee, guard, pattern) = cursor.kind() {
        let scrutinee = rewrite_subtree(
            cursor.child(*scrutinee),
            scope,
            builder,
            active,
            bound,
            stamp,
        )?;
        let count = bound.len();
        bound.extend(pattern.bound_names());
        let guard = guard
            .iter()
            .map(|child| {
                rewrite_subtree(cursor.child(*child), scope, builder, active, bound, stamp)
            })
            .collect::<Result<EcoVec<_>, _>>()?;
        bound.truncate(count);
        return Ok(builder.alloc(
            ParsedExprKind::Matches(scrutinee, guard, pattern.clone()),
            Stamp::place(stamp, cursor),
        ));
    }
    let mut grafted = Vec::new();
    for child in cursor.child_ids() {
        grafted.push(rewrite_subtree(
            cursor.child(child),
            scope,
            builder,
            active,
            bound,
            stamp,
        )?);
    }
    let mut kind = cursor.kind().clone();
    let mut next = grafted.into_iter();
    kind.for_each_child_id_mut(|child| {
        *child = next.next().expect("one grafted child per child id");
    });
    Ok(builder.alloc(kind, Stamp::place(stamp, cursor)))
}

/// The number an offset's constant stands for, which must be a count.
fn constant_to_offset(
    value: &crate::lang::dsrv::ast::SyntaxLiteral,
    path: &ValuePath,
    span: crate::lang::dsrv::span::Span,
) -> Result<u64, DsrvSourceError> {
    match value {
        crate::lang::dsrv::ast::SyntaxLiteral::Int(offset) if *offset >= 0 => Ok(*offset as u64),
        _ => Err(ConstantError::Offset {
            name: path.to_string(),
            span,
        }
        .into()),
    }
}

/// Build `(\p… -> body)(a…)` for a call to a def named without a qualifier.
fn inline_local_call(
    name: &VarName,
    call: ParsedExprRef<'_>,
    arguments: &EcoVec<ParsedExprId>,
    scope: &dyn ExpansionBindings,
    builder: &mut ParsedExprBuilder,
    active: &mut Vec<VarName>,
    bound: &mut Vec<VarName>,
    stamp: Option<Stamp>,
) -> Result<ParsedExprId, DsrvSourceError> {
    let def = scope
        .function(&ValuePath::local(name.clone()))
        .expect("the caller matched on it");
    // Only a source def can recurse during preparation: a completed table
    // entry already has all its calls replaced with their bodies.
    if matches!(def.body, FunctionBody::Source { .. }) && active.contains(name) {
        return Err(FunctionError::Recursive {
            name: name.to_string(),
        }
        .into());
    }
    build_inlined_call(
        &def,
        (matches!(def.body, FunctionBody::Source { .. })).then(|| name.clone()),
        name.to_string(),
        call,
        arguments,
        scope,
        builder,
        active,
        bound,
        stamp,
    )
}

/// Build `(\p… -> body)(a…)` once the def is in hand.
#[allow(clippy::too_many_arguments)]
fn build_inlined_call(
    def: &FunctionDefinition<'_>,
    guard: Option<VarName>,
    named: String,
    call: ParsedExprRef<'_>,
    arguments: &EcoVec<ParsedExprId>,
    scope: &dyn ExpansionBindings,
    builder: &mut ParsedExprBuilder,
    active: &mut Vec<VarName>,
    bound: &mut Vec<VarName>,
    stamp: Option<Stamp>,
) -> Result<ParsedExprId, DsrvSourceError> {
    if def.parameters.len() != arguments.len() {
        return Err(FunctionError::Arity {
            name: named,
            expected: def.parameters.len(),
            found: arguments.len(),
        }
        .into());
    }
    // The lambda and application stand for the call itself.
    let at_call = Stamp::place(stamp, call);

    // `Apply`'s first child is the function, so the lambda is allocated
    // before the arguments. A prepared body takes this call's span
    // throughout, while retaining the location where it was written.
    let (expr, inner, body_scope): (_, _, &dyn ExpansionBindings) = match def.body {
        FunctionBody::Source { expr, .. } => (expr, stamp, scope),
        FunctionBody::Inlined {
            expr,
            source,
            lexical,
        } => (
            expr,
            Some(Stamp {
                span: at_call.span,
                definition: source,
                lexical: Some(lexical),
            }),
            &EmptyBindings,
        ),
    };
    if let Some(guard) = &guard {
        active.push(guard.clone());
    }
    let mut body_bound = def
        .parameters
        .iter()
        .map(|(name, _)| name.clone())
        .collect();
    let body = rewrite_subtree(expr, body_scope, builder, active, &mut body_bound, inner)?;
    if guard.is_some() {
        active.pop();
    }
    let lambda = call_lambda(def, &at_call, body, builder);
    let mut grafted = EcoVec::new();
    for argument in arguments {
        grafted.push(rewrite_subtree(
            call.child(*argument),
            scope,
            builder,
            active,
            bound,
            stamp,
        )?);
    }
    Ok(finish_call(def, &at_call, lambda, grafted, builder))
}

fn call_lambda(
    def: &FunctionDefinition<'_>,
    at_call: &ParsedOrigin,
    body: ParsedExprId,
    builder: &mut ParsedExprBuilder,
) -> ParsedExprId {
    let parameters: EcoVec<(VarName, Option<SourceType>)> = def
        .parameters
        .iter()
        .map(|(parameter, ty)| (parameter.clone(), def.ascription(ty)))
        .collect();
    // The parameters and their types were written with the body, so the
    // lambda binding them is read where the body is, though it stands at
    // the call.
    builder.alloc(
        ParsedExprKind::Lambda(parameters, body),
        ParsedOrigin {
            definition: def.body.source().map(|source| {
                let start = def
                    .parameters
                    .first()
                    .map_or(def.result.span.start, |(_, ty)| ty.span.start);
                SourceSite::new(source, Span::new(start, def.result.span.end))
            }),
            lexical: def.body.owner().or(at_call.lexical),
            generic_def: (!def.type_parameters.is_empty()).then(|| {
                crate::lang::dsrv::ast::AstShared::new(
                    crate::lang::dsrv::syntax::parsed::GenericFunctionSignature {
                        type_parameters: def.type_parameters.clone(),
                        parameters: def.parameters.iter().map(|(_, ty)| ty.clone()).collect(),
                        result: def.result.clone(),
                    },
                )
            }),
            ..at_call.clone()
        },
    )
}

pub(crate) fn foreign_call_lambda(
    def: &FunctionDefinition<'_>,
    at_call: &ParsedOrigin,
    builder: &mut ParsedExprBuilder,
) -> Result<ParsedExprId, DsrvSourceError> {
    let FunctionBody::Inlined {
        expr,
        source,
        lexical,
    } = def.body
    else {
        unreachable!("an instantiation uses only prepared definitions");
    };
    let stamp = Stamp {
        span: at_call.span,
        definition: source,
        lexical: Some(lexical),
    };
    let mut bound = def
        .parameters
        .iter()
        .map(|(name, _)| name.clone())
        .collect();
    let body = rewrite_subtree(
        expr,
        &EmptyBindings,
        builder,
        &mut Vec::new(),
        &mut bound,
        Some(stamp),
    )?;
    Ok(call_lambda(def, at_call, body, builder))
}

pub(crate) fn finish_call(
    def: &FunctionDefinition<'_>,
    at_call: &ParsedOrigin,
    lambda: ParsedExprId,
    grafted: EcoVec<ParsedExprId>,
    builder: &mut ParsedExprBuilder,
) -> ParsedExprId {
    let mut call_origin = at_call.clone();
    call_origin.definition = def.body.source().map(|source| SourceSite {
        source,
        span: def.result.span,
    });
    let call = builder.alloc(ParsedExprKind::Apply(lambda, grafted), call_origin);
    match def.ascription(&def.result) {
        Some(result) => builder.alloc(
            ParsedExprKind::Ascribe(call, result),
            ParsedOrigin {
                definition: def.body.source().map(|source| SourceSite {
                    source,
                    span: def.result.span,
                }),
                lexical: def.body.owner().or(at_call.lexical),
                ..at_call.clone()
            },
        ),
        None => call,
    }
}
