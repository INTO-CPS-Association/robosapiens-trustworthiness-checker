//! Expand module-bound parsed syntax into the semantic specification.
//!
//! Module loading resolves language settings, namespaces and definition tables.
//! [`expand`] consumes that resolved environment: it inlines function calls and
//! substitutes constants, builds semantic declarations and expressions, assembles
//! the specification, then checks representation and dialect constraints.
//!
//! Expressions copied from definitions retain their definition-site settings and
//! bindings; argument subtrees retain the caller's context and source locations.
//! [`expand_expression`] applies the same transformations to runtime text.

use super::modules::ModuleBindings;
pub(crate) mod constants;
pub(crate) mod environment;
pub(crate) mod equation_where;
pub(crate) mod inline;
pub(crate) mod language;
pub(crate) mod stream_error;
pub(crate) mod stream_functions;

use std::collections::{BTreeMap, BTreeSet};

use ecow::EcoVec;

use super::ast::AstShared as Rc;
use super::ast::{
    Declaration, DsrvAstError, Expr, ExprBuilder, ExprId, ExprKind, ExprMetadata,
    StreamFunctionInstance, UnvalidatedDsrvSpecification,
};
use super::errors::DsrvSourceError;
use super::source::SourceType;
use super::source::{SourceContext, SourceResolveError};
use super::source_map::{ExprOrigin, ProvenanceError, SourceId, SourceMap};
use super::span::Span;
use super::syntax::parsed::{self, ParsedExprKind, ParsedExprRef};
use super::syntax::{ParsedDeclaration, ParsedExpr, ParsedSpecification, SourceAscription};
use crate::core::StreamType;
use crate::core::StreamTypeAscription;
use crate::lang::dsrv::ast::DsrvSpecification;
use contiguous_tree::TreeCursor as _;
use environment::{LexicalContext, LexicalId};
use language::Dialect;

/// A parsed specification's declarations, with names and types resolved.
pub(crate) struct ExpandedDeclarations {
    /// Holds every equation's expression.
    pub(crate) builder: ExprBuilder,
    /// In source order.
    pub(crate) declarations: EcoVec<Declaration>,
    /// Each equation's expression, in the order of the equations.
    pub(crate) roots: EcoVec<ExprId>,
    pub(crate) context: Rc<SourceContext>,
    pub(crate) instances: EcoVec<StreamFunctionInstance>,
}

impl SourceAscription {
    fn resolve(&self, context: &SourceContext) -> Result<StreamTypeAscription, SourceResolveError> {
        Ok(match self {
            Self::Unascribed => StreamTypeAscription::Unascribed,
            Self::Ascribed(ty) => StreamTypeAscription::Ascribed(context.resolve_type(ty)?),
        })
    }

    fn source_type(&self) -> Option<&SourceType> {
        match self {
            Self::Unascribed => None,
            Self::Ascribed(ty) => Some(ty),
        }
    }
}

/// Construct semantic declarations using an already resolved environment.
pub(crate) fn build_declarations(
    parsed: ParsedSpecification,
    environment: &LexicalContext,
) -> Result<ExpandedDeclarations, DsrvSourceError> {
    let LexicalContext { context, bindings } = environment.capture_lexical_context(None);
    let archive = Rc::clone(&parsed.origins);
    debug_assert!(
        parsed
            .source()
            .is_none_or(|source| archive.file(source).is_some()),
        "a parsed file is expanded against the archive that holds it"
    );
    let language = context.language().clone();
    if let Some(bindings) = &bindings {
        check_provenance(bindings, parsed.source().map(|_| archive.as_ref()))?;
    }
    // A call to a def becomes an immediate lambda application before any
    // name is resolved, which is where the pipeline puts inlining.
    let parsed = equation_where::lower(parsed, &language)?;
    let parsed = inline::inline_specification(parsed, environment)?;
    let declared = parsed
        .declarations()
        .iter()
        .filter_map(|declaration| match declaration {
            ParsedDeclaration::Input(name, Some(ty), _)
            | ParsedDeclaration::Output(name, Some(ty), _, _)
            | ParsedDeclaration::Aux(name, Some(ty), _, _) => {
                context.resolve_type(ty).ok().map(|ty| (name.clone(), ty))
            }
            _ => None,
        })
        .collect();
    let mut instantiator =
        stream_functions::Instantiator::new(bindings.as_deref(), &context, declared);
    let mut instances = EcoVec::new();
    let mut result_types = BTreeMap::new();
    let (expressions, parsed_declarations, source) = parsed.into_parts();
    let mut builder = ExprBuilder::with_capacity(expressions.nodes().count());
    let mut roots = expressions.into_roots();
    let mut declarations = EcoVec::new();
    let mut equation_roots = EcoVec::new();
    for declaration in &parsed_declarations {
        let (construct, name, span) = match declaration {
            ParsedDeclaration::Input(name, _, span) => ("the input", name, span),
            ParsedDeclaration::Output(name, _, _, span) => ("the output", name, span),
            ParsedDeclaration::Aux(name, _, _, span) => ("the auxiliary stream", name, span),
            ParsedDeclaration::Equation(name, _, span) => ("the stream", name, span),
            _ => continue,
        };
        language::check_declared_name(construct, &name.name(), *span, &language).map_err(
            |error| DsrvSourceError::from(error).at(Some(&archive), source, *span, None),
        )?;
    }
    for declaration in parsed_declarations {
        let resolved = match declaration {
            ParsedDeclaration::Input(name, ty, span) => Declaration::Input {
                name,
                annotation: resolve_annotation(ty.as_ref(), &context, &archive, source, span)?,
                span,
            },
            // A one-line definition declares the stream, then defines it:
            // two declarations sharing the line's span.
            ParsedDeclaration::Output(name, ty, definition, span) => {
                declarations.push(Declaration::Output {
                    name: name.clone(),
                    annotation: resolve_annotation(ty.as_ref(), &context, &archive, source, span)?,
                    span,
                });
                if definition.is_none() {
                    continue;
                }
                let expression = roots.next().expect("each definition owns one parsed root");
                Equations {
                    builder: &mut builder,
                    declarations: &mut declarations,
                    roots: &mut equation_roots,
                    instances: &mut instances,
                    result_types: &mut result_types,
                    environment,
                    source,
                    origins: &archive,
                }
                .expand(name, expression.as_ref(), span, &mut instantiator)?;
                continue;
            }
            ParsedDeclaration::Aux(name, ty, definition, span) => {
                declarations.push(Declaration::Aux {
                    name: name.clone(),
                    annotation: resolve_annotation(ty.as_ref(), &context, &archive, source, span)?,
                    span,
                });
                if definition.is_none() {
                    continue;
                }
                let expression = roots.next().expect("each definition owns one parsed root");
                Equations {
                    builder: &mut builder,
                    declarations: &mut declarations,
                    roots: &mut equation_roots,
                    instances: &mut instances,
                    result_types: &mut result_types,
                    environment,
                    source,
                    origins: &archive,
                }
                .expand(name, expression.as_ref(), span, &mut instantiator)?;
                continue;
            }
            ParsedDeclaration::Equation(name, _, span) => {
                let expression = roots.next().expect("each equation owns one parsed root");
                Equations {
                    builder: &mut builder,
                    declarations: &mut declarations,
                    roots: &mut equation_roots,
                    instances: &mut instances,
                    result_types: &mut result_types,
                    environment,
                    source,
                    origins: &archive,
                }
                .expand(name, expression.as_ref(), span, &mut instantiator)?;
                continue;
            }
            ParsedDeclaration::Alias(alias) => Declaration::TypeAlias {
                name: alias.name,
                span: alias.span,
            },
            declaration @ (ParsedDeclaration::Def { .. } | ParsedDeclaration::Const { .. }) => {
                for _ in 0..declaration.root_count() {
                    roots.next().expect("each expression owns a parsed root");
                }
                continue;
            }
            ParsedDeclaration::EquationScope { .. } => unreachable!("where clauses were lowered"),
            // The header is expanded into the source context, not kept.
            ParsedDeclaration::Language(..)
            | ParsedDeclaration::Use { .. }
            | ParsedDeclaration::Mod { .. } => continue,
        };
        declarations.push(resolved);
    }
    // A use site that declared no type for its stream takes the stream function's
    // declared result.
    for declaration in declarations.make_mut() {
        if let Declaration::Output {
            name, annotation, ..
        }
        | Declaration::Aux {
            name, annotation, ..
        } = declaration
            && annotation.is_none()
            && let Some(ty) = result_types.get(&*name)
        {
            *annotation = Some(ty.clone());
        }
    }
    Ok(ExpandedDeclarations {
        builder,
        declarations,
        roots: equation_roots,
        context,
        instances,
    })
}

/// The destination for equations created from one use.
struct Equations<'a> {
    builder: &'a mut ExprBuilder,
    declarations: &'a mut EcoVec<Declaration>,
    roots: &'a mut EcoVec<ExprId>,
    instances: &'a mut EcoVec<StreamFunctionInstance>,
    result_types: &'a mut BTreeMap<crate::VarName, StreamType>,
    environment: &'a LexicalContext,
    source: Option<SourceId>,
    origins: &'a SourceMap,
}

impl Equations<'_> {
    fn push(
        &mut self,
        name: crate::VarName,
        expression: ParsedExprRef<'_>,
        span: Span,
    ) -> Result<(), DsrvSourceError> {
        self.roots.push(build_expression(
            expression,
            self.builder,
            self.environment,
            self.source,
            Some(self.origins),
        )?);
        self.declarations.push(Declaration::Equation { name, span });
        Ok(())
    }

    fn expand(
        &mut self,
        name: crate::VarName,
        expression: ParsedExprRef<'_>,
        span: Span,
        instantiator: &mut stream_functions::Instantiator<'_>,
    ) -> Result<(), DsrvSourceError> {
        let Some(instance) = instantiator.instantiate(&name, expression)? else {
            return self.push(name, expression, span);
        };
        self.push(name.clone(), instance.result.as_ref(), span)?;
        if let Some(ty) = instance.result_type {
            self.result_types.insert(name, ty);
        }
        for generated in instance.generated {
            self.declarations.push(Declaration::Aux {
                name: generated.name.clone(),
                annotation: generated.annotation,
                span,
            });
            self.push(generated.name, generated.expression.as_ref(), span)?;
        }
        self.instances.extend(instance.instances);
        Ok(())
    }
}

/// Refuse to inline defs whose provenance `target` cannot address.
///
/// A located expansion takes definition sites from `bindings`'s defs, so
/// they must be IDs of the archive the result will be located against, or
/// of one it was derived from. Grafting them anywhere else would name the
/// wrong file; they are never silently dropped. An unlocated expansion
/// keeps no provenance at all, so it grafts from anywhere.
fn check_provenance(
    bindings: &ModuleBindings,
    target: Option<&SourceMap>,
) -> Result<(), ProvenanceError> {
    match (target, bindings.archive()) {
        (Some(target), Some(defs)) if !target.resolves(defs) => {
            Err(ProvenanceError::ForeignArchive)
        }
        _ => Ok(()),
    }
}

/// Resolve a declared stream's annotation, refusing a type its file did not
/// opt into.
/// Resolve a declaration's annotation, locating a failure at the type, or
/// at the declaration `span` when the failure has no span of its own.
fn resolve_annotation(
    ty: Option<&SourceType>,
    context: &SourceContext,
    origins: &SourceMap,
    source: Option<SourceId>,
    span: Span,
) -> Result<Option<StreamType>, DsrvSourceError> {
    let Some(ty) = ty else { return Ok(None) };
    let resolve = || -> Result<StreamType, DsrvSourceError> {
        language::check_type_experiments(ty, context.language())?;
        Ok(context.resolve_type(ty)?)
    };
    resolve()
        .map(Some)
        .map_err(|error| error.at_annotation(Some(origins), source, span, None))
}

/// The lexical environment each node of one tree is expanded in.
///
/// A node belongs to the text it sits in unless it was inlined from a def
/// of another module, in which case it records the environment that def
/// was written in: its names resolve in that module's namespace, and its
/// syntax is judged by that module's header.
struct Environments {
    root: LexicalContext,
    inlined: BTreeMap<LexicalId, LexicalContext>,
}

impl Environments {
    fn new(expression: ParsedExprRef<'_>, environment: &LexicalContext) -> Self {
        use contiguous_tree::TreeCursorExt;
        let mut inlined = BTreeMap::new();
        for node in expression.postorder() {
            if let Some(id) = parsed::origin_of(node).lexical {
                inlined
                    .entry(id)
                    .or_insert_with(|| environment.capture_lexical_context(Some(id)));
            }
        }
        Self {
            root: environment.capture_lexical_context(None),
            inlined,
        }
    }

    fn of(&self, node: ParsedExprRef<'_>) -> &LexicalContext {
        parsed::origin_of(node)
            .lexical
            .and_then(|id| self.inlined.get(&id))
            .unwrap_or(&self.root)
    }
}

fn describe_module(module: &str) -> String {
    if module.is_empty() {
        "the root module".to_owned()
    } else {
        format!("module {module}")
    }
}

/// The newtype a constructor's qualifier names, if it names one.
pub(super) fn newtype_target(
    context: &SourceContext,
    qualifier: &crate::lang::dsrv::ast::imports::TypePath,
) -> Option<crate::lang::dsrv::ast::NewtypeTarget> {
    use crate::lang::dsrv::ast::NewtypeTarget;
    if let Some(StreamType::Newtype(schema)) = context.get(qualifier) {
        return Some(NewtypeTarget::Instance(schema.clone()));
    }
    let declaration = context.generic().get(qualifier)?;
    let stem = declaration.kind.newtype_stem()?;
    Some(NewtypeTarget::Generic {
        stem: stem.clone(),
        arity: declaration.parameters.len(),
    })
}

fn permit_newtype_operation(
    lexical: &LexicalContext,
    operation: &crate::lang::dsrv::ast::NewtypeOperation,
    span: Span,
) -> Result<(), SourceResolveError> {
    let owner = crate::core::stem_module(operation.target.stem());
    let bindings = lexical.bindings.as_deref();
    if bindings.is_some_and(ModuleBindings::is_runtime_text) {
        return Err(SourceResolveError::NewtypeRuntimeText {
            operation: operation.to_string().into(),
            span,
        });
    }
    let writer = bindings.map_or("", ModuleBindings::module_name);
    if writer == owner {
        Ok(())
    } else {
        Err(SourceResolveError::NewtypeRepresentation {
            operation: operation.to_string().into(),
            owner: describe_module(owner).into(),
            writer: describe_module(writer).into(),
            span,
        })
    }
}

/// The types written inside an expression — a lambda parameter's, and the
/// result a `dynamic` or `defer` ascribes — are checked before the tree is
/// converted, so the conversion itself only resolves names. Each is checked
/// against the settings of the module that wrote it.
fn check_expression_types(
    expression: ParsedExprRef<'_>,
    environments: &Environments,
    origins: Option<&SourceMap>,
    source: Option<SourceId>,
) -> Result<(), DsrvSourceError> {
    use contiguous_tree::TreeCursorExt;
    for node in expression.postorder() {
        let context = &environments.of(node).context;
        let origin = parsed::origin_of(node);
        let locate =
            |error: DsrvSourceError| error.at(origins, source, origin.span, origin.definition);
        language::check_parsed_node_experiments(node, context.language())
            .map_err(|error| locate(error.into()))?;
        if let Some(field) = node.kind().duplicate_key() {
            return Err(locate(
                DsrvAstError::DuplicateExpressionField {
                    field: field.clone(),
                }
                .into(),
            ));
        }
        let types: Vec<&SourceType> = match node.kind() {
            ParsedExprKind::Lambda(parameters, _) => {
                for (name, _) in parameters {
                    language::check_declared_name(
                        "the lambda parameter",
                        &name.name(),
                        parsed::span_of(node),
                        context.language(),
                    )
                    .map_err(|error| locate(error.into()))?;
                }
                parameters
                    .iter()
                    .filter_map(|(_, ty)| ty.as_ref())
                    .collect()
            }
            ParsedExprKind::Dynamic(_, ascription, _) | ParsedExprKind::Defer(_, ascription, _) => {
                ascription.source_type().into_iter().collect()
            }
            ParsedExprKind::Cast(_, target) | ParsedExprKind::Ascribe(_, target) => vec![target],
            // The constant type was validated in its declaring module.
            ParsedExprKind::Constant(..) => continue,
            _ => continue,
        };
        for ty in types {
            language::check_type_experiments(ty, context.language()).map_err(|error| {
                DsrvSourceError::from(error).at_annotation(
                    origins,
                    source,
                    origin.span,
                    origin.definition,
                )
            })?;
        }
    }
    Ok(())
}

/// Consume module-bound syntax and its environment as separate arguments.
pub(crate) fn expand(
    parsed: ParsedSpecification,
    environment: LexicalContext,
) -> Result<DsrvSpecification, DsrvSourceError> {
    let origins = Rc::clone(&parsed.origins);
    let expanded = build_declarations(parsed, &environment)?;
    finish_specification(expanded, origins)
}

fn finish_specification(
    expanded: ExpandedDeclarations,
    archive: Rc<SourceMap>,
) -> Result<DsrvSpecification, DsrvSourceError> {
    let ExpandedDeclarations {
        builder,
        declarations,
        roots,
        context,
        instances,
    } = expanded;
    let mut specification = assemble_specification(builder, declarations, roots)?;
    specification.source_context = context;
    specification.stream_function_instances = instances;
    specification.origins = archive;
    for (_, expression) in specification.roots() {
        check_indexed_streams(expression, Some(&specification.origins))?;
    }
    let language = specification.source_context.language().clone();
    for node in specification.nodes() {
        // Syntax is authorised by the header of the module that wrote it;
        // admission is the program's.
        let written = node
            .source_context()
            .map_or(&language, SourceContext::language);
        let locate =
            |error: DsrvSourceError| locate_expression(error, node, Some(&specification.origins));
        language::check_node_experiments(node, written).map_err(|error| locate(error.into()))?;
        language::check_node_dialect(node, language.dialect())
            .map_err(|error| locate(error.into()))?;
    }
    if language.dialect() == Dialect::Core {
        // A Core file is accepted only if it is Core throughout.
        for node in specification.nodes() {
            language::check_core_node(node).map_err(|error| {
                locate_expression(error.into(), node, Some(&specification.origins))
            })?;
        }
        specification = language::CoreDsrvSpecification::check(specification)?.into_specification();
    }
    Ok(specification)
}

/// Only a declared stream has a history, so a name a lambda or pattern binds,
/// which includes a def's parameter once the def is inlined, cannot be indexed.
fn check_indexed_streams(
    expression: crate::lang::dsrv::ast::ExprRef<'_>,
    origins: Option<&SourceMap>,
) -> Result<(), DsrvSourceError> {
    match expression.indexed_binding() {
        Some((name, node)) => Err(locate_expression(
            SourceResolveError::IndexedBinding {
                name: name.name().into(),
                span: node.span(),
            }
            .into(),
            node,
            origins,
        )),
        None => Ok(()),
    }
}

fn locate_expression(
    error: DsrvSourceError,
    node: crate::lang::dsrv::ast::ExprRef<'_>,
    origins: Option<&SourceMap>,
) -> DsrvSourceError {
    let origin = node.origin();
    error.at(origins, origin.source, node.span(), origin.definition)
}

/// Expand one parsed expression against an existing namespace, as `dynamic`
/// and `defer` sources are.
///
/// `located` names the archive the result is located against and the file
/// of that archive the text is; without it the result is unlocated.
pub(crate) fn expand_expression(
    parsed: &ParsedExpr,
    lexical: &LexicalContext,
    located: Option<(&SourceMap, SourceId)>,
) -> Result<Expr, DsrvSourceError> {
    let context = &lexical.context;
    if let Some(bindings) = &lexical.bindings {
        check_provenance(bindings, located.map(|(archive, _)| archive))?;
    }
    {
        use contiguous_tree::TreeCursorExt;
        for node in parsed.as_ref().postorder() {
            language::check_parsed_node_experiments(node, context.language())?;
        }
    }
    // Runtime expression source may call a def, so it is inlined first, exactly as a
    // file's own expressions are.
    let inlined = inline::inline_expression(parsed.as_ref(), lexical, [])?;
    let parsed = &inlined;
    let mut builder = ExprBuilder::with_capacity(parsed.as_ref().subtree_ids().len());
    let root = build_expression(
        parsed.as_ref(),
        &mut builder,
        lexical,
        located.map(|(_, source)| source),
        located.map(|(archive, _)| archive),
    )?;
    let expr = builder.finish(root).map_err(DsrvAstError::from)?;
    if let Some(key) = expr.as_ref().duplicate_field() {
        return Err(DsrvAstError::DuplicateExpressionField { field: key.clone() }.into());
    }
    check_indexed_streams(expr.as_ref(), located.map(|(archive, _)| archive))?;
    {
        use contiguous_tree::TreeCursorExt;
        let language = context.language();
        for node in expr.as_ref().postorder() {
            let written = node
                .source_context()
                .map_or(language, SourceContext::language);
            let locate = |error: DsrvSourceError| {
                locate_expression(error, node, located.map(|(archive, _)| archive))
            };
            language::check_node_experiments(node, written)
                .map_err(|error| locate(error.into()))?;
            language::check_node_dialect(node, language.dialect())
                .map_err(|error| locate(error.into()))?;
        }
    }
    if context.language().dialect() == Dialect::Core {
        // Runtime sources of a Core specification stay within Core.
        use contiguous_tree::TreeCursorExt;
        language::is_core_fragment(expr.as_ref()).map_err(|error| {
            let error = DsrvSourceError::from(error);
            match expr
                .as_ref()
                .postorder()
                .find(|node| language::check_core_node(*node).is_err())
            {
                Some(node) => locate_expression(error, node, located.map(|(archive, _)| archive)),
                None => error,
            }
        })?;
    }
    Ok(expr)
}

/// Assemble the specification from its declarations and the expressions of
/// its equations, given in the order of the equations. See the module
/// documentation, "Assembling the specification".
pub(crate) fn assemble_specification(
    builder: ExprBuilder,
    declarations: EcoVec<Declaration>,
    roots: EcoVec<ExprId>,
) -> Result<DsrvSpecification, DsrvAstError> {
    let mut inputs = BTreeSet::new();
    let mut outputs = BTreeSet::new();
    let mut aux_vars = Vec::with_capacity(declarations.len());
    let mut type_annotations = BTreeMap::new();

    for declaration in &declarations {
        let (name, annotation) = match declaration {
            Declaration::Input {
                name, annotation, ..
            } => {
                inputs.insert(name.clone());
                (name, annotation)
            }
            Declaration::Output {
                name, annotation, ..
            } => {
                outputs.insert(name.clone());
                (name, annotation)
            }
            Declaration::Aux {
                name, annotation, ..
            } => {
                aux_vars.push(name.clone());
                (name, annotation)
            }
            Declaration::Equation { .. } | Declaration::TypeAlias { .. } => continue,
        };
        if let Some(annotation) = annotation {
            type_annotations.insert(name.clone(), annotation.clone());
        }
    }

    let expressions = builder.finish_forest(roots)?;
    UnvalidatedDsrvSpecification::new(
        inputs,
        outputs,
        aux_vars,
        expressions,
        declarations.into_iter().collect(),
        type_annotations,
    )
    .validate()
}

/// All child IDs come from the generic transcode's destination mapping.
/// A conversion failure rolls back the destination builder's allocation.
///
/// `source` is the archived file the tree's spans are in. Without one the
/// tree is unlocated, and definition sites are not kept either.
///
pub(crate) fn build_expression(
    expression: ParsedExprRef<'_>,
    builder: &mut ExprBuilder,
    environment: &LexicalContext,
    source: Option<SourceId>,
    origins: Option<&SourceMap>,
) -> Result<ExprId, DsrvSourceError> {
    stream_functions::refuse_uses(expression, "an expression")?;
    let environments = Environments::new(expression, environment);
    check_expression_types(expression, &environments, origins, source)?;
    let mut failure_origin = None;
    builder
        .try_transcode(expression, |node| {
            use ParsedExprKind::*;
            let origin = parsed::origin_of(node.cursor());
            let annotation = matches!(
                node.cursor().kind(),
                Cast(..) | Ascribe(..) | Constant(..) | Lambda(..) | Dynamic(..) | Defer(..)
            );
            let lexical = environments.of(node.cursor());
            let context = &lexical.context;
            let metadata = ExprMetadata {
                span: origin.span,
                origin: ExprOrigin::new(source, source.and(origin.definition)),
                lexical: Some(lexical.clone()),
                generic_def: origin.generic_def.clone(),
                duration_seconds: origin.duration_seconds,
            };
            let kind = (|| -> Result<_, SourceResolveError> {
                Ok(match node.cursor().kind() {
                    If(a, b, c) => ExprKind::If(*node.child(*a), *node.child(*b), *node.child(*c)),
                    // Folding replaces a named offset with the number its
                    // constant stands for, so one reaching here named none.
                    SIndex(name, _)
                        if context.language().has(language::Feature::TaggedUnions)
                            && language::is_tag_name(&name.name()) =>
                    {
                        return Err(SourceResolveError::IndexedTag {
                            name: name.name().into(),
                            span: metadata.span,
                        });
                    }
                    SIndex(name, offset) => match offset {
                        parsed::SourceOffset::Literal(offset) => {
                            ExprKind::SIndex(name.clone(), *offset)
                        }
                        parsed::SourceOffset::Named(path) => {
                            return Err(SourceResolveError::UnknownOffset {
                                name: path.to_string().into(),
                                span: metadata.span,
                            });
                        }
                    },
                    Val(value) => ExprKind::Val(value.clone()),
                    DurationLiteral(_) => {
                        unreachable!("duration literals lower through their factory")
                    }
                    StreamFunctionCall(..) => {
                        unreachable!("stream uses were refused before conversion")
                    }
                    BinOp(a, b, op) => ExprKind::BinOp(*node.child(*a), *node.child(*b), *op),
                    Cast(value, target) => {
                        ExprKind::Cast(*node.child(*value), context.resolve_type(target)?)
                    }
                    Ascribe(value, target) | Constant(value, target) => {
                        ExprKind::Ascribe(*node.child(*value), context.resolve_type(target)?)
                    }
                    Trunc(value) => ExprKind::Trunc(*node.child(*value)),
                    Floor(value) => ExprKind::Floor(*node.child(*value)),
                    Ceil(value) => ExprKind::Ceil(*node.child(*value)),
                    Round(value) => ExprKind::Round(*node.child(*value)),
                    // Case decides: in a file that took on tagged unions, a
                    // capitalised name is a tag whose union elaboration settles,
                    // not a name expansion could resolve.
                    Var(name)
                        if context.language().has(language::Feature::TaggedUnions)
                            && language::is_tag_name(&name.name()) =>
                    {
                        ExprKind::Constructor(EcoVec::new(), name.name().into(), None)
                    }
                    Var(name) => ExprKind::Var(name.clone()),
                    // Inlining replaces a qualified value with the def it names,
                    // so one reaching here named none.
                    ModuleItem(path) => {
                        return Err(SourceResolveError::UnknownModuleItem {
                            name: path.to_string().into(),
                            span: metadata.span,
                        });
                    }
                    Match(scrutinee, arms, shape) => ExprKind::Match(
                        *node.child(*scrutinee),
                        arms.iter().map(|id| *node.child(*id)).collect(),
                        shape.clone(),
                    ),
                    Matches(scrutinee, guard, pattern) => ExprKind::Matches(
                        *node.child(*scrutinee),
                        guard.iter().map(|id| *node.child(*id)).collect(),
                        pattern.clone(),
                    ),
                    Constructor(payload, tag, Some(qualifier))
                        if let Some(target) = newtype_target(context, qualifier) =>
                    {
                        use crate::lang::dsrv::ast::{NewtypeOperation, NewtypeOperationKind};
                        let Some(kind) = NewtypeOperationKind::from_name(tag) else {
                            return Err(SourceResolveError::UnknownNewtypeOperation {
                                name: format!("{qualifier}::{tag}").into(),
                                span: metadata.span,
                            });
                        };
                        let operation = NewtypeOperation {
                            kind,
                            written: qualifier.clone(),
                            target,
                        };
                        let [value] = payload.as_slice() else {
                            return Err(SourceResolveError::NewtypeOperationArity {
                                operation: operation.to_string().into(),
                                span: metadata.span,
                            });
                        };
                        permit_newtype_operation(lexical, &operation, metadata.span)?;
                        ExprKind::Newtype(*node.child(*value), operation)
                    }
                    Constructor(payload, tag, qualifier) => ExprKind::Constructor(
                        payload.iter().map(|id| *node.child(*id)).collect(),
                        tag.clone(),
                        qualifier.clone(),
                    ),
                    Dynamic(a, ty, scope) => {
                        ExprKind::Dynamic(*node.child(*a), ty.resolve(context)?, scope.clone())
                    }
                    Defer(a, ty, scope) => {
                        ExprKind::Defer(*node.child(*a), ty.resolve(context)?, scope.clone())
                    }
                    Update(a, b) => ExprKind::Update(*node.child(*a), *node.child(*b)),
                    Default(a, b) => ExprKind::Default(*node.child(*a), *node.child(*b)),
                    IsDefined(a) => ExprKind::IsDefined(*node.child(*a)),
                    When(a) => ExprKind::When(*node.child(*a)),
                    Latch(a, b) => ExprKind::Latch(*node.child(*a), *node.child(*b)),
                    Init(a, b) => ExprKind::Init(*node.child(*a), *node.child(*b)),
                    Not(a) => ExprKind::Not(*node.child(*a)),
                    Neg(a) => ExprKind::Neg(*node.child(*a)),
                    Lambda(params, body) => ExprKind::Lambda(
                        params
                            .iter()
                            .map(|(name, ty)| {
                                let ascription = match ty {
                                    Some(ty) => {
                                        StreamTypeAscription::Ascribed(context.resolve_type(ty)?)
                                    }
                                    None => StreamTypeAscription::Unascribed,
                                };
                                Ok((name.clone(), ascription))
                            })
                            .collect::<Result<_, SourceResolveError>>()?,
                        *node.child(*body),
                    ),
                    Apply(a, args) => ExprKind::Apply(
                        *node.child(*a),
                        args.iter().map(|id| *node.child(*id)).collect(),
                    ),
                    Fix(a) => ExprKind::Fix(*node.child(*a)),
                    Partial(a, args) => ExprKind::Partial(
                        *node.child(*a),
                        args.iter().map(|id| *node.child(*id)).collect(),
                    ),
                    List(items) => {
                        ExprKind::List(items.iter().map(|id| *node.child(*id)).collect())
                    }
                    Tuple(items) => {
                        ExprKind::Tuple(items.iter().map(|id| *node.child(*id)).collect())
                    }
                    LIndex(a, b) => ExprKind::LIndex(*node.child(*a), *node.child(*b)),
                    LAppend(a, b) => ExprKind::LAppend(*node.child(*a), *node.child(*b)),
                    LConcat(a, b) => ExprKind::LConcat(*node.child(*a), *node.child(*b)),
                    LHead(a) => ExprKind::LHead(*node.child(*a)),
                    LTail(a) => ExprKind::LTail(*node.child(*a)),
                    LLen(a) => ExprKind::LLen(*node.child(*a)),
                    LMap(a, b) => ExprKind::LMap(*node.child(*a), *node.child(*b)),
                    LFilter(a, b) => ExprKind::LFilter(*node.child(*a), *node.child(*b)),
                    LFold(a, b, c) => {
                        ExprKind::LFold(*node.child(*a), *node.child(*b), *node.child(*c))
                    }
                    Map(fields) => ExprKind::Map(
                        fields
                            .iter()
                            .map(|(key, id)| (key.clone(), *node.child(*id)))
                            .collect::<EcoVec<_>>()
                            .into(),
                    ),
                    Struct(fields) => ExprKind::Struct(
                        fields
                            .iter()
                            .map(|(key, id)| (key.clone(), *node.child(*id)))
                            .collect::<EcoVec<_>>()
                            .into(),
                    ),
                    ObjectLiteral(fields) => ExprKind::ObjectLiteral(
                        fields
                            .iter()
                            .map(|(key, id)| (key.clone(), *node.child(*id)))
                            .collect::<EcoVec<_>>()
                            .into(),
                    ),
                    StructUpdate(values, fields) => ExprKind::StructUpdate(
                        values.iter().map(|id| *node.child(*id)).collect(),
                        fields.clone(),
                    ),
                    MGet(a, key) => ExprKind::MGet(*node.child(*a), key.clone()),
                    SGet(a, key) => ExprKind::SGet(*node.child(*a), key.clone()),
                    MInsert(a, key, b) => {
                        ExprKind::MInsert(*node.child(*a), key.clone(), *node.child(*b))
                    }
                    MRemove(a, key) => ExprKind::MRemove(*node.child(*a), key.clone()),
                    MHasKey(a, key) => ExprKind::MHasKey(*node.child(*a), key.clone()),
                    Sin(a) => ExprKind::Sin(*node.child(*a)),
                    Cos(a) => ExprKind::Cos(*node.child(*a)),
                    Tan(a) => ExprKind::Tan(*node.child(*a)),
                    Abs(a) => ExprKind::Abs(*node.child(*a)),
                    MonitoredAt(name, location) => {
                        ExprKind::MonitoredAt(name.clone(), location.clone())
                    }
                    Dist(a, b) => ExprKind::Dist(a.clone(), b.clone()),
                })
            })()
            .map_err(|error| {
                failure_origin = Some((origin.span, origin.definition, annotation));
                error
            })?;
            Ok::<_, SourceResolveError>((kind, metadata))
        })
        .map_err(|error| {
            let error = DsrvSourceError::from(error);
            match failure_origin {
                Some((span, definition, true)) => {
                    error.at_annotation(origins, source, span, definition)
                }
                Some((span, definition, false)) => error.at(origins, source, span, definition),
                None => error,
            }
        })
}
