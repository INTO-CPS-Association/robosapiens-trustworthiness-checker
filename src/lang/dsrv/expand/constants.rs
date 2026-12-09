//! Check and fold a single constant initializer using the ordinary expression pipeline.

use std::collections::BTreeMap;

use contiguous_tree::{TreeCursor, TreeCursorExt};

use crate::VarName;
use crate::core::{StreamType, Value};
use crate::lang::dsrv::ast::{AstShared, DsrvAstError, ExprBuilder, ExprKind, SyntaxLiteral};
use crate::lang::dsrv::source::SourceContext;
use crate::lang::dsrv::source_map::{SourceId, SourceMap};
use crate::lang::dsrv::syntax::parsed::{self, ParsedExprKind, ParsedExprRef};
use crate::lang::dsrv::type_checker::check_and_elaborate_expression;

use super::environment::{ExpansionBindings, LexicalContext};
use super::stream_functions;
use super::{DsrvSourceError, inline, language};
use crate::lang::dsrv::errors::{ConstantError, ResolutionError};

/// Check the constant subset before traversing module-level dependencies.
pub(crate) fn check_initializer(body: ParsedExprRef<'_>) -> Result<(), DsrvSourceError> {
    for node in body.postorder() {
        if let Some(construct) = unsupported(node.kind()) {
            return Err(ConstantError::NotConstant {
                construct,
                span: parsed::span_of(node),
            }
            .into());
        }
    }
    Ok(())
}

/// Resolve, check, elaborate and evaluate an initializer at its declared type.
pub(crate) fn fold_constant(
    name: &VarName,
    body: ParsedExprRef<'_>,
    expected: &StreamType,
    bindings: &dyn ExpansionBindings,
    environment: &LexicalContext,
    source: Option<SourceId>,
    origins: Option<&SourceMap>,
) -> Result<SyntaxLiteral, DsrvSourceError> {
    stream_functions::refuse_uses(body, "a `const`")?;
    let span = parsed::span_of(body);
    let inlined = inline::inline_expression(body, bindings, [])?;
    check_initializer(inlined.as_ref())?;
    let mut builder = ExprBuilder::with_capacity(inlined.as_ref().subtree_ids().len());
    let root = crate::lang::dsrv::expand::build_expression(
        inlined.as_ref(),
        &mut builder,
        environment,
        source,
        origins,
    )?;
    let expr = builder.finish(root).map_err(DsrvAstError::from)?;
    if let Some(key) = expr.as_ref().duplicate_field() {
        return Err(DsrvAstError::DuplicateExpressionField { field: key.clone() }.into());
    }
    let language = environment.context.language();
    for node in expr.as_ref().postorder() {
        let written = node
            .source_context()
            .map_or(language, SourceContext::language);
        let locate = |error: DsrvSourceError| super::locate_expression(error, node, origins);
        language::check_node_experiments(node, written).map_err(|error| locate(error.into()))?;
        language::check_node_dialect(node, language.dialect())
            .map_err(|error| locate(error.into()))?;
    }
    // Any remaining name refers to a stream or is undeclared.
    if let Some(free) = expr.as_ref().free_variables().into_iter().next() {
        let at = expr
            .as_ref()
            .postorder()
            .find(|node| matches!(node.kind(), ExprKind::Var(name) if *name == free))
            .map_or(span, |node| node.span());
        return Err(ResolutionError::UnknownConstant {
            name: free.name().to_string(),
            span: at,
        }
        .into());
    }

    let checked =
        check_and_elaborate_expression(expr, expected, &AstShared::new(BTreeMap::new()), origins)
            .discard_warnings()
            .map_err(|errors| ConstantError::Check { errors, span })
            .map_err(|error| DsrvSourceError::from(error).in_constant(name))?;

    let value = crate::semantics::untimed_dsrv::atemporal::eval_atemporal(
        checked.expr().as_ref(),
        &BTreeMap::new(),
    )
    .map_err(|error| ConstantError::Evaluation {
        source: anyhow::Error::new(error),
        span,
    })?;
    literal_of(value, Some(expected)).map_err(|message| {
        DsrvSourceError::from(ConstantError::Value { message, span }).in_constant(name)
    })
}

fn unsupported(kind: &ParsedExprKind) -> Option<&'static str> {
    Some(match kind {
        ParsedExprKind::SIndex(..) => "a stream offset",
        ParsedExprKind::Dynamic(..) | ParsedExprKind::Defer(..) => "text supplied at runtime",
        ParsedExprKind::Update(..)
        | ParsedExprKind::Latch(..)
        | ParsedExprKind::Init(..)
        | ParsedExprKind::When(..)
        | ParsedExprKind::IsDefined(..)
        | ParsedExprKind::Default(..) => "a stream operation",
        _ => return None,
    })
}

/// The literal a checked body yields, retaining its expected container shape.
fn literal_of(value: Value, expected: Option<&StreamType>) -> Result<SyntaxLiteral, String> {
    Ok(match value {
        Value::Newtype(value) => {
            let Some(StreamType::Newtype(schema)) = expected else {
                return Err(format!("no type for newtype `{}`", value.brand()));
            };
            SyntaxLiteral::Newtype(
                schema.clone(),
                Box::new(literal_of(value.value().clone(), Some(schema.repr()))?),
            )
        }
        Value::List(values) => {
            let element = match expected {
                Some(StreamType::List(element)) => Some(element.as_ref()),
                _ => None,
            };
            SyntaxLiteral::List(
                values
                    .into_iter()
                    .map(|value| literal_of(value, element))
                    .collect::<Result<_, _>>()?,
            )
        }
        Value::Tuple(values) => {
            let types = match expected {
                Some(StreamType::Tuple(types)) => Some(types),
                _ => None,
            };
            SyntaxLiteral::Tuple(
                values
                    .into_iter()
                    .enumerate()
                    .map(|(i, value)| literal_of(value, types.and_then(|types| types.get(i))))
                    .collect::<Result<_, _>>()?,
            )
        }
        Value::Map(values) => {
            let fields = values
                .into_iter()
                .map(|(key, value)| {
                    let typ = match expected {
                        Some(StreamType::Map(element)) => Some(element.as_ref()),
                        Some(StreamType::Struct(fields, _)) => fields
                            .iter()
                            .find(|(name, _)| name == &key)
                            .map(|(_, typ)| typ),
                        _ => None,
                    };
                    Ok((key, literal_of(value, typ)?))
                })
                .collect::<Result<_, String>>()?;
            if matches!(expected, Some(StreamType::Struct(..))) {
                SyntaxLiteral::Struct(fields)
            } else {
                SyntaxLiteral::Map(fields)
            }
        }
        other => SyntaxLiteral::try_from(other).map_err(|error| error.to_string())?,
    })
}
