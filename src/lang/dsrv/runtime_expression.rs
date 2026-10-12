//! Environments for expressions supplied at run time to `dynamic` and `defer`.
//!
//! Every runtime checks such source when it arrives and refuses source that
//! does not check, whether evaluation then consults the types or not. Source
//! is parsed in the context of the node it was supplied to and may call the
//! same defs the module that wrote that node could. Checking uses the concrete
//! type and environment elaboration gave that node. For a node inlined from a library's def, that is the
//! library's context and defs, not its caller's.
//!
//! Checked text is elaborated before it runs, as a specification is, so a
//! literal checking typed `Float` is a `Float`.
//!
//! Warnings proved while checking such text are discarded: runtime expression source has
//! no channel to present them on, so a runtime sees only whether the text
//! checked.
//!
//! Sites prepared from a specification share its complete source map. New
//! runtime text is archived alongside those files while parsed and checked;
//! nested sites share that extended map. Errors own the files they name.
//! Source retention is not part of a site's semantic identity.

#[cfg(test)]
use contiguous_tree::TreeCursorExt;

use crate::core::StreamType;
use crate::core::{RuntimeCapabilities, UnsupportedRuntimeConstruct};
use crate::lang::dsrv::ast::{AstShared, CheckedExpr, Expr, ExprArena, ExprKind, ExprRef};
use crate::lang::dsrv::diagnostics::SemanticErrors;
use crate::lang::dsrv::expand::environment::LexicalContext;
use crate::lang::dsrv::modules::ModuleBindings;
use crate::lang::dsrv::source::SourceContext;
use crate::lang::dsrv::source_map::{RUNTIME_EXPRESSION_LABEL, SourceFile, SourceLabel, SourceMap};
use crate::lang::dsrv::type_checker::{StreamTypes, check_and_elaborate_expression};
use crate::lang::dsrv::{errors::DsrvSourceError, parser::parse_expr_with_lexical_context};

/// The type and environment runtime expression source is checked against: what elaboration
/// gave the `dynamic` or `defer` node the text was supplied to.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RuntimeExpressionTyping {
    pub(crate) environment: AstShared<StreamTypes>,
    pub(crate) expected: StreamType,
}

/// How text supplied to one `dynamic` or `defer` node is accepted.
#[derive(Clone, Debug, Default)]
pub(crate) struct RuntimeExpressionSite {
    lexical: LexicalContext,
    /// Absent only for internal unchecked syntax. Executable source requires typing.
    typing: Option<RuntimeExpressionTyping>,
    /// The complete source map shared by sites of this specification.
    /// `None` for unlocated source.
    sources: Option<AstShared<SourceMap>>,
}

/// Where a site was written is presentation: it is not compared.
impl PartialEq for RuntimeExpressionSite {
    fn eq(&self, other: &Self) -> bool {
        self.lexical == other.lexical && self.typing == other.typing
    }
}

/// Sparse, arena-bound environments for `dynamic` and `defer` occurrences.
pub(crate) type RuntimeExpressionSites =
    contiguous_tree::SparseNodeAnnotations<ExprArena, RuntimeExpressionSite>;

#[derive(Clone)]
pub(crate) struct UntypedExpr {
    expr: Expr,
    sites: AstShared<RuntimeExpressionSites>,
}

impl UntypedExpr {
    pub(crate) fn new(expr: Expr, sites: AstShared<RuntimeExpressionSites>) -> Self {
        Self { expr, sites }
    }

    pub(crate) fn expr(&self) -> &Expr {
        &self.expr
    }

    pub(crate) fn site(&self, node: ExprRef<'_>) -> RuntimeExpressionSite {
        self.sites.site(node).clone()
    }

    pub(crate) fn sites(&self) -> &AstShared<RuntimeExpressionSites> {
        &self.sites
    }
}

/// Why a runtime expression was refused.
#[derive(Debug, thiserror::Error)]
pub(crate) enum RuntimeExpressionError {
    #[error("runtime expression {text:?} does not parse: {error}")]
    Parse {
        text: String,
        #[source]
        error: DsrvSourceError,
    },
    #[error("runtime expression {text:?} failed type checking: {errors:?}")]
    TypeCheck {
        text: String,
        errors: SemanticErrors,
    },
    #[error("runtime expression {text:?} has no concrete checking environment")]
    MissingTyping { text: String },
    #[error("runtime expression {text:?} is unsupported: {error}")]
    Unsupported {
        text: String,
        #[source]
        error: UnsupportedRuntimeConstruct,
    },
}

impl RuntimeExpressionSite {
    /// Environment for supplied source, checked against `typing`.
    pub(crate) fn new(lexical: LexicalContext, typing: Option<RuntimeExpressionTyping>) -> Self {
        // Supplied text uses the node's bindings, but was not written by
        // the node's module.
        let LexicalContext { context, bindings } = lexical;
        let bindings = bindings.map(|bindings| {
            if bindings.is_runtime_text() {
                bindings
            } else {
                AstShared::new(bindings.for_runtime_text())
            }
        });
        Self {
            lexical: LexicalContext { context, bindings },
            typing,
            sources: None,
        }
    }

    /// This site, sharing the source map its text is located against.
    pub(crate) fn with_sources(mut self, sources: AstShared<SourceMap>) -> Self {
        self.sources = Some(sources);
        self
    }

    /// This site without its source map, as a cache that outlives the
    /// occurrence keeps it: a reused template must not locate later text at
    /// the occurrence that first compiled it.
    pub(crate) fn without_sources(&self) -> Self {
        Self {
            sources: None,
            ..self.clone()
        }
    }

    /// The source map this site shares.
    #[cfg(test)]
    pub(crate) fn sources(&self) -> Option<&AstShared<SourceMap>> {
        self.sources.as_ref()
    }

    pub(crate) fn unlocated(root: ExprRef<'_>) -> Self {
        Self::new(root.metadata().lexical.clone().unwrap_or_default(), None)
    }

    pub(crate) fn context(&self) -> &SourceContext {
        &self.lexical.context
    }

    pub(crate) fn bindings(&self) -> Option<&ModuleBindings> {
        self.lexical.bindings.as_deref()
    }

    pub(crate) fn typing(&self) -> Option<&RuntimeExpressionTyping> {
        self.typing.as_ref()
    }

    pub(crate) fn same_lexical_environment(&self, other: &Self) -> bool {
        self.lexical == other.lexical
    }

    /// Parse `text` without locating it, for inspecting what it expands to.
    #[cfg(test)]
    pub(crate) fn parse(&self, text: &str) -> Result<Expr, RuntimeExpressionError> {
        Ok(self.parse_located(text)?.0)
    }

    /// Parse `text`, archived beside this site's source files. The
    /// expression's IDs are the returned archive's, which is `None` for an
    /// unlocated site.
    fn parse_located(
        &self,
        text: &str,
    ) -> Result<(Expr, Option<AstShared<SourceMap>>), RuntimeExpressionError> {
        let located = self.sources.as_ref().map(|sources| {
            let (supplied, local) = SourceMap::single(SourceFile::new(
                SourceLabel::Supplied(RUNTIME_EXPRESSION_LABEL.into()),
                Vec::new(),
                text,
            ));
            let (archive, remap) = sources.merge(&supplied);
            let source = remap.id(local).expect("a merge keeps every file it adds");
            (AstShared::new(archive), source)
        });
        let expr = parse_expr_with_lexical_context(
            text,
            self.lexical.clone(),
            located
                .as_ref()
                .map(|(archive, source)| (archive.as_ref(), *source)),
        )
        .map_err(|error| RuntimeExpressionError::Parse {
            text: text.to_owned(),
            error,
        })?;
        Ok((expr, located.map(|(archive, _)| archive)))
    }

    #[cfg(test)]
    pub(crate) fn parse_unchecked(
        &self,
        text: &str,
    ) -> Result<UntypedExpr, RuntimeExpressionError> {
        let (expr, sources) = self.parse_located(text)?;
        let sites = prepare_site_table(
            expr.sparse_annotations_builder(),
            expr.as_ref().postorder(),
            sources.as_ref(),
            |_| None,
        );
        Ok(UntypedExpr::new(expr, AstShared::new(sites)))
    }

    fn check(
        &self,
        text: &str,
        expr: Expr,
        sources: Option<&SourceMap>,
    ) -> Result<CheckedExpr, RuntimeExpressionError> {
        let typing = self
            .typing
            .as_ref()
            .ok_or_else(|| RuntimeExpressionError::MissingTyping {
                text: text.to_owned(),
            })?;
        let checked =
            check_and_elaborate_expression(expr, &typing.expected, &typing.environment, sources);
        // Runtime expression source has nowhere to present warnings.
        checked
            .discard_warnings()
            .map_err(|errors| RuntimeExpressionError::TypeCheck {
                text: text.to_owned(),
                errors,
            })
    }

    /// Parse and check `text`, giving the prepared expression a runtime evaluates.
    pub(crate) fn parse_and_check(
        &self,
        text: &str,
    ) -> Result<CheckedExpr, RuntimeExpressionError> {
        let (expr, sources) = self.parse_located(text)?;
        self.check(text, expr, sources.as_deref())
            .map(|checked| checked.prepare_sites_with(sources.as_ref()))
    }

    pub(crate) fn parse_and_check_for(
        &self,
        text: &str,
        capabilities: RuntimeCapabilities,
        runtime: &'static str,
    ) -> Result<CheckedExpr, RuntimeExpressionError> {
        let checked = self.parse_and_check(text)?;
        admit_expression(checked.as_ref().expr(), text, capabilities, runtime)?;
        Ok(checked)
    }

    #[cfg(test)]
    pub(crate) fn parse_unchecked_for(
        &self,
        text: &str,
        capabilities: RuntimeCapabilities,
        runtime: &'static str,
    ) -> Result<UntypedExpr, RuntimeExpressionError> {
        let expression = self.parse_unchecked(text)?;
        admit_expression(expression.expr().as_ref(), text, capabilities, runtime)?;
        Ok(expression)
    }
}

fn admit_expression(
    expression: ExprRef<'_>,
    text: &str,
    capabilities: RuntimeCapabilities,
    runtime: &'static str,
) -> Result<(), RuntimeExpressionError> {
    let Some(requirement) =
        crate::lang::dsrv::ast::requirements::first_unsupported_construct(expression, capabilities)
    else {
        return Ok(());
    };
    Err(RuntimeExpressionError::Unsupported {
        text: text.to_owned(),
        error: UnsupportedRuntimeConstruct {
            requirement,
            runtime,
        },
    })
}

/// Prepare runtime-expression sites sharing the complete source map.
pub(crate) fn prepare_site_table<'arena>(
    mut builder: contiguous_tree::SparseNodeAnnotationsBuilder<ExprArena, RuntimeExpressionSite>,
    nodes: impl IntoIterator<Item = ExprRef<'arena>>,
    sources: Option<&AstShared<SourceMap>>,
    typing: impl Fn(ExprRef<'arena>) -> Option<RuntimeExpressionTyping>,
) -> RuntimeExpressionSites {
    for node in nodes {
        if is_runtime_expression(node) {
            let lexical = node.metadata().lexical.clone().unwrap_or_default();
            let mut site = RuntimeExpressionSite::new(lexical, typing(node));
            if let Some(sources) = sources {
                if let Some(token) = site.bindings().and_then(ModuleBindings::archive) {
                    assert!(
                        sources.resolves(token),
                        "a site's defs belong to the source map it is prepared against"
                    );
                }
                site = site.with_sources(AstShared::clone(sources));
            }
            builder
                .insert(node, site)
                .expect("runtime-expression node belongs to its expression storage");
        }
    }
    builder.finish()
}

pub(crate) fn is_runtime_expression(node: ExprRef<'_>) -> bool {
    matches!(node.kind(), ExprKind::Dynamic(..) | ExprKind::Defer(..))
}

#[cfg(test)]
mod tests;
