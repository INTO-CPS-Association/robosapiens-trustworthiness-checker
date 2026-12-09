//! Source failures classified independently of the stage that discovers them.

use std::{error::Error, fmt, path::PathBuf};

pub use super::expand::stream_error::StreamError;

use super::{
    ast::{DsrvAstError, ExprId},
    diagnostics::SemanticErrors,
    expand::language::LanguageError,
    modules::{ImportError, ModuleError, ModulePath, show_path},
    source::SourceResolveError,
    source_map::{
        ExprOrigin, ProvenanceError, SourceId, SourceLabel, SourceLocation, SourceMap, SourceSite,
    },
    span::Span,
};
use crate::VarName;

#[derive(Debug)]
pub struct DsrvSourceError {
    pub kind: DsrvSourceErrorKind,
    pub location: SourceLocation,
    pub context: Vec<ErrorContext>,
    span: Option<Span>,
}

#[derive(Debug, thiserror::Error)]
pub enum DsrvSourceErrorKind {
    #[error("{0}")]
    Read(#[source] SourceReadError),
    #[error("invalid package manifest {}: {source}", path.display())]
    Manifest {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
    #[error("invalid DSRV syntax: {0}")]
    Syntax(#[source] SyntaxError),
    #[error("invalid declaration: {0}")]
    Declaration(#[source] DeclarationError),
    #[error("invalid language settings: {0}")]
    Language(#[source] LanguageError),
    #[error("invalid module structure: {0}")]
    Module(#[source] ModuleError),
    #[error("name resolution failed: {0}")]
    Resolution(#[source] ResolutionError),
    #[error("invalid function use: {0}")]
    Function(#[source] FunctionError),
    #[error("invalid constant: {0}")]
    Constant(#[source] ConstantError),
    #[error("invalid source provenance: {0}")]
    Provenance(#[source] ProvenanceError),
    #[error("invalid internal representation: {0}")]
    Internal(#[source] InternalError),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErrorContext {
    Module {
        path: ModulePath,
        source: SourceLabel,
    },
    Function {
        name: VarName,
    },
    Constant {
        name: VarName,
    },
}

#[derive(Debug, thiserror::Error)]
#[error("reading {}: {source}", path.display())]
pub struct SourceReadError {
    pub path: PathBuf,
    #[source]
    pub source: std::io::Error,
}

/// A syntax failure. It displays as the parser's message and continues the
/// chain below it, so the message is not repeated as its own cause.
#[derive(Debug)]
pub struct SyntaxError {
    pub source: anyhow::Error,
    pub span: Option<Span>,
}

impl fmt::Display for SyntaxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.source.fmt(f)
    }
}

impl Error for SyntaxError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source.source()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DeclarationError {
    #[error("{0}")]
    Ast(#[source] DsrvAstError),
    #[error("{0}")]
    Alias(#[source] SourceResolveError),
}

#[derive(Debug, thiserror::Error)]
pub enum ResolutionError {
    #[error("{0}")]
    Source(#[source] SourceResolveError),
    #[error("`{name}` names no function")]
    UnknownFunction { name: String },
    #[error("`{name}` names no constant")]
    UnknownConstant { name: String, span: Span },
    #[error("`{tag}` is not a constructor of {ty}")]
    UnknownConstructor { tag: String, ty: String },
    #[error("an exported type cannot be resolved where it was declared: {name}")]
    UnknownExport { name: String },
    #[error("{name} is internal to its module and cannot be imported")]
    Inaccessible { name: String },
}

#[derive(Debug, thiserror::Error)]
pub enum FunctionError {
    #[error(transparent)]
    Stream(#[from] StreamError),

    #[error("`{name}` takes {expected} arguments, given {found}")]
    Arity {
        name: String,
        expected: usize,
        found: usize,
    },
    #[error("`{name}` is defined in terms of itself; a `def` may not recurse")]
    Recursive { name: String },
}

#[derive(Debug, thiserror::Error)]
pub enum ConstantError {
    #[error("a constant cannot be built from {construct}")]
    NotConstant { construct: &'static str, span: Span },
    #[error("`{name}` is defined in terms of itself; a `const` may not recurse")]
    Recursive { name: String },
    #[error("constant initializer does not type-check: {errors:?}")]
    Check { errors: SemanticErrors, span: Span },
    #[error("a constant could not be evaluated: {source}")]
    Evaluation {
        #[source]
        source: anyhow::Error,
        span: Span,
    },
    #[error("a constant could not be represented: {message}")]
    Value { message: String, span: Span },
    #[error("`{name}` is not a count, so it cannot be a stream offset")]
    Offset { name: String, span: Span },
    #[error("`{name}` is a constant, not a stream, so it has no history to index")]
    Indexed { name: String, span: Span },
}

#[derive(Debug, thiserror::Error)]
pub enum InternalError {
    #[error("invalid expression forest: {0}")]
    Forest(#[source] contiguous_tree::ForestError),
    #[error("invalid expression map: {0}")]
    ForestMap(#[source] contiguous_tree::ForestMapError),
    #[error("invalid tree conversion: {0}")]
    Transcode(#[source] contiguous_tree::TranscodeError<SourceResolveError, ExprId>),
}

impl DsrvSourceError {
    pub fn span(&self) -> Option<Span> {
        if let Some(site) = self.location.primary() {
            return Some(site.span());
        }
        if self.span.is_some() {
            return self.span;
        }
        match &self.kind {
            DsrvSourceErrorKind::Syntax(error) => error.span,
            DsrvSourceErrorKind::Declaration(DeclarationError::Ast(
                DsrvAstError::DuplicateEquation { duplicate, .. },
            )) => Some(*duplicate),
            DsrvSourceErrorKind::Declaration(DeclarationError::Alias(error))
            | DsrvSourceErrorKind::Resolution(ResolutionError::Source(error)) => match error {
                SourceResolveError::DuplicateAlias { span, .. }
                | SourceResolveError::UnknownAlias { span, .. }
                | SourceResolveError::UnknownModuleItem { span, .. }
                | SourceResolveError::UnknownOffset { span, .. }
                | SourceResolveError::IndexedTag { span, .. }
                | SourceResolveError::IndexedBinding { span, .. }
                | SourceResolveError::AliasArity { span, .. }
                | SourceResolveError::Union { span, .. }
                | SourceResolveError::AliasCycle { span, .. }
                | SourceResolveError::UnknownNewtypeOperation { span, .. }
                | SourceResolveError::NewtypeOperationArity { span, .. }
                | SourceResolveError::NewtypeRepresentation { span, .. }
                | SourceResolveError::NewtypeRuntimeText { span, .. } => Some(*span),
                SourceResolveError::InvalidName { .. }
                | SourceResolveError::ReservedName { .. } => None,
            },
            DsrvSourceErrorKind::Resolution(ResolutionError::UnknownConstant { span, .. }) => {
                Some(*span)
            }
            DsrvSourceErrorKind::Language(error) => match error {
                LanguageError::UnknownDialect { span, .. }
                | LanguageError::UnknownFeature { span, .. }
                | LanguageError::DuplicateHeader { span, .. }
                | LanguageError::HeaderAfterDeclaration { span, .. }
                | LanguageError::ExperimentsInCore { span }
                | LanguageError::NotCore { span, .. }
                | LanguageError::NeedsDistributed { span, .. }
                | LanguageError::CapitalisedName { span, .. }
                | LanguageError::NeedsExperiment { span, .. } => Some(*span),
                LanguageError::RequestConflict { .. } => None,
            },
            DsrvSourceErrorKind::Module(error) => error.span(),
            DsrvSourceErrorKind::Constant(error) => match error {
                ConstantError::NotConstant { span, .. }
                | ConstantError::Check { span, .. }
                | ConstantError::Evaluation { span, .. }
                | ConstantError::Value { span, .. }
                | ConstantError::Offset { span, .. }
                | ConstantError::Indexed { span, .. } => Some(*span),
                ConstantError::Recursive { .. } => None,
            },
            _ => None,
        }
    }

    /// Add a context frame unless the error already names it.
    fn within(mut self, frame: ErrorContext) -> Self {
        if !self.context.contains(&frame) {
            self.context.push(frame);
        }
        self
    }

    pub(crate) fn in_module(
        self,
        path: &[super::ast::imports::ModuleName],
        source: SourceLabel,
    ) -> Self {
        self.within(ErrorContext::Module {
            path: path.to_vec(),
            source,
        })
    }

    pub(crate) fn in_function(self, name: &VarName) -> Self {
        self.within(ErrorContext::Function { name: name.clone() })
    }

    pub(crate) fn in_constant(self, name: &VarName) -> Self {
        self.within(ErrorContext::Constant { name: name.clone() })
    }

    /// Locate the error in the archived file `source` and name the module
    /// that file holds.
    pub(crate) fn in_file(self, origins: &SourceMap, source: SourceId) -> Self {
        let file = origins.file(source).expect("an archived file");
        self.at_source(origins, source)
            .in_module(file.module(), file.label().clone())
    }

    pub(crate) fn at_source(self, origins: &SourceMap, source: SourceId) -> Self {
        match self.span() {
            Some(span) => self.at(Some(origins), Some(source), span, None),
            None => self,
        }
    }

    pub(crate) fn with_span(mut self, span: Span) -> Self {
        if self.span().is_none() {
            self.span = Some(span);
        }
        self
    }

    pub(crate) fn at(
        mut self,
        origins: Option<&SourceMap>,
        source: Option<SourceId>,
        span: Span,
        definition: Option<SourceSite>,
    ) -> Self {
        self = self.with_span(span);
        if self.location.is_unset()
            && let Some(origins) = origins
        {
            self.location = origins.locate(ExprOrigin::new(source, definition), span);
        }
        self
    }

    /// A type keeps its written span when its enclosing expression is inlined.
    pub(crate) fn at_annotation(
        self,
        origins: Option<&SourceMap>,
        source: Option<SourceId>,
        span: Span,
        definition: Option<SourceSite>,
    ) -> Self {
        let annotation = self.span();
        match definition {
            Some(site) => self.at(
                origins,
                source,
                span,
                Some(SourceSite::new(
                    site.source,
                    annotation.unwrap_or(site.span),
                )),
            ),
            None => self.at(origins, source, annotation.unwrap_or(span), None),
        }
    }
}

impl fmt::Display for DsrvSourceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.kind)?;
        if let Some(span) = self.span() {
            write!(f, " {}", self.location.describe(span))?;
        }
        for context in &self.context {
            match context {
                ErrorContext::Module { path, source } => {
                    write!(f, " (in {} from {source})", show_path(path))?
                }
                ErrorContext::Function { name } => write!(f, " (in function {name})")?,
                ErrorContext::Constant { name } => write!(f, " (in constant {name})")?,
            }
        }
        Ok(())
    }
}

impl Error for DsrvSourceError {
    // The message already includes the kind's, so the chain continues from
    // the kind's payload.
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.kind.source()
    }
}

impl From<DsrvSourceErrorKind> for DsrvSourceError {
    fn from(kind: DsrvSourceErrorKind) -> Self {
        Self {
            kind,
            location: SourceLocation::default(),
            context: Vec::new(),
            span: None,
        }
    }
}

macro_rules! source_error_from {
    ($($payload:ty => $kind:ident),* $(,)?) => {$ (
        impl From<$payload> for DsrvSourceError {
            fn from(error: $payload) -> Self { DsrvSourceErrorKind::$kind(error).into() }
        }
    )* };
}

source_error_from! {
    SourceReadError => Read, SyntaxError => Syntax, DeclarationError => Declaration,
    LanguageError => Language, ModuleError => Module, ResolutionError => Resolution,
    FunctionError => Function, ConstantError => Constant, ProvenanceError => Provenance,
    InternalError => Internal,
}

impl From<DsrvAstError> for DsrvSourceError {
    fn from(error: DsrvAstError) -> Self {
        match error {
            DsrvAstError::DuplicateEquation { .. }
            | DsrvAstError::DuplicateExpressionField { .. } => DeclarationError::Ast(error).into(),
            DsrvAstError::InvalidExpressionForest(error) => InternalError::Forest(error).into(),
            DsrvAstError::InvalidExpressionMap(error) => InternalError::ForestMap(error).into(),
        }
    }
}

impl From<SourceResolveError> for DsrvSourceError {
    fn from(error: SourceResolveError) -> Self {
        match error {
            SourceResolveError::InvalidName { .. }
            | SourceResolveError::ReservedName { .. }
            | SourceResolveError::DuplicateAlias { .. } => DeclarationError::Alias(error).into(),
            _ => ResolutionError::Source(error).into(),
        }
    }
}

impl From<ImportError> for DsrvSourceError {
    fn from(error: ImportError) -> Self {
        ModuleError::Import(error).into()
    }
}

impl From<contiguous_tree::ForestError> for DsrvSourceError {
    fn from(error: contiguous_tree::ForestError) -> Self {
        InternalError::Forest(error).into()
    }
}

impl From<contiguous_tree::ForestMapError> for DsrvSourceError {
    fn from(error: contiguous_tree::ForestMapError) -> Self {
        InternalError::ForestMap(error).into()
    }
}

impl From<contiguous_tree::TranscodeError<SourceResolveError, ExprId>> for DsrvSourceError {
    fn from(error: contiguous_tree::TranscodeError<SourceResolveError, ExprId>) -> Self {
        match error {
            contiguous_tree::TranscodeError::Convert(error) => error.into(),
            other => InternalError::Transcode(other).into(),
        }
    }
}
