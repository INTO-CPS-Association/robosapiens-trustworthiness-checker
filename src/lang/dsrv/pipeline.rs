//! Language pipeline from DSRV source to a prepared and checked specification ready for the
//! semantics/runtime.
//!
//! Stages run in this order, stopping at the first failure:
//!
//! | # | Stage | Result and guarantee |
//! |---|---|---|
//! | 1 | Syntax ([`syntax`]) | Parsed declarations and expressions. |
//! | 2 | Module loading ([`super::modules`]) | Parsed root and resolved environment: namespaces, settings and definition tables ready. |
//! | 3 | Expansion ([`expand`]) | [`DsrvSpecification`]: type names resolved, constants folded and `def` calls inlined. |
//! | 4 | Validation ([`validation`]) | [`ValidatedDsrvSpecification`]: declarations, bindings and runtime scopes valid. |
//! | 5 | Type checking ([`type_checker`]) | [`CheckedDsrvSpecification`]: a concrete type for every expression node. |
//! | 6 | Elaboration ([`elaborate`]) | [`ElaboratedDsrvSpecification`]: execution rewrites applied and runtime-expression sites prepared. |
//!
//! Syntax and expansion failures return `Err`. The later stages report through a
//! [`SemanticAnalysisReport`]: the validation or type-checking result and any warnings, which
//! the command line and the LSP present.

use std::str::FromStr;

use super::{
    ast::{CheckedDsrvSpecification, DsrvSpecification, Expr, ValidatedDsrvSpecification},
    diagnostics::{SemanticAnalysisReport, SemanticResult},
    elaborate::{self, ElaboratedDsrvSpecification},
    errors::DsrvSourceError,
    expand::{self, environment::LexicalContext, language::Dialect},
    modules::{ModuleCollector, ModuleSources},
    source_map::{STRING_LABEL, SourceId, SourceLabel, SourceMap},
    syntax, type_checker, validation,
};

#[cfg(test)]
use std::cell::Cell;

#[cfg(test)]
thread_local! {
    static PIPELINE_COUNTS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
}

#[cfg(test)]
pub(crate) fn reset_test_pipeline_counts() {
    PIPELINE_COUNTS.with(|counts| counts.set((0, 0)));
}

#[cfg(test)]
pub(crate) fn test_pipeline_counts() -> (usize, usize) {
    PIPELINE_COUNTS.with(Cell::get)
}

#[cfg(test)]
fn record_parse() {
    PIPELINE_COUNTS.with(|counts| {
        let (parse, check) = counts.get();
        counts.set((parse + 1, check));
    });
}

#[cfg(test)]
fn record_check() {
    PIPELINE_COUNTS.with(|counts| {
        let (parse, check) = counts.get();
        counts.set((parse, check + 1));
    });
}

/// Build an expanded, unchecked specification from source.
pub(super) fn parse_and_expand_specification(
    source: &str,
    label: SourceLabel,
    requested_dialect: Option<Dialect>,
) -> Result<DsrvSpecification, DsrvSourceError> {
    let sources = ModuleCollector::with_label(source, label)?.finish_string()?;
    sources.expand(requested_dialect)
}

impl ModuleSources {
    /// Resolve and expand the collected modules into an unchecked specification.
    pub fn expand(
        self,
        requested_dialect: Option<Dialect>,
    ) -> Result<DsrvSpecification, DsrvSourceError> {
        let (parsed, environment) = super::modules::load(self, requested_dialect)?;
        let origins = parsed.origins.clone();
        let source = parsed.source();
        expand::expand(parsed, environment).map_err(|error| match source {
            Some(id) => error.in_file(&origins, id),
            None => error,
        })
    }
}

impl DsrvSpecification {
    /// Establish declaration, binding and runtime-scope invariants.
    pub fn validate(self) -> SemanticResult<ValidatedDsrvSpecification> {
        validation::validate(self)
    }

    /// Validate and type-check, reporting inferred types and warnings.
    pub fn check(self) -> SemanticAnalysisReport<CheckedDsrvSpecification> {
        #[cfg(test)]
        record_check();
        match self.validate() {
            Ok(validated) => type_checker::type_check(validated),
            Err(errors) => SemanticAnalysisReport::new(Err(errors), Vec::new()),
        }
    }
}

impl ValidatedDsrvSpecification {
    /// Type-check a validated specification and report warnings.
    pub fn check(self) -> SemanticAnalysisReport<CheckedDsrvSpecification> {
        #[cfg(test)]
        record_check();
        type_checker::type_check(self)
    }
}

impl CheckedDsrvSpecification {
    /// Produce the execution tree and prepare its runtime-expression sites.
    pub fn elaborate(self) -> ElaboratedDsrvSpecification {
        elaborate::elaborate_specification(self)
    }
}

// Composed entry points.

impl FromStr for DsrvSpecification {
    type Err = DsrvSourceError;

    fn from_str(source: &str) -> Result<Self, Self::Err> {
        #[cfg(test)]
        record_parse();
        parse_and_expand_specification(source, SourceLabel::Supplied(STRING_LABEL.into()), None)
    }
}

impl DsrvSpecification {
    /// Validate, type-check and elaborate, preserving semantic warnings.
    pub fn check_and_elaborate(self) -> SemanticAnalysisReport<ElaboratedDsrvSpecification> {
        self.check()
            .map_checked(CheckedDsrvSpecification::elaborate)
    }
}

impl CheckedDsrvSpecification {
    /// Return a checked specification and warnings from source.
    pub fn parse(source: &str) -> Result<SemanticAnalysisReport<Self>, DsrvSourceError> {
        Ok(source.parse::<DsrvSpecification>()?.check())
    }
}

impl ElaboratedDsrvSpecification {
    /// Return an execution-ready specification and warnings from source.
    pub fn parse(source: &str) -> Result<SemanticAnalysisReport<Self>, DsrvSourceError> {
        Ok(source.parse::<DsrvSpecification>()?.check_and_elaborate())
    }
}

/// Expand expression source in its supplied lexical context.
pub(super) fn parse_and_expand_expression(
    source: &str,
    lexical: LexicalContext,
    located: Option<(&SourceMap, SourceId)>,
) -> Result<Expr, DsrvSourceError> {
    let locate = |error: DsrvSourceError| match located {
        Some((origins, id)) => error.in_file(origins, id),
        None => error,
    };
    let parsed = syntax::parse_expression(source).map_err(|error| locate(error.into()))?;
    expand::expand_expression(&parsed, &lexical, located).map_err(locate)
}

#[cfg(test)]
mod tests;
