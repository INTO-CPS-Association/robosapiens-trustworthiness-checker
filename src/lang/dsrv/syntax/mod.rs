//! Parsing DSRV source text into the private parsed tree.
//!
//! This stage resolves no names and builds no semantic nodes: type names and
//! declarations are kept as written for module loading and expansion.

use std::fmt;
use std::sync::LazyLock;

use lalrpop_util::lalrpop_mod;

use super::errors::{DsrvSourceError, SyntaxError};

pub(crate) mod parsed;

lalrpop_mod!(lalr, "/lang/dsrv/syntax/lalr.rs");

use self::lalr::{DeclarationsParser, ExprParser};
pub(crate) use parsed::{
    ParsedDeclaration, ParsedExpr, ParsedSpecification, SourceAscription, SpanningBuilder,
};

static EXPR_PARSER: LazyLock<ExprParser> = LazyLock::new(ExprParser::new);
static DECLARATIONS_PARSER: LazyLock<DeclarationsParser> = LazyLock::new(DeclarationsParser::new);

/// Parse a whole specification into its parsed declarations and expressions.
pub(crate) fn parse_specification(input: &str) -> Result<ParsedSpecification, DsrvSourceError> {
    let mut builder = SpanningBuilder::with_capacity(input.len() / 4);
    let mut user_error_location = None;
    let declarations = DECLARATIONS_PARSER
        .parse(&mut builder, &mut user_error_location, input)
        .map_err(|error| syntax_error(input, user_error_location, error))?;
    ParsedSpecification::new(builder.into_inner(), declarations)
}

/// Parse one expression, as supplied at runtime by `dynamic` or `defer`.
pub(crate) fn parse_expression(input: &str) -> Result<ParsedExpr, DsrvSourceError> {
    let mut builder = SpanningBuilder::with_capacity(input.len() / 4);
    let mut user_error_location = None;
    let root = EXPR_PARSER
        .parse(&mut builder, &mut user_error_location, input)
        .map_err(|error| syntax_error(input, user_error_location, error))?;
    Ok(builder
        .into_inner()
        .finish(root)
        .map_err(super::ast::DsrvAstError::from)?)
}

struct LineCol {
    line: usize,
    col: usize,
}

impl fmt::Display for LineCol {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "line {}, column {}", self.line, self.col)
    }
}

// Converts a byte offset into a line and a column
fn line_col(input: &str, byte: usize) -> LineCol {
    let byte = byte.min(input.len());
    let mut line = 1usize;
    let mut col = 1usize;

    for ch in input[..byte].chars() {
        if ch == '\n' {
            line += 1;
            col = 1;
        } else {
            col += 1;
        }
    }
    LineCol { line, col }
}

fn syntax_error(
    input: &str,
    user_error_location: Option<usize>,
    mut error: lalrpop_util::ParseError<usize, lalrpop_util::lexer::Token<'_>, &str>,
) -> DsrvSourceError {
    // The parser reports the end of the last token, before skipped whitespace.
    if let lalrpop_util::ParseError::UnrecognizedEof { location, .. } = &mut error {
        *location = input.len();
    }
    let span = match &error {
        lalrpop_util::ParseError::InvalidToken { location } => {
            let end = location + input[*location..].chars().next().map_or(0, char::len_utf8);
            Some((*location..end).into())
        }
        lalrpop_util::ParseError::UnrecognizedEof { location, .. } => {
            Some((*location..*location).into())
        }
        lalrpop_util::ParseError::UnrecognizedToken {
            token: (start, _, end),
            ..
        }
        | lalrpop_util::ParseError::ExtraToken {
            token: (start, _, end),
        } => Some((*start..*end).into()),
        lalrpop_util::ParseError::User { .. } => {
            user_error_location.map(|byte| (byte..byte).into())
        }
    };
    let err_fixed = error.map_location(|byte| line_col(input, byte));
    let location = user_error_location
        .map(|byte| format!(" near {}", line_col(input, byte)))
        .unwrap_or_default();
    DsrvSourceError::from(SyntaxError {
        source: anyhow::anyhow!(err_fixed.to_string()).context(format!(
            "Failed to parse input {input}{location}: {err_fixed}"
        )),
        span,
    })
}
