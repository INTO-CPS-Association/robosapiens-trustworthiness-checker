//! Parsing DSRV source text into the private parsed tree.
//!
//! This stage resolves no names and builds no semantic nodes: type names and
//! declarations are kept as written for module loading and expansion.
//! Duration literal sugar records the implicit import of its owning library.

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
    let parsed = ParsedSpecification::new(builder.into_inner(), declarations)?;
    // A literal denotes the library's Duration, so its factory must be loaded
    // even when no explicit import names std::time.
    if parsed.roots().iter().any(|root| {
        use contiguous_tree::TreeCursorExt;
        root.as_ref()
            .postorder()
            .any(|node| matches!(node.kind(), parsed::ParsedExprKind::DurationLiteral(_)))
    }) {
        Ok(parsed.with_duration_import())
    } else {
        Ok(parsed)
    }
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

/// Whether `text` is exactly one identifier: a name the grammar reads as a
/// variable, and so not a keyword, which lexes as a token of its own.
pub(crate) fn is_identifier(text: &str) -> bool {
    parse_expression(text).is_ok_and(|expr| {
        matches!(expr.as_ref().kind(), parsed::ParsedExprKind::Var(name) if name.name() == text)
    })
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

/// Convert a decimal unit suffix to seconds with one final f64 rounding.
/// Equal decimal durations therefore retain identical strict thresholds.
fn duration_seconds(source: &str) -> Result<f64, &'static str> {
    let units = [
        ("ns", -9, 1),
        ("us", -6, 1),
        ("µs", -6, 1),
        ("μs", -6, 1),
        ("ms", -3, 1),
        ("min", 0, 60),
        ("h", 0, 3600),
        ("d", 0, 86400),
        ("s", 0, 1),
    ];
    for (unit, shift, multiplier) in units {
        let Some(amount) = source.strip_suffix(unit) else {
            continue;
        };
        let amount = amount.trim_end();
        let (mantissa, exponent) = match amount.split_once(['e', 'E']) {
            Some((mantissa, exponent)) => (
                mantissa,
                exponent
                    .parse::<i64>()
                    .map_err(|_| "duration literal is out of range")?,
            ),
            None => (amount, 0),
        };
        let fractional_digits = mantissa
            .split_once('.')
            .map_or(0, |(_, fraction)| fraction.len());
        // Scale the decimal digits before conversion. Mathematically equal
        // decimal durations therefore undergo the same single f64 rounding.
        let mut carry = 0u32;
        let mut digits = Vec::with_capacity(mantissa.len() + 5);
        for digit in mantissa.bytes().rev().filter(|byte| *byte != b'.') {
            carry += u32::from(digit - b'0') * multiplier;
            digits.push(b'0' + (carry % 10) as u8);
            carry /= 10;
        }
        while carry != 0 {
            digits.push(b'0' + (carry % 10) as u8);
            carry /= 10;
        }
        digits.reverse();
        let exponent = exponent
            .checked_add(shift)
            .and_then(|value| value.checked_sub(fractional_digits as i64))
            .ok_or("duration literal is out of range")?;
        let digits = String::from_utf8(digits).expect("decimal digits");
        let seconds: f64 = format!("{digits}e{exponent}")
            .parse()
            .map_err(|_| "invalid duration literal")?;
        return if seconds.is_finite() {
            Ok(seconds)
        } else {
            Err("duration literal is out of range")
        };
    }
    Err("unknown duration unit")
}
