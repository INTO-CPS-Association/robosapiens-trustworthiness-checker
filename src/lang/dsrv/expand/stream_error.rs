use crate::lang::dsrv::errors::{DsrvSourceError, FunctionError};
use crate::lang::dsrv::span::Span;

#[derive(Debug, thiserror::Error)]
pub enum StreamError {
    #[error(
        "stream function `{stream_function}` is used inside {construct} at {span:?}; a stream function call must be \
         the whole right-hand side of an `aux` or `out` equation"
    )]
    MisplacedStreamFunctionCall {
        stream_function: String,
        construct: &'static str,
        span: Span,
    },

    #[error("`{name}` at {span:?} names no visible stream function")]
    UnknownStreamFunction { name: String, span: Span },

    #[error(
        "stream function `{stream_function}` takes {expected} {kind} arguments, given {found}, at {span:?}"
    )]
    StreamFunctionArity {
        stream_function: String,
        kind: &'static str,
        expected: usize,
        found: usize,
        span: Span,
    },

    #[error(
        "fixed argument `{parameter}` of stream function `{stream_function}` at {span:?} {problem}"
    )]
    StreamFunctionFixedArgument {
        stream_function: String,
        parameter: String,
        problem: String,
        span: Span,
    },

    #[error(
        "cannot infer type parameter `{parameter}` of stream function `{stream_function}` at {span:?}: {reason}"
    )]
    StreamFunctionTypeInference {
        stream_function: String,
        parameter: String,
        reason: String,
        span: Span,
    },

    #[error("stream function `{stream_function}` at {span:?} is invalid: {problem}")]
    InvalidStreamFunction {
        stream_function: String,
        problem: String,
        span: Span,
    },

    #[error("equation where block at {span:?} is invalid: {problem}")]
    InvalidEquationWhere { problem: String, span: Span },

    #[error("stream function instantiation recurses: {chain}")]
    RecursiveStreamFunction { chain: String },

    #[error("stream function instantiation exceeds {limit} {what}: {chain}")]
    StreamFunctionLimit {
        limit: usize,
        what: &'static str,
        chain: String,
    },
}

impl From<StreamError> for DsrvSourceError {
    fn from(error: StreamError) -> Self {
        let span = match &error {
            StreamError::MisplacedStreamFunctionCall { span, .. }
            | StreamError::UnknownStreamFunction { span, .. }
            | StreamError::StreamFunctionArity { span, .. }
            | StreamError::StreamFunctionFixedArgument { span, .. }
            | StreamError::StreamFunctionTypeInference { span, .. }
            | StreamError::InvalidStreamFunction { span, .. }
            | StreamError::InvalidEquationWhere { span, .. } => Some(*span),
            StreamError::RecursiveStreamFunction { .. }
            | StreamError::StreamFunctionLimit { .. } => None,
        };
        let error = DsrvSourceError::from(FunctionError::Stream(error));
        match span {
            Some(span) => error.with_span(span),
            None => error,
        }
    }
}
