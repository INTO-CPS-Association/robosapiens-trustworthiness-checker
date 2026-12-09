//! Capabilities supplied to expansion by module loading.

use ecow::EcoVec;

use crate::VarName;
use crate::core::StreamType;
use crate::lang::dsrv::ast::imports::ValuePath;
use crate::lang::dsrv::ast::{AstShared, SyntaxLiteral};
use crate::lang::dsrv::modules::ModuleBindings;
use crate::lang::dsrv::source::{SourceContext, SourceType, TypeName};
use crate::lang::dsrv::source_map::SourceId;
use crate::lang::dsrv::syntax::parsed::ParsedExprRef;

/// One module's lexical environment, by its place in a function table.
///
/// An ID means something only in the table that issued it, as a
/// [`SourceId`] does in its archive, so it is never written into an
/// identity: the module it names is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct LexicalId(u32);

impl LexicalId {
    pub(crate) fn from_index(index: usize) -> Self {
        Self(u32::try_from(index).expect("a program has fewer than u32::MAX modules"))
    }

    pub(crate) fn index(self) -> usize {
        self.0 as usize
    }
}

/// Function and constant names visible to a parsed expression.
pub(crate) trait ExpansionBindings {
    fn function(&self, path: &ValuePath) -> Option<FunctionDefinition<'_>>;
    fn constant(&self, path: &ValuePath) -> Option<&TypedConstant>;

    fn stream_function(&self, _: &ValuePath) -> bool {
        false
    }

    fn rename(&self, _: &VarName) -> Option<&VarName> {
        None
    }

    fn syntax_only(&self) -> bool {
        false
    }

    fn is_stream_value(&self, _: &VarName) -> bool {
        false
    }

    /// Whether no function or constant rewrites can apply.
    /// Implementations may conservatively return false.
    fn is_empty(&self) -> bool {
        false
    }
}

#[derive(Clone)]
pub(crate) struct FunctionDefinition<'a> {
    pub(crate) parameters: EcoVec<(VarName, SourceType)>,
    pub(crate) type_parameters: EcoVec<TypeName>,
    pub(crate) result: SourceType,
    pub(crate) body: FunctionBody<'a>,
}

/// Source bodies use current bindings; inlined bodies retain their owner.
#[derive(Clone, Copy)]
pub(crate) enum FunctionBody<'a> {
    Source {
        expr: ParsedExprRef<'a>,
        source: Option<SourceId>,
    },
    Inlined {
        expr: ParsedExprRef<'a>,
        source: Option<SourceId>,
        lexical: LexicalId,
    },
}

impl<'a> FunctionBody<'a> {
    pub(crate) fn expression(self) -> ParsedExprRef<'a> {
        match self {
            Self::Source { expr, .. } | Self::Inlined { expr, .. } => expr,
        }
    }

    pub(crate) fn source(self) -> Option<SourceId> {
        match self {
            Self::Source { source, .. } | Self::Inlined { source, .. } => source,
        }
    }
    pub(crate) fn owner(self) -> Option<LexicalId> {
        match self {
            Self::Source { .. } => None,
            Self::Inlined { lexical, .. } => Some(lexical),
        }
    }
}

/// A folded constant keeps its declaring type at every use.
#[derive(Clone, Debug)]
pub(crate) struct TypedConstant {
    pub(crate) literal: SyntaxLiteral,
    pub(crate) typ: AstShared<StreamType>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct LexicalContext {
    pub(crate) context: AstShared<SourceContext>,
    pub(crate) bindings: Option<AstShared<ModuleBindings>>,
}

impl PartialEq for LexicalContext {
    fn eq(&self, other: &Self) -> bool {
        self.context == other.context
            && match (&self.bindings, &other.bindings) {
                (Some(left), Some(right)) => left == right,
                (None, None) => true,
                (Some(bindings), None) | (None, Some(bindings)) => bindings.is_empty(),
            }
    }
}

impl ExpansionBindings for LexicalContext {
    fn is_empty(&self) -> bool {
        self.bindings
            .as_deref()
            .is_none_or(ModuleBindings::is_empty)
    }

    fn stream_function(&self, path: &ValuePath) -> bool {
        self.bindings
            .as_ref()
            .is_some_and(|bindings| ExpansionBindings::stream_function(bindings.as_ref(), path))
    }

    fn function(&self, path: &ValuePath) -> Option<FunctionDefinition<'_>> {
        self.bindings.as_ref()?.function(path)
    }

    fn constant(&self, path: &ValuePath) -> Option<&TypedConstant> {
        self.bindings.as_ref()?.constant(path)
    }
}

impl LexicalContext {
    /// The context text written in `owner` is read in: this one, or for text
    /// inlined from another module, that module's.
    pub(crate) fn capture_lexical_context(&self, owner: Option<LexicalId>) -> LexicalContext {
        match owner {
            Some(owner)
                if self.bindings.as_ref().is_some_and(|bindings| {
                    !bindings.is_own(owner) || bindings.is_runtime_text()
                }) =>
            {
                self.bindings
                    .as_ref()
                    .expect("the owner comes from retained bindings")
                    .capture_lexical_context(owner)
            }
            Some(_) | None => self.clone(),
        }
    }
}
