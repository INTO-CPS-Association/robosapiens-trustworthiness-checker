//! Module collection and import errors.

use crate::lang::dsrv::span::Span;

#[derive(Debug, thiserror::Error)]
pub enum ImportError {
    #[error("`{path}` at {span:?} names no module: a path must begin with a module")]
    NoModule { path: String, span: Span },

    #[error("`{path}` at {span:?} reaches past a constructor")]
    TooDeep { path: String, span: Span },

    #[error("`self` at {span:?} may only begin a path")]
    MisplacedSelf { span: Span },
}

#[derive(Debug, thiserror::Error)]
pub enum ModuleError {
    #[error("invalid library package root `{root}`")]
    InvalidLibraryRoot { root: &'static str },
    #[error("library package root `{root}` is registered more than once")]
    DuplicateLibraryRoot { root: &'static str },
    #[error("invalid library module path `{path}` (segment {segment:?})")]
    InvalidLibraryModulePath {
        path: String,
        segment: Option<&'static str>,
    },
    #[error("library module `{path}` is registered more than once")]
    DuplicateLibraryModule { path: String },
    #[error("library module `{path}` is outside its registry's package roots")]
    LibraryModuleOutsideRoots { path: String },
    #[error("module {path} is declared more than once")]
    DuplicateModule { path: String },

    #[error("module {path} was imported from {imported} but declared from {declared}")]
    ConflictingOrigins {
        path: String,
        imported: String,
        declared: String,
    },

    #[error("module {path} was declared but never supplied")]
    MissingModule { path: String },

    #[error("module collection cannot continue after a failed supply")]
    CollectorFailed,

    #[error(
        "module {path} cannot be declared: the `{root}` package is built into the checker and owns every module under it"
    )]
    ReservedModule {
        path: String,
        root: &'static str,
        span: Span,
    },

    #[error(
        "no embedded module {path}, but {importer} imports it at {span:?}: the `{root}` package built into the checker does not provide it"
    )]
    UnknownEmbeddedModule {
        path: String,
        importer: String,
        root: &'static str,
        span: Span,
    },

    #[error(
        "embedded module {importer} imports {path} at {span:?}, which is not built into the checker"
    )]
    EmbeddedImportOutsideLibraries {
        path: String,
        importer: String,
        span: Span,
    },

    #[error("embedded module {path} declares a module at {span:?}, which only an application may")]
    EmbeddedModuleDeclaration { path: String, span: Span },
    #[error("invalid import: {0}")]
    Import(#[from] ImportError),
    #[error("modules import each other in a cycle: {path}")]
    ModuleCycle { path: String },
    #[error("no module {path} is declared, but {importer} imports it")]
    UnknownModule { path: String, importer: String },
}

impl ModuleError {
    pub(crate) fn span(&self) -> Option<Span> {
        match self {
            Self::ReservedModule { span, .. }
            | Self::UnknownEmbeddedModule { span, .. }
            | Self::EmbeddedImportOutsideLibraries { span, .. }
            | Self::EmbeddedModuleDeclaration { span, .. } => Some(*span),
            Self::Import(error) => Some(match error {
                ImportError::NoModule { span, .. }
                | ImportError::TooDeep { span, .. }
                | ImportError::MisplacedSelf { span } => *span,
            }),
            _ => None,
        }
    }
}
