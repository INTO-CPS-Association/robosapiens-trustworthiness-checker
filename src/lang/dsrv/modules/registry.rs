//! Embedded DSRV libraries and their package ownership.
//!
//! A registered root owns its whole absolute prefix. Sources are parsed only
//! when imported, and embedded imports can reach any selected library in the
//! registry. Registration metadata is validated when a collector is created.

use std::collections::BTreeSet;

use super::ModuleError;
use crate::lang::dsrv::ast::imports::ModuleName;

/// One module compiled into the checker.
#[derive(Debug)]
pub struct EmbeddedModule {
    /// The module's absolute path, one segment per entry.
    pub path: &'static [&'static str],
    /// The logical file diagnostics name it by.
    pub file: &'static str,
    pub source: &'static str,
}

impl EmbeddedModule {
    fn is(&self, path: &[ModuleName]) -> bool {
        self.path.len() == path.len()
            && self
                .path
                .iter()
                .zip(path)
                .all(|(segment, name)| *segment == name.as_str())
    }
}

/// One embedded library and the package roots it owns exclusively.
#[derive(Debug)]
pub struct EmbeddedLibrary {
    roots: &'static [&'static str],
    modules: &'static [EmbeddedModule],
}

impl EmbeddedLibrary {
    /// The supported DSRV standard library.
    pub const STDLIB: Self = Self::new(
        &["std"],
        &[
            EmbeddedModule {
                path: &["std", "option"],
                file: "std/option.dsrv",
                source: include_str!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/language-libs/dsrv/std/option.dsrv"
                )),
            },
            EmbeddedModule {
                path: &["std", "list"],
                file: "std/list.dsrv",
                source: include_str!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/language-libs/dsrv/std/list.dsrv"
                )),
            },
            EmbeddedModule {
                path: &["std", "stream"],
                file: "std/stream.dsrv",
                source: include_str!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/language-libs/dsrv/std/stream.dsrv"
                )),
            },
            EmbeddedModule {
                path: &["std", "time"],
                file: "std/time.dsrv",
                source: include_str!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/language-libs/dsrv/std/time.dsrv"
                )),
            },
            EmbeddedModule {
                path: &["std", "timing"],
                file: "std/timing.dsrv",
                source: include_str!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/language-libs/dsrv/std/timing.dsrv"
                )),
            },
        ],
    );

    /// Register modules and the top-level package roots this set owns.
    pub const fn new(roots: &'static [&'static str], modules: &'static [EmbeddedModule]) -> Self {
        Self { roots, modules }
    }
}

/// A flat selection of embedded libraries.
///
/// A collector rejects malformed paths, duplicate registrations, and
/// conflicting package ownership before use.
#[derive(Debug)]
pub struct LibraryRegistry {
    libraries: &'static [EmbeddedLibrary],
}

impl LibraryRegistry {
    /// The libraries available to default collectors.
    pub const DEFAULT: Self = Self::new(&[EmbeddedLibrary::STDLIB, crate::io::rpio::LIBRARY]);

    pub const fn new(libraries: &'static [EmbeddedLibrary]) -> Self {
        Self { libraries }
    }

    /// The registered root `path` begins with, if any.
    pub(super) fn owner(&self, path: &[ModuleName]) -> Option<&'static str> {
        let first = path.first()?;
        self.libraries
            .iter()
            .flat_map(|library| library.roots)
            .copied()
            .find(|root| *root == first.as_str())
    }

    /// The embedded module registered at `path`.
    pub(crate) fn get(&self, path: &[ModuleName]) -> Option<&'static EmbeddedModule> {
        self.libraries
            .iter()
            .flat_map(|library| library.modules)
            .find(|module| module.is(path))
    }

    pub(super) fn validate(&self) -> Result<(), ModuleError> {
        let mut roots_seen = BTreeSet::new();
        let mut modules_seen = BTreeSet::new();
        for library in self.libraries {
            for &root in library.roots {
                if ModuleName::new(root).is_err() {
                    return Err(ModuleError::InvalidLibraryRoot { root });
                }
                if !roots_seen.insert(root) {
                    return Err(ModuleError::DuplicateLibraryRoot { root });
                }
            }
            for module in library.modules {
                let path = module.path.join("::");
                if module.path.is_empty() {
                    return Err(ModuleError::InvalidLibraryModulePath {
                        path,
                        segment: None,
                    });
                }
                for &segment in module.path {
                    if ModuleName::new(segment).is_err() {
                        return Err(ModuleError::InvalidLibraryModulePath {
                            path,
                            segment: Some(segment),
                        });
                    }
                }
                if !library.roots.contains(&module.path[0]) {
                    return Err(ModuleError::LibraryModuleOutsideRoots { path });
                }
                if !modules_seen.insert(module.path) {
                    return Err(ModuleError::DuplicateLibraryModule { path });
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Named experiments keep embedded source independent of meta-feature growth.
    #[test]
    fn embedded_modules_name_their_experiments() {
        use crate::lang::dsrv::expand::language::MetaFeature;
        for library in LibraryRegistry::DEFAULT.libraries {
            for module in library.modules {
                for line in module
                    .source
                    .lines()
                    .filter(|line| line.trim_start().starts_with("use experimental"))
                {
                    assert!(!line.contains('*'), "{}: {line}", module.file);
                    for meta_feature in MetaFeature::ALL {
                        assert!(
                            !line.contains(meta_feature.name()),
                            "{}: {line}",
                            module.file
                        );
                    }
                }
            }
        }
    }
}
