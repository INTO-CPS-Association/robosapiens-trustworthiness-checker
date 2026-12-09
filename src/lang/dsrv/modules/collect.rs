//! Collecting the modules one program is made of.
//!
//! Expansion reads no files, so the collector does not either: it *asks* for
//! a module's source and the caller at the IO edge answers. That keeps the
//! whole front end testable without a filesystem, and leaves the one read in
//! the program where it already was.
//!
//! A module's path is absolute from the root, which has the empty path. A
//! `mod a::b` inside module `m` therefore declares `m::a::b`, and the file it
//! is named relative to the declaring module's file; the root module declares
//! files relative to the root file's directory.
//!
//! Modules under a package root the [`LibraryRegistry`] registers, such as `std`,
//! are never asked for: the collector activates one itself when a `use`
//! names it, from the text compiled into the checker. By default only `mod` requests files; an opt-in collector can also request
//! local imports for a filesystem adapter to resolve.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

#[cfg(test)]
use super::module_file;
use super::{Import, LibraryRegistry, ModuleError, ModulePath, imports_of, show_path};
use crate::lang::dsrv::ast::AstShared;
use crate::lang::dsrv::ast::imports::ModuleName;
use crate::lang::dsrv::errors::DsrvSourceError;
use crate::lang::dsrv::source_map::{SourceFile, SourceLabel, SourceMap};
use crate::lang::dsrv::syntax::{ParsedDeclaration, ParsedSpecification};

/// Every module of one program, parsed, keyed by absolute path, with the
/// source map of their text.
pub struct ModuleSources {
    modules: BTreeMap<ModulePath, ParsedSpecification>,
    /// The modules activated from the libraries rather than supplied.
    embedded: BTreeSet<ModulePath>,
    root_source: String,
    origins: AstShared<SourceMap>,
}

impl ModuleSources {
    /// Take the root module out, leaving the rest behind.
    pub(crate) fn into_root(mut self) -> ParsedSpecification {
        self.modules
            .remove(&ModulePath::new())
            .expect("the root module is always collected")
            .with_origins(self.origins)
    }

    /// The root module's text, exactly as it was supplied.
    pub fn root_source(&self) -> &str {
        &self.root_source
    }

    /// The text of every module, which the expanded program owns.
    pub(crate) fn origins(&self) -> &AstShared<SourceMap> {
        &self.origins
    }

    pub(crate) fn label(&self, path: &[ModuleName]) -> Option<&SourceLabel> {
        let id = self.get(path)?.source()?;
        Some(self.origins.file(id)?.label())
    }

    pub(crate) fn get(&self, path: &[ModuleName]) -> Option<&ParsedSpecification> {
        self.modules.get(path)
    }

    pub(super) fn contextualize(
        &self,
        path: &[ModuleName],
        error: DsrvSourceError,
    ) -> DsrvSourceError {
        match self.get(path).expect("collected module").source() {
            Some(id) => error.in_file(&self.origins, id),
            None => error,
        }
    }

    /// The exact source text collected for a module, if it was supplied.
    pub fn source(&self, path: &[ModuleName]) -> Option<&str> {
        let id = self.get(path)?.source()?;
        Some(self.origins.file(id)?.text())
    }

    /// Whether the module at `path` was activated from the libraries, and
    /// so is read under its own header alone.
    pub fn is_embedded(&self, path: &[ModuleName]) -> bool {
        self.embedded.contains(path)
    }

    /// Whether a module of this path was collected.
    pub fn contains(&self, path: &[ModuleName]) -> bool {
        self.modules.contains_key(path)
    }

    /// Every collected path, the root's empty one included, in order.
    pub fn paths(&self) -> impl Iterator<Item = &[ModuleName]> {
        self.modules.keys().map(Vec::as_slice)
    }

    pub fn len(&self) -> usize {
        self.modules.len()
    }

    pub fn is_empty(&self) -> bool {
        self.modules.is_empty()
    }
}

/// Printed by path: the parsed trees themselves are too large to be useful
/// in a failure message.
impl fmt::Debug for ModuleSources {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set()
            .entries(self.modules.keys().map(|path| show_path(path)))
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ModuleRequestKind {
    Declared,
    Imported,
    VerifyDeclared,
    VerifyImported,
}

/// Drives module collection without performing IO. The caller supplies each
/// requested source; embedded libraries activate without a request.
pub struct ModuleCollector {
    modules: BTreeMap<ModulePath, ParsedSpecification>,
    pending: VecDeque<(ModulePath, ModuleRequestKind)>,
    declared: BTreeMap<ModulePath, ModulePath>,
    declined: BTreeSet<ModulePath>,
    resolve_imports: bool,
    embedded: BTreeSet<ModulePath>,
    libraries: &'static LibraryRegistry,
    root_source: String,
    origins: SourceMap,
    failed: bool,
}

/// The label of a module supplied without one.
fn supplied_label(path: &[ModuleName]) -> SourceLabel {
    SourceLabel::Supplied(format!("<{}>", show_path(path)).into())
}

impl ModuleCollector {
    /// Begin from the root module's source.
    pub fn new(root: &str) -> Result<Self, DsrvSourceError> {
        Self::with_label(root, supplied_label(&[]))
    }

    /// Begin from the root module's source, which diagnostics name `label`.
    pub fn with_label(root: &str, label: SourceLabel) -> Result<Self, DsrvSourceError> {
        Self::with_libraries(root, label, &LibraryRegistry::DEFAULT)
    }

    /// Begin from the root module's source, activating embedded modules
    /// from `libraries`.
    pub fn with_libraries(
        root: &str,
        label: SourceLabel,
        libraries: &'static LibraryRegistry,
    ) -> Result<Self, DsrvSourceError> {
        Self::with_options(root, label, libraries, false)
    }

    pub(super) fn with_label_resolving_imports(
        root: &str,
        label: SourceLabel,
    ) -> Result<Self, DsrvSourceError> {
        Self::with_options(root, label, &LibraryRegistry::DEFAULT, true)
    }

    fn with_options(
        root: &str,
        label: SourceLabel,
        libraries: &'static LibraryRegistry,
        resolve_imports: bool,
    ) -> Result<Self, DsrvSourceError> {
        libraries.validate()?;
        let mut collector = Self {
            modules: BTreeMap::new(),
            pending: VecDeque::new(),
            declared: BTreeMap::new(),
            declined: BTreeSet::new(),
            resolve_imports,
            embedded: BTreeSet::new(),
            libraries,
            root_source: root.to_owned(),
            origins: SourceMap::new(),
            failed: false,
        };
        collector.add(ModulePath::new(), root, label)?;
        Ok(collector)
    }

    /// The next module whose source is needed, or `None` when complete or failed.
    pub fn next_request(&self) -> Option<&[ModuleName]> {
        self.pending.front().map(|(path, _)| path.as_slice())
    }

    pub(super) fn next_request_kind(&self) -> Option<ModuleRequestKind> {
        self.pending.front().map(|(_, kind)| *kind)
    }

    pub(super) fn declaring_module(&self, path: &[ModuleName]) -> &[ModuleName] {
        self.declared
            .get(path)
            .expect("declared module has an owner")
    }

    pub(super) fn decline(&mut self) {
        let (path, kind) = self
            .pending
            .pop_front()
            .expect("decline answers an outstanding request");
        assert_eq!(kind, ModuleRequestKind::Imported);
        self.declined.insert(path);
    }

    pub(super) fn accept_declared_origin(&mut self) {
        let (_, kind) = self
            .pending
            .pop_front()
            .expect("an origin check is pending");
        assert!(matches!(
            kind,
            ModuleRequestKind::VerifyDeclared | ModuleRequestKind::VerifyImported
        ));
    }

    /// Supply the source of the module `next_request` last named.
    /// A failed supply terminates collection. Start a new collector to try again.
    pub fn supply(&mut self, source: &str) -> Result<(), DsrvSourceError> {
        self.supply_next(source, None)
    }

    /// Supply the source of the module `next_request` last named, which
    /// diagnostics name `label`.
    /// Failure ends collection in the same way as [`Self::supply`].
    pub fn supply_labelled(
        &mut self,
        source: &str,
        label: SourceLabel,
    ) -> Result<(), DsrvSourceError> {
        self.supply_next(source, Some(label))
    }

    fn supply_next(
        &mut self,
        source: &str,
        label: Option<SourceLabel>,
    ) -> Result<(), DsrvSourceError> {
        if self.failed {
            return Err(ModuleError::CollectorFailed.into());
        }
        let (path, _) = self
            .pending
            .pop_front()
            .expect("supply answers an outstanding request");
        let label = label.unwrap_or_else(|| supplied_label(&path));
        let result = self.add(path, source, label);
        if result.is_err() {
            self.failed = true;
            self.pending.clear();
        }
        result
    }

    /// A string has no module files to supply. Imports are still checked
    /// against collected sources during module loading.
    pub(crate) fn finish_string(mut self) -> Result<ModuleSources, DsrvSourceError> {
        self.pending.clear();
        self.finish()
    }

    /// Finish collection, reporting a pending module or a terminal failure.
    pub fn finish(self) -> Result<ModuleSources, DsrvSourceError> {
        if self.failed {
            return Err(ModuleError::CollectorFailed.into());
        }
        if let Some((path, _)) = self.pending.front() {
            return Err(ModuleError::MissingModule {
                path: show_path(path),
            }
            .into());
        }
        Ok(ModuleSources {
            modules: self.modules,
            embedded: self.embedded,
            root_source: self.root_source,
            origins: AstShared::new(self.origins),
        })
    }

    /// Add one module, then every embedded module it activates, and those
    /// they activate in turn.
    fn add(
        &mut self,
        path: ModulePath,
        source: &str,
        label: SourceLabel,
    ) -> Result<(), DsrvSourceError> {
        let mut activated = Vec::new();
        self.add_one(path.clone(), source, label.clone(), false, &mut activated)
            .map_err(|error| error.in_module(&path, label))?;
        while let Some(path) = activated.pop() {
            let module = self
                .libraries
                .get(&path)
                .expect("only a module the registry holds is activated");
            self.embedded.insert(path.clone());
            let label = SourceLabel::Embedded(module.file.into());
            self.add_one(
                path.clone(),
                module.source,
                label.clone(),
                true,
                &mut activated,
            )
            .map_err(|error| error.in_module(&path, label))?;
        }
        Ok(())
    }

    fn add_one(
        &mut self,
        path: ModulePath,
        source: &str,
        label: SourceLabel,
        embedded: bool,
        activated: &mut Vec<ModulePath>,
    ) -> Result<(), DsrvSourceError> {
        let source_id = self
            .origins
            .push(SourceFile::new(label.clone(), path.clone(), source));
        let parsed = crate::lang::dsrv::syntax::parse_specification(source)
            .map_err(|error| DsrvSourceError::from(error).at_source(&self.origins, source_id))?
            .with_source(source_id);
        let result = (|| -> Result<(), DsrvSourceError> {
            for declaration in parsed.declarations() {
                match declaration {
                    ParsedDeclaration::Mod {
                        path: declared,
                        span,
                    } => {
                        if embedded {
                            return Err(ModuleError::EmbeddedModuleDeclaration {
                                path: show_path(&path),
                                span: *span,
                            }
                            .into());
                        }
                        let mut full = path.clone();
                        full.extend(declared.iter().cloned());
                        // A registered root owns its whole prefix, so nothing an
                        // application declares may sit under it.
                        if let Some(root) = self.libraries.owner(&full) {
                            return Err(ModuleError::ReservedModule {
                                path: show_path(&full),
                                root,
                                span: *span,
                            }
                            .into());
                        }
                        // A path names one file, so two declarations of it would
                        // read the same file twice under one name.
                        if self.declared.insert(full.clone(), path.clone()).is_some() {
                            return Err(ModuleError::DuplicateModule {
                                path: show_path(&full),
                            }
                            .into());
                        }
                        self.declined.remove(&full);
                        if self.modules.contains_key(&full) {
                            self.pending
                                .push_back((full, ModuleRequestKind::VerifyDeclared));
                            continue;
                        }
                        if let Some((_, kind)) =
                            self.pending.iter_mut().find(|(path, _)| path == &full)
                        {
                            let imported = *kind == ModuleRequestKind::Imported;
                            *kind = ModuleRequestKind::Declared;
                            if imported {
                                self.pending
                                    .push_back((full, ModuleRequestKind::VerifyImported));
                            }
                        } else {
                            self.pending.push_back((full, ModuleRequestKind::Declared));
                        }
                    }
                    ParsedDeclaration::Use { tree, .. } if !tree.is_experimental() => {
                        // A malformed import is expansion's to report, where it
                        // is reported for every module alike.
                        let Ok(imports) = imports_of(tree, &path) else {
                            continue;
                        };
                        for import in imports {
                            self.activate(&path, embedded, import, activated)?;
                        }
                    }
                    _ => {}
                }
            }
            self.modules.insert(path, parsed);
            Ok(())
        })();
        result.map_err(|error| error.at_source(&self.origins, source_id))
    }

    /// Activate embedded imports and optionally request local imports.
    fn activate(
        &mut self,
        importer: &ModulePath,
        embedded: bool,
        import: Import,
        activated: &mut Vec<ModulePath>,
    ) -> Result<(), DsrvSourceError> {
        let Some(root) = self.libraries.owner(&import.module) else {
            if embedded && import.module != *importer {
                return Err(ModuleError::EmbeddedImportOutsideLibraries {
                    path: show_path(&import.module),
                    importer: show_path(importer),
                    span: import.span,
                }
                .into());
            }
            if self.resolve_imports && import.module != *importer {
                if self.declared.contains_key(&import.module) {
                    if !self.pending.iter().any(|(path, kind)| {
                        path == &import.module && *kind == ModuleRequestKind::VerifyImported
                    }) {
                        self.pending
                            .push_back((import.module, ModuleRequestKind::VerifyImported));
                    }
                } else if !self.modules.contains_key(&import.module)
                    && !self.declined.contains(&import.module)
                    && !self.pending.iter().any(|(path, _)| path == &import.module)
                {
                    self.pending
                        .push_back((import.module, ModuleRequestKind::Imported));
                }
            }
            return Ok(());
        };
        if self.libraries.get(&import.module).is_none() {
            return Err(ModuleError::UnknownEmbeddedModule {
                path: show_path(&import.module),
                importer: show_path(importer),
                root,
                span: import.span,
            }
            .into());
        }
        // A module imported twice, or reached along two paths, is read once.
        if import.module != *importer
            && !self.modules.contains_key(&import.module)
            && !activated.contains(&import.module)
        {
            activated.push(import.module);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use test_log::test;

    const HEADER: &str = "use experimental::{modules}\n";

    fn name(s: &str) -> ModuleName {
        ModuleName::new(s).expect("a lowercase name")
    }

    /// Collect a program whose modules are supplied from a table rather than
    /// a filesystem, which is the whole point of the sans-IO shape.
    fn collect(root: &str, sources: &[(&str, &str)]) -> Result<ModuleSources, DsrvSourceError> {
        let mut collector = ModuleCollector::new(root)?;
        while let Some(path) = collector.next_request().map(<[ModuleName]>::to_vec) {
            let wanted = show_path(&path);
            let source = sources
                .iter()
                .find(|(name, _)| *name == wanted)
                .unwrap_or_else(|| panic!("no source for {wanted}"))
                .1;
            collector.supply(source)?;
        }
        collector.finish()
    }

    #[test]
    fn a_program_with_no_modules_is_just_its_root() {
        let sources = collect(&format!("{HEADER}in x: Int\n"), &[]).expect("collected");
        assert_eq!(sources.len(), 1);
        assert_eq!(sources.paths().collect::<Vec<_>>(), [[].as_slice()]);
    }

    #[test]
    fn a_declared_module_is_collected() {
        let sources = collect(
            &format!("{HEADER}mod store\nin x: Int\n"),
            &[("store", &format!("{HEADER}in y: Int\n"))],
        )
        .expect("collected");
        assert_eq!(sources.len(), 2);
        assert!(sources.contains(&[name("store")]));
    }

    #[test]
    fn a_module_may_declare_its_own_submodules() {
        let sources = collect(
            &format!("{HEADER}mod a\nin x: Int\n"),
            &[
                ("a", &format!("{HEADER}mod b\nin y: Int\n")),
                ("a::b", &format!("{HEADER}in z: Int\n")),
            ],
        )
        .expect("collected");
        assert_eq!(sources.len(), 3);
        assert!(sources.contains(&[name("a"), name("b")]));
    }

    /// A submodule's path is absolute, so `mod b` inside `a` is `a::b` rather
    /// than a second root-level `b`.
    #[test]
    fn a_submodule_path_is_absolute_from_the_root() {
        let sources = collect(
            &format!("{HEADER}mod a\nin x: Int\n"),
            &[
                ("a", &format!("{HEADER}mod b\nin y: Int\n")),
                ("a::b", &format!("{HEADER}in z: Int\n")),
            ],
        )
        .expect("collected");
        assert!(!sources.contains(&[name("b")]), "b is not at the root");
    }

    #[test]
    fn a_nested_declaration_names_a_nested_path() {
        let sources = collect(
            &format!("{HEADER}mod lib::inner\nin x: Int\n"),
            &[("lib::inner", &format!("{HEADER}in y: Int\n"))],
        )
        .expect("collected");
        assert!(sources.contains(&[name("lib"), name("inner")]));
    }

    #[test]
    fn declaring_one_module_twice_is_an_error() {
        let error = collect(
            &format!("{HEADER}mod a\nmod a\nin x: Int\n"),
            &[("a", &format!("{HEADER}in y: Int\n"))],
        )
        .expect_err("a duplicate");
        assert!(
            matches!(&error.kind, crate::lang::dsrv::errors::DsrvSourceErrorKind::Module(ModuleError::DuplicateModule { path }) if path == "a"),
            "got {error:?}",
        );
    }

    /// Two different files can name the same module: the root's `mod a::b`
    /// and `a`'s own `mod b` both mean `a::b`.
    #[test]
    fn two_files_may_not_name_the_same_module() {
        let error = collect(
            &format!("{HEADER}mod a\nmod a::b\nin x: Int\n"),
            &[
                ("a", &format!("{HEADER}mod b\nin y: Int\n")),
                ("a::b", &format!("{HEADER}in z: Int\n")),
            ],
        )
        .expect_err("a duplicate");
        assert!(
            matches!(&error.kind, crate::lang::dsrv::errors::DsrvSourceErrorKind::Module(ModuleError::DuplicateModule { path }) if path == "a::b"),
            "got {error:?}",
        );
    }

    #[test]
    fn a_module_that_is_never_supplied_is_reported() {
        let collector =
            ModuleCollector::new(&format!("{HEADER}mod missing\nin x: Int\n")).expect("root");
        let error = collector.finish().expect_err("unsupplied");
        assert!(
            matches!(&error.kind, crate::lang::dsrv::errors::DsrvSourceErrorKind::Module(ModuleError::MissingModule { path }) if path == "missing"),
            "got {error:?}",
        );
    }

    #[test]
    fn a_syntax_error_names_the_module_it_is_in() {
        let error = collect(
            &format!("{HEADER}mod a\nin x: Int\n"),
            &[("a", "this is not dsrv @@@")],
        )
        .expect_err("a syntax error");
        assert!(
            error.context.iter().any(|context| matches!(context, crate::lang::dsrv::errors::ErrorContext::Module { path, .. } if show_path(path) == "a")),
            "got {error:?}",
        );
    }

    /// The root has no name of its own, so a message about it must not read
    /// "in module the root module".
    #[test]
    fn a_syntax_error_in_the_root_reads_as_a_sentence() {
        let Err(error) = ModuleCollector::new("this is not dsrv @@@") else {
            panic!("a syntax error");
        };
        assert!(
            matches!(
                error.kind,
                crate::lang::dsrv::DsrvSourceErrorKind::Syntax(_)
            ),
            "got {error:?}"
        );
        let message = error.to_string();
        assert!(
            message.contains("(in the root module from "),
            "got {message}"
        );
    }

    #[test]
    fn a_module_path_names_a_file_under_its_parents() {
        assert_eq!(module_file(&[name("store")]), "store.dsrv");
        assert_eq!(module_file(&[name("lib"), name("inner")]), "lib/inner.dsrv");
    }

    #[test]
    fn the_root_module_prints_as_itself() {
        assert_eq!(show_path(&[]), "the root module");
        assert_eq!(show_path(&[name("a"), name("b")]), "a::b");
    }
}
