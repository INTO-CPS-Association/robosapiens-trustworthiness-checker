//! Interpret parsed imports relative to their defining module.

use std::collections::{BTreeMap, BTreeSet};

use super::{ImportError, ModulePath};
use crate::VarName;
use crate::lang::dsrv::ast::imports::{ImportKind, ModuleName, PathSegment, UseTree, ValuePath};
use crate::lang::dsrv::source::TypeName;
use crate::lang::dsrv::span::Span;
use crate::lang::dsrv::syntax::ParsedDeclaration;

/// What one leaf of a `use` names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ImportItems {
    /// `use m` — the module itself, so `m::X` may be written.
    Module,
    /// `use m::*` — every item of the module.
    All,
    /// `use m::T` — one type.
    Type(TypeName),
    /// `use m::T::X` — one constructor of a type.
    Constructor { ty: TypeName, tag: TypeName },
    /// `use m::T::*` — every constructor of a type.
    Constructors(TypeName),
}

/// One thing a `use` line asks for, with the module resolved to an absolute
/// path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Import {
    pub module: ModulePath,
    pub items: ImportItems,
    pub span: Span,
}

/// Resolved imports in declaration order, with the sorted value-module view.
pub(super) struct ModuleImports {
    pub(super) items: Vec<Import>,
    pub(super) modules: BTreeMap<ModulePath, bool>,
}

pub(super) type Imports = BTreeMap<ModulePath, ModuleImports>;

pub(super) type ValueKey = (ModulePath, VarName);

/// A function or constant's selected names, separate from its owning table.
/// Each value kind has its own index. Inserting sorted imports followed by
/// locals gives the last glob precedence and makes local declarations win.
#[derive(Clone, Debug, Default)]
pub(super) struct VisibleNames {
    pub(super) bare: BTreeMap<VarName, ValueKey>,
    pub(super) qualified: BTreeSet<ValueKey>,
}

impl VisibleNames {
    pub(super) fn insert(&mut self, module: &ModulePath, name: &VarName, bare: bool) {
        let key = (module.clone(), name.clone());
        if bare {
            self.bare.insert(name.clone(), key.clone());
        }
        self.qualified.insert(key);
    }

    /// The names `imports` make visible, given each module's exported names.
    /// Modules are taken in sorted order, so the last glob wins.
    pub(super) fn imported<'a, I>(
        imports: &'a ModuleImports,
        exported: impl Fn(&'a ModulePath) -> I,
    ) -> Self
    where
        I: Iterator<Item = &'a VarName>,
    {
        let mut visible = Self::default();
        for (module, bare) in &imports.modules {
            for name in exported(module) {
                visible.insert(module, name, *bare);
            }
        }
        visible
    }

    /// Retained constant lookup historically selects the first sorted glob.
    pub(super) fn imported_first<'a, I>(
        imports: &'a ModuleImports,
        exported: impl Fn(&'a ModulePath) -> I,
    ) -> Self
    where
        I: Iterator<Item = &'a VarName>,
    {
        let mut visible = Self::default();
        for (module, bare) in imports.modules.iter().rev() {
            for name in exported(module) {
                visible.insert(module, name, *bare);
            }
        }
        visible
    }

    pub(super) fn key(&self, path: &ValuePath) -> Option<&ValueKey> {
        if path.module().is_empty() {
            self.bare.get(path.name())
        } else {
            self.qualified
                .get(&(path.module().to_vec(), path.name().clone()))
        }
    }

    /// Every visible name. Bare names are also qualified, so this is the
    /// qualified index alone.
    pub(super) fn keys(&self) -> impl Iterator<Item = &ValueKey> {
        self.qualified.iter()
    }
}

impl ModuleImports {
    pub(super) fn from_declarations(
        path: &ModulePath,
        declarations: &[ParsedDeclaration],
    ) -> Result<Self, ImportError> {
        let mut items = Vec::new();
        for declaration in declarations {
            if let ParsedDeclaration::Use { tree, .. } = declaration
                && !tree.is_experimental()
            {
                items.extend(imports_of(tree, path)?);
            }
        }
        let mut modules = BTreeMap::new();
        for import in &items {
            // Any import permits qualified values; only a module glob
            // contributes bare values. Repeated globs combine by OR.
            *modules.entry(import.module.clone()).or_default() |=
                matches!(import.items, ImportItems::All);
        }
        Ok(Self { items, modules })
    }
}

/// Every item a `use` asks for, with `self` resolved against the module the
/// line was written in.
///
/// A group entry is a `use` relative to the enclosing path, so the tree is
/// flattened here and each leaf becomes one `Import`.
pub fn imports_of(tree: &UseTree, current: &[ModuleName]) -> Result<Vec<Import>, ImportError> {
    let mut found = Vec::new();
    flatten(tree, &[], current, &mut found)?;
    Ok(found)
}

fn flatten(
    tree: &UseTree,
    prefix: &[PathSegment],
    current: &[ModuleName],
    found: &mut Vec<Import>,
) -> Result<(), ImportError> {
    // `self` as a whole group entry names the module the prefix reaches,
    // which is how `use a::b::{self, C}` imports `b` alongside `b::C`.
    if tree.path() == [PathSegment::Zelf] && !prefix.is_empty() {
        return match tree.kind() {
            ImportKind::Item => {
                found.push(classify(prefix, false, current, tree)?);
                Ok(())
            }
            _ => Err(ImportError::MisplacedSelf { span: tree.span() }),
        };
    }
    let mut segments = prefix.to_vec();
    for (index, segment) in tree.path().iter().enumerate() {
        // Anywhere else, `self` may only begin the whole path.
        if matches!(segment, PathSegment::Zelf) && !(prefix.is_empty() && index == 0) {
            return Err(ImportError::MisplacedSelf { span: tree.span() });
        }
        segments.push(segment.clone());
    }
    match tree.kind() {
        ImportKind::Group(items) => {
            for item in items {
                flatten(item, &segments, current, found)?;
            }
            Ok(())
        }
        kind => {
            let glob = matches!(kind, ImportKind::Glob);
            found.push(classify(&segments, glob, current, tree)?);
            Ok(())
        }
    }
}

/// Split a path into the module it reaches and the names inside it.
///
/// The split is the lexical one: the leading lowercase run names the
/// module, and the capitalised segments after it name a type and its tag.
fn classify(
    segments: &[PathSegment],
    glob: bool,
    current: &[ModuleName],
    tree: &UseTree,
) -> Result<Import, ImportError> {
    let path = || {
        segments
            .iter()
            .map(PathSegment::as_str)
            .collect::<Vec<_>>()
            .join("::")
    };
    let mut module: ModulePath = Vec::new();
    let mut names: Vec<TypeName> = Vec::new();
    // A path through `self` names a module even in the root, whose path is
    // empty; one with no segments at all names none.
    let mut rooted = false;
    for segment in segments {
        match segment {
            PathSegment::Zelf => {
                module.extend_from_slice(current);
                rooted = true;
            }
            PathSegment::Module(name) if names.is_empty() => module.push(name.clone()),
            // A lowercase segment after a capitalised one would be an item
            // inside a type, which nothing names.
            PathSegment::Module(_) => {
                return Err(ImportError::TooDeep {
                    path: path(),
                    span: tree.span(),
                });
            }
            PathSegment::Name(name) => names.push(name.clone()),
        }
    }
    if module.is_empty() && !rooted {
        return Err(ImportError::NoModule {
            path: path(),
            span: tree.span(),
        });
    }
    let items = match (names.as_slice(), glob) {
        ([], false) => ImportItems::Module,
        ([], true) => ImportItems::All,
        ([ty], false) => ImportItems::Type(ty.clone()),
        ([ty], true) => ImportItems::Constructors(ty.clone()),
        ([ty, tag], false) => ImportItems::Constructor {
            ty: ty.clone(),
            tag: tag.clone(),
        },
        _ => {
            return Err(ImportError::TooDeep {
                path: path(),
                span: tree.span(),
            });
        }
    };
    Ok(Import {
        module,
        items,
        span: tree.span(),
    })
}

#[cfg(test)]
mod import_tests {
    use super::*;

    use crate::lang::dsrv::syntax::parse_specification;
    use test_log::test;

    fn name(s: &str) -> ModuleName {
        ModuleName::new(s).expect("a lowercase name")
    }

    fn ty(s: &str) -> TypeName {
        TypeName::new(s).expect("a type name")
    }

    /// Every import one `use` line asks for, read from the module `current`.
    fn imports(line: &str, current: &[ModuleName]) -> Vec<Import> {
        let source = format!("use experimental::{{modules}}\n{line}\nin x: Int\n");
        let parsed = parse_specification(&source).unwrap_or_else(|e| panic!("{source}: {e}"));
        let (_, declarations, _) = parsed.into_parts();
        declarations
            .iter()
            .filter_map(|declaration| match declaration {
                ParsedDeclaration::Use { tree, .. } if !tree.is_experimental() => Some(tree),
                _ => None,
            })
            .flat_map(|tree| imports_of(tree, current).expect("a resolvable import"))
            .collect()
    }

    fn error(line: &str) -> ImportError {
        let source = format!("use experimental::{{modules}}\n{line}\nin x: Int\n");
        let parsed = parse_specification(&source).unwrap_or_else(|e| panic!("{source}: {e}"));
        let (_, declarations, _) = parsed.into_parts();
        let tree = declarations
            .iter()
            .find_map(|declaration| match declaration {
                ParsedDeclaration::Use { tree, .. } if !tree.is_experimental() => Some(tree),
                _ => None,
            })
            .expect("a use line");
        imports_of(tree, &[]).expect_err("an import error")
    }

    #[test]
    fn a_bare_path_names_the_module_itself() {
        let found = imports("use lib::inner", &[]);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].module, vec![name("lib"), name("inner")]);
        assert_eq!(found[0].items, ImportItems::Module);
    }

    #[test]
    fn a_glob_takes_every_item() {
        let found = imports("use store::*", &[]);
        assert_eq!(found[0].module, vec![name("store")]);
        assert_eq!(found[0].items, ImportItems::All);
    }

    #[test]
    fn a_capitalised_leaf_is_a_type() {
        let found = imports("use lib::inner::Colour", &[]);
        assert_eq!(found[0].module, vec![name("lib"), name("inner")]);
        assert_eq!(found[0].items, ImportItems::Type(ty("Colour")));
    }

    #[test]
    fn two_capitalised_segments_name_a_constructor() {
        let found = imports("use lib::opt::Colour::Red", &[]);
        assert_eq!(found[0].module, vec![name("lib"), name("opt")]);
        assert_eq!(
            found[0].items,
            ImportItems::Constructor {
                ty: ty("Colour"),
                tag: ty("Red"),
            }
        );
    }

    #[test]
    fn a_glob_under_a_type_takes_its_constructors() {
        let found = imports("use lib::opt::Colour::*", &[]);
        assert_eq!(found[0].items, ImportItems::Constructors(ty("Colour")));
    }

    /// A group is flattened: each leaf becomes its own import, relative to
    /// the enclosing path.
    #[test]
    fn a_group_becomes_one_import_per_leaf() {
        let found = imports("use lib::opt::Colour::{Red, Green}", &[]);
        assert_eq!(found.len(), 2);
        assert!(
            found
                .iter()
                .all(|i| i.module == vec![name("lib"), name("opt")])
        );
        assert_eq!(
            found[1].items,
            ImportItems::Constructor {
                ty: ty("Colour"),
                tag: ty("Green"),
            }
        );
    }

    #[test]
    fn self_in_a_group_imports_the_module_alongside_its_items() {
        let found = imports("use lib::other::{self, Mode}", &[]);
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].items, ImportItems::Module);
        assert_eq!(found[1].items, ImportItems::Type(ty("Mode")));
    }

    #[test]
    fn nested_groups_flatten_to_their_leaves() {
        let found = imports("use lib::{inner::{Colour}, other::*}", &[]);
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].module, vec![name("lib"), name("inner")]);
        assert_eq!(found[0].items, ImportItems::Type(ty("Colour")));
        assert_eq!(found[1].module, vec![name("lib"), name("other")]);
        assert_eq!(found[1].items, ImportItems::All);
    }

    /// `self` is the module the line was written in, so the same text means
    /// different things in different modules.
    #[test]
    fn self_resolves_against_the_module_it_is_written_in() {
        let found = imports("use self::Colour::{Red}", &[name("store")]);
        assert_eq!(found[0].module, vec![name("store")]);
        assert_eq!(
            found[0].items,
            ImportItems::Constructor {
                ty: ty("Colour"),
                tag: ty("Red"),
            }
        );
    }

    #[test]
    fn self_in_the_root_names_the_root() {
        let found = imports("use self::Colour", &[]);
        assert!(found[0].module.is_empty(), "the root has the empty path");
    }

    #[test]
    fn a_path_reaching_past_a_constructor_is_refused() {
        assert!(matches!(
            error("use lib::opt::Colour::Red::Deeper"),
            ImportError::TooDeep { .. }
        ));
    }

    #[test]
    fn a_lowercase_segment_after_a_type_is_refused() {
        assert!(matches!(
            error("use lib::Colour::inner"),
            ImportError::TooDeep { .. }
        ));
    }

    #[test]
    fn a_type_with_no_module_is_refused() {
        assert!(matches!(error("use Colour"), ImportError::NoModule { .. }));
    }
}
