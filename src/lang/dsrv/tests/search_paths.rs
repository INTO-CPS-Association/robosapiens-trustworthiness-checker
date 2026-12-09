//! `dsrv.toml` search paths: which file an import or a `mod` reads, and
//! the errors a manifest or a module found through it reports.

use std::path::Path;

use super::support::Scratch;
use crate::lang::dsrv::DsrvSourceErrorKind;
use crate::lang::dsrv::modules::{
    ModuleError, ModuleOrigin, collect_modules_from_file, load_specification_file, show_path,
};
use crate::lang::dsrv::source_map::SourceLabel;

#[test]
fn manifest_resolves_transitive_imports_in_search_order_without_mod_lines() {
    let tree = Scratch::new(
        "search-order",
        &[
            (
                "app/dsrv.toml",
                "search = [\".\", \"../maintained\", \"../frozen\"]\n",
            ),
            (
                "app/root.dsrv",
                "use experimental::{modules, functions, generics}\n\
                 use domain::{self}\n\
                 use std::option::Option\n\
                 in x: Int\n\
                 in o: Option<Int>\n\
                 out y: Int = domain::compute(x)\n",
            ),
            (
                "app/domain.dsrv",
                "use experimental::{modules, functions}\n\
                 use events::{self}\n\
                 def compute(v: Int) -> Int = events::bump(v)\n",
            ),
            (
                "maintained/events.dsrv",
                "use experimental::{modules, functions}\n\
                 use base::{self}\n\
                 def bump(v: Int) -> Int = base::inc(v) + 10\n",
            ),
            (
                "frozen/events.dsrv",
                "this frozen copy must be shadowed by ../maintained\n",
            ),
            (
                "frozen/base.dsrv",
                "use experimental::{modules, functions}\n\
                 def inc(v: Int) -> Int = v + 1\n",
            ),
            (
                "app/std/option.dsrv",
                "built-in std::option must never be shadowed by search paths\n",
            ),
        ],
    );

    let loaded = smol::block_on(load_specification_file(&tree.file("app/root.dsrv"), None))
        .expect("manifest-backed program loads cleanly");
    let paths: Vec<&str> = loaded.modules.iter().map(|m| m.path.as_str()).collect();
    assert!(paths.contains(&"domain"), "{paths:?}");
    assert!(paths.contains(&"events"), "{paths:?}");
    assert!(paths.contains(&"base"), "{paths:?}");
    assert!(paths.contains(&"std::option"), "{paths:?}");
    let events_origin = loaded.modules.iter().find(|m| m.path == "events").unwrap();
    assert!(
        matches!(&events_origin.origin, ModuleOrigin::Filesystem(p) if Path::new(p).ends_with(Path::new("maintained").join("events.dsrv"))),
        "{events_origin:?}"
    );
    let std_origin = loaded
        .modules
        .iter()
        .find(|m| m.path == "std::option")
        .unwrap();
    assert_eq!(std_origin.origin, ModuleOrigin::Embedded);
}

#[test]
fn manifest_preserves_explicit_mod_and_reports_undeclared_imports() {
    let tree = Scratch::new(
        "mixed-and-missing",
        &[
            ("dsrv.toml", "search = [\".\"]\n"),
            (
                "mixed.dsrv",
                "use experimental::{modules, functions}\n\
                 mod local_a\n\
                 use local_a::{self}\n\
                 in x: Int\n\
                 out y: Int = local_a::id(x)\n",
            ),
            (
                "local_a.dsrv",
                "use experimental::{modules, functions}\n\
                 use local_b::{self}\n\
                 def id(v: Int) -> Int = local_b::id(v)\n",
            ),
            (
                "local_b.dsrv",
                "use experimental::{modules, functions}\n\
                 def id(v: Int) -> Int = v\n",
            ),
            (
                "missing.dsrv",
                "use experimental::{modules}\n\
                 use nonexistent::*\n\
                 in x: Int\n",
            ),
        ],
    );

    let mixed = smol::block_on(load_specification_file(&tree.file("mixed.dsrv"), None))
        .expect("explicit mod + transitive use works");
    assert!(mixed.modules.iter().any(|m| m.path == "local_a"));
    assert!(mixed.modules.iter().any(|m| m.path == "local_b"));

    let err = smol::block_on(load_specification_file(&tree.file("missing.dsrv"), None))
        .err()
        .expect("missing import must fail");
    let msg = format!("{err:#}");
    assert!(msg.contains("no module nonexistent is declared"), "{msg}");
}

#[test]
fn imported_syntax_error_names_resolved_file() {
    let tree = Scratch::new(
        "diagnostic",
        &[
            ("app/dsrv.toml", "search = [\"../lib\"]\n"),
            (
                "app/root.dsrv",
                "use experimental::{modules}\nuse broken::*\n",
            ),
            ("lib/broken.dsrv", "!!!"),
        ],
    );
    let err = smol::block_on(collect_modules_from_file(&tree.file("app/root.dsrv"))).unwrap_err();
    assert!(matches!(err.kind, DsrvSourceErrorKind::Syntax(_)), "{err}");
    let site = err.location.primary().expect("located syntax error");
    let SourceLabel::Path(path) = site.label() else {
        panic!("expected a filesystem source: {err}");
    };
    assert_eq!(
        std::fs::canonicalize(Path::new(path.as_str())).unwrap(),
        tree.dir
            .join("lib")
            .join("broken.dsrv")
            .canonicalize()
            .unwrap()
    );
    assert_eq!(site.position(), Some((1, 1)));
}

#[test]
fn later_declaration_checks_the_imported_origin() {
    let root = "use experimental::{modules}\nmod b\nuse a::target::*\n";
    let module = "use experimental::{modules}\nmod target\n";
    let source = "use experimental::{modules}\n";
    let same = Scratch::new(
        "same-origin",
        &[
            ("dsrv.toml", "search = [\".\"]\n"),
            ("root.dsrv", root),
            ("b.dsrv", "use experimental::{modules}\nuse a::{self}\n"),
            ("a.dsrv", module),
            ("a/target.dsrv", source),
        ],
    );
    let loaded = smol::block_on(load_specification_file(same.file("root.dsrv"), None)).unwrap();
    let target = loaded
        .modules
        .iter()
        .find(|module| module.path == "a::target")
        .unwrap();
    assert!(
        matches!(&target.origin, ModuleOrigin::Filesystem(path) if Path::new(path).ends_with(Path::new("a").join("target.dsrv"))),
        "{target:?}"
    );

    let conflict = Scratch::new(
        "conflicting-origin",
        &[
            ("app/dsrv.toml", "search = [\"../lib\", \".\"]\n"),
            ("app/root.dsrv", root),
            ("app/b.dsrv", "use experimental::{modules}\nuse a::{self}\n"),
            ("app/a.dsrv", module),
            ("app/a/target.dsrv", source),
            ("lib/a/target.dsrv", source),
        ],
    );
    let error =
        smol::block_on(collect_modules_from_file(conflict.file("app/root.dsrv"))).unwrap_err();
    assert!(
        matches!(error.kind, DsrvSourceErrorKind::Module(ModuleError::ConflictingOrigins { imported, declared, .. })
        if Path::new(&imported).ends_with(Path::new("lib").join("a").join("target.dsrv"))
        && Path::new(&declared).ends_with(Path::new("app").join("a").join("target.dsrv")))
    );
}

#[test]
fn explicit_module_uses_root_relative_path_even_with_manifest() {
    let tree = Scratch::new(
        "declared-origin",
        &[
            ("app/dsrv.toml", "search = [\"../lib\"]\n"),
            ("app/root.dsrv", "use experimental::{modules}\nmod a\n"),
            ("app/a.dsrv", "use experimental::{modules}\n"),
            ("lib/a.dsrv", "invalid search-path copy !!!"),
        ],
    );
    let loaded = smol::block_on(load_specification_file(tree.file("app/root.dsrv"), None)).unwrap();
    let module = loaded
        .modules
        .iter()
        .find(|module| module.path == "a")
        .unwrap();
    assert!(
        matches!(&module.origin, ModuleOrigin::Filesystem(path) if Path::new(path).ends_with(Path::new("app").join("a.dsrv"))),
        "{module:?}"
    );
}

#[test]
fn declared_and_imported_origin_conflicts_in_either_discovery_order() {
    let tree = Scratch::new(
        "ordered-conflict",
        &[
            ("app/dsrv.toml", "search = [\"../lib\", \".\"]\n"),
            ("app/a.dsrv", "use experimental::{modules}\n"),
            ("lib/a.dsrv", "use experimental::{modules}\n"),
        ],
    );
    for declarations in ["mod a\nuse a::{self}", "use a::{self}\nmod a"] {
        let root = tree.file("app/root.dsrv");
        std::fs::write(
            &root,
            format!("use experimental::{{modules}}\n{declarations}\n"),
        )
        .unwrap();
        let error = smol::block_on(collect_modules_from_file(&root)).unwrap_err();
        assert!(
            matches!(error.kind, DsrvSourceErrorKind::Module(ModuleError::ConflictingOrigins { imported, declared, .. })
            if Path::new(&imported) == tree.dir.join("app").join("..").join("lib").join("a.dsrv")
            && Path::new(&declared) == tree.dir.join("app").join("a.dsrv"))
        );
    }
}

#[test]
fn search_skips_a_non_directory_before_the_matching_directory() {
    let tree = Scratch::new(
        "not-directory",
        &[
            ("dsrv.toml", "search = [\"blocked\", \"lib\"]\n"),
            ("root.dsrv", "use experimental::{modules}\nuse a::{self}\n"),
            ("blocked", "a regular file"),
            ("lib/a.dsrv", "use experimental::{modules}\n"),
        ],
    );
    let loaded = smol::block_on(load_specification_file(tree.file("root.dsrv"), None)).unwrap();
    let module = loaded
        .modules
        .iter()
        .find(|module| module.path == "a")
        .unwrap();
    assert!(
        matches!(&module.origin, ModuleOrigin::Filesystem(path) if Path::new(path) == tree.dir.join("lib").join("a.dsrv"))
    );
}

#[test]
fn declarations_in_imported_modules_follow_the_declaring_file_in_either_order() {
    let tree = Scratch::new(
        "imported-child",
        &[
            ("app/dsrv.toml", "search = [\"../lib\", \"../shared\"]\n"),
            ("app/pkg/child.dsrv", "invalid root-relative child !!!"),
            (
                "lib/pkg.dsrv",
                "use experimental::{modules}\nmod child\nuse other::{self}\n",
            ),
            ("lib/pkg/child.dsrv", "use experimental::{modules}\n"),
            ("shared/other.dsrv", "use experimental::{modules}\n"),
        ],
    );
    for imports in [
        "use pkg::{self}\nuse pkg::child::{self}\n",
        "use pkg::child::{self}\nuse pkg::{self}\n",
    ] {
        let root = tree.dir.join("app/root.dsrv");
        std::fs::write(&root, format!("use experimental::{{modules}}\n{imports}")).unwrap();
        let sources = smol::block_on(collect_modules_from_file(&root)).unwrap();
        for (name, expected) in [
            ("pkg::child", tree.dir.join("app/../lib/pkg/child.dsrv")),
            ("other", tree.dir.join("app/../shared/other.dsrv")),
        ] {
            let path = sources
                .paths()
                .find(|path| show_path(path) == name)
                .unwrap();
            assert!(
                matches!(sources.label(path), Some(SourceLabel::Path(label)) if Path::new(label.as_str()) == expected),
                "{name}: {:?}",
                sources.label(path)
            );
        }
    }
}

#[test]
fn manifest_rejects_unknown_fields() {
    let bad_field = Scratch::new(
        "unknown-field",
        &[
            ("dsrv.toml", "unknown_key = true\n"),
            ("root.dsrv", "in x: Int\n"),
        ],
    );
    let err = smol::block_on(load_specification_file(&bad_field.file("root.dsrv"), None))
        .err()
        .expect("unknown manifest field must fail");
    assert!(
        format!("{err:#}").contains("invalid package manifest"),
        "{err:#}"
    );
}

#[test]
fn manifest_detects_cyclic_transitive_imports() {
    let tree = Scratch::new(
        "cycle",
        &[
            ("dsrv.toml", "search = [\".\"]\n"),
            (
                "root.dsrv",
                "use experimental::{modules, functions}\n\
                 use a::{self}\n\
                 in x: Int\n\
                 out y: Int = a::f(x)\n",
            ),
            (
                "a.dsrv",
                "use experimental::{modules, functions}\n\
                 use b::{self}\n\
                 def f(v: Int) -> Int = b::g(v)\n",
            ),
            (
                "b.dsrv",
                "use experimental::{modules, functions}\n\
                 use a::{self}\n\
                 def g(v: Int) -> Int = a::f(v)\n",
            ),
        ],
    );
    let err = smol::block_on(load_specification_file(&tree.file("root.dsrv"), None))
        .err()
        .expect("cyclic imports must error");
    assert!(
        matches!(
            err.kind,
            DsrvSourceErrorKind::Module(ModuleError::ModuleCycle { .. })
        ),
        "{err:#}"
    );
}
