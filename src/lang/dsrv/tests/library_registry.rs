//! Static registry metadata is eager; embedded text and imports remain lazy.

use crate::lang::dsrv::errors::ErrorContext;
use crate::lang::dsrv::{DsrvSourceError, DsrvSourceErrorKind};

use crate::VarName;
use crate::core::{ExecutionPolicy, RuntimeSpec, Semantics, StreamType, Value};
use crate::dsrv_fixtures::WithoutWarnings;
use crate::lang::dsrv::ast::imports::ModuleName;
use crate::lang::dsrv::modules::{
    EmbeddedLibrary, EmbeddedModule, LibraryRegistry, ModuleCollector, ModuleError, ModuleSources,
    load, show_path,
};
use crate::lang::dsrv::source_map::SourceLabel;

use super::support::{elaborate, inputs, run};
use test_log::test;

const ROOT: &str = "use experimental::{modules}\nin x: Int\n";
const VALID: &str = "use experimental::{modules}\ntype T = Int\n";

fn collect(
    root: &str,
    registry: &'static LibraryRegistry,
) -> Result<ModuleSources, DsrvSourceError> {
    ModuleCollector::with_libraries(root, SourceLabel::Path("root.dsrv".into()), registry)?.finish()
}

fn invalid(registry: &'static LibraryRegistry) -> ModuleError {
    match ModuleCollector::with_libraries(ROOT, SourceLabel::Path("root.dsrv".into()), registry) {
        Ok(_) => panic!("unused malformed registrations must fail at injection"),
        Err(DsrvSourceError {
            kind: DsrvSourceErrorKind::Module(error),
            ..
        }) => error,
        Err(error) => panic!("expected a module error, got {error:?}"),
    }
}

#[test]
fn selected_libraries_cannot_own_the_same_package_root() {
    const FIRST: EmbeddedLibrary = EmbeddedLibrary::new(
        &["lib"],
        &[EmbeddedModule {
            path: &["lib", "one"],
            file: "lib/one.dsrv",
            source: VALID,
        }],
    );
    const SECOND: EmbeddedLibrary = EmbeddedLibrary::new(
        &["lib"],
        &[EmbeddedModule {
            path: &["lib", "two"],
            file: "lib/two.dsrv",
            source: VALID,
        }],
    );
    const COMBINED: LibraryRegistry = LibraryRegistry::new(&[FIRST, SECOND]);
    assert!(matches!(
        invalid(&COMBINED),
        ModuleError::DuplicateLibraryRoot { root: "lib" }
    ));
}

#[test]
fn roots_are_unique_within_a_registry() {
    const REGISTRY: LibraryRegistry =
        LibraryRegistry::new(&[EmbeddedLibrary::new(&["lib", "lib"], &[])]);
    assert!(matches!(
        invalid(&REGISTRY),
        ModuleError::DuplicateLibraryRoot { root: "lib" }
    ));
}

#[test]
fn duplicate_module_descriptors_are_rejected_without_an_import() {
    const REGISTRY: LibraryRegistry = LibraryRegistry::new(&[EmbeddedLibrary::new(
        &["lib"],
        &[
            EmbeddedModule {
                path: &["lib", "item"],
                file: "first.dsrv",
                source: VALID,
            },
            EmbeddedModule {
                path: &["lib", "item"],
                file: "second.dsrv",
                source: VALID,
            },
        ],
    )]);
    assert!(matches!(invalid(&REGISTRY),
        ModuleError::DuplicateLibraryModule { path } if path == "lib::item"));
}

#[test]
fn every_registered_root_has_a_valid_module_name() {
    const EMPTY: LibraryRegistry = LibraryRegistry::new(&[EmbeddedLibrary::new(&[""], &[])]);
    const CAPITAL: LibraryRegistry = LibraryRegistry::new(&[EmbeddedLibrary::new(&["Lib"], &[])]);
    const PUNCTUATED: LibraryRegistry =
        LibraryRegistry::new(&[EmbeddedLibrary::new(&["bad-name"], &[])]);
    for (root, registry) in [("", &EMPTY), ("Lib", &CAPITAL), ("bad-name", &PUNCTUATED)] {
        assert!(matches!(invalid(registry),
            ModuleError::InvalidLibraryRoot { root: found } if found == root));
    }
}

#[test]
fn embedded_module_paths_are_nonempty_and_every_segment_is_valid() {
    const EMPTY: LibraryRegistry = LibraryRegistry::new(&[EmbeddedLibrary::new(
        &["lib"],
        &[EmbeddedModule {
            path: &[],
            file: "empty.dsrv",
            source: VALID,
        }],
    )]);
    assert!(matches!(
        invalid(&EMPTY),
        ModuleError::InvalidLibraryModulePath { segment: None, .. }
    ));
    const EMPTY_SEGMENT: LibraryRegistry = LibraryRegistry::new(&[EmbeddedLibrary::new(
        &["lib"],
        &[EmbeddedModule {
            path: &["lib", ""],
            file: "empty-segment.dsrv",
            source: VALID,
        }],
    )]);
    const CAPITAL: LibraryRegistry = LibraryRegistry::new(&[EmbeddedLibrary::new(
        &["lib"],
        &[EmbeddedModule {
            path: &["lib", "Bad"],
            file: "capital.dsrv",
            source: VALID,
        }],
    )]);
    const PUNCTUATED: LibraryRegistry = LibraryRegistry::new(&[EmbeddedLibrary::new(
        &["lib"],
        &[EmbeddedModule {
            path: &["lib", "bad-name"],
            file: "punctuation.dsrv",
            source: VALID,
        }],
    )]);
    for (segment, registry) in [
        ("", &EMPTY_SEGMENT),
        ("Bad", &CAPITAL),
        ("bad-name", &PUNCTUATED),
    ] {
        assert!(matches!(invalid(registry),
            ModuleError::InvalidLibraryModulePath { path, segment: Some(found) }
                if found == segment && path == format!("lib::{segment}")));
    }
}

#[test]
fn each_descriptor_belongs_to_its_component_roots() {
    const REGISTRY: LibraryRegistry = LibraryRegistry::new(&[EmbeddedLibrary::new(
        &["lib"],
        &[EmbeddedModule {
            path: &["other", "item"],
            file: "other/item.dsrv",
            source: VALID,
        }],
    )]);
    assert!(matches!(invalid(&REGISTRY),
        ModuleError::LibraryModuleOutsideRoots { path } if path == "other::item"));
}

#[test]
fn empty_registries_and_owned_roots_without_modules_are_valid() {
    const EMPTY: LibraryRegistry = LibraryRegistry::new(&[]);
    const ROOT_ONLY: LibraryRegistry = LibraryRegistry::new(&[EmbeddedLibrary::new(&["lib"], &[])]);
    for registry in [&EMPTY, &ROOT_ONLY] {
        let sources = collect(ROOT, registry).expect("valid metadata");
        assert_eq!(
            sources.paths().map(show_path).collect::<Vec<_>>(),
            ["the root module"]
        );
    }
}

#[test]
fn valid_unused_metadata_does_not_parse_embedded_source() {
    const REGISTRY: LibraryRegistry = LibraryRegistry::new(&[EmbeddedLibrary::new(
        &["lib"],
        &[EmbeddedModule {
            path: &["lib", "broken"],
            file: "lib/broken.dsrv",
            source: "@",
        }],
    )]);
    assert_eq!(
        collect(ROOT, &REGISTRY)
            .expect("unused source is not parsed")
            .len(),
        1
    );
    let error = collect(
        "use experimental::{modules}\nuse lib::broken\nin x: Int\n",
        &REGISTRY,
    )
    .unwrap_err();
    assert!(matches!(error.kind, DsrvSourceErrorKind::Syntax(_)));
    assert!(error.context.iter().any(|context| matches!(context,
        ErrorContext::Module { path, .. } if show_path(path) == "lib::broken")));
}

const BASE: EmbeddedLibrary = EmbeddedLibrary::new(
    &["base"],
    &[EmbeddedModule {
        path: &["base", "numbers", "integer"],
        file: "base/numbers/integer.dsrv",
        source: "use experimental::{modules, functions}\ntype Count = Int\ndef twice(n: Count) -> Count = n * 2\n",
    }],
);
const CLIENT: EmbeddedLibrary = EmbeddedLibrary::new(
    &["client"],
    &[EmbeddedModule {
        path: &["client", "facade"],
        file: "client/facade.dsrv",
        source: "use experimental::{modules, functions}\nuse base::numbers::integer::*\ntype Amount = Count\ndef apply(n: Amount) -> Amount = twice(n)\n",
    }],
);
const BASE_FIRST: LibraryRegistry = LibraryRegistry::new(&[BASE, CLIENT]);
const CLIENT_FIRST: LibraryRegistry = LibraryRegistry::new(&[CLIENT, BASE]);

#[test]
fn selection_controls_nested_library_availability() {
    const BASE_ONLY: LibraryRegistry = LibraryRegistry::new(&[BASE]);
    const NONE: LibraryRegistry = LibraryRegistry::new(&[]);
    let root = "use experimental::{modules, functions}\nuse base::numbers::integer::*\nin x: Count\nout y: Count = twice(x)\n";
    let sources = collect(root, &BASE_ONLY).expect("the selected library activates");
    assert_eq!(
        sources.paths().map(show_path).collect::<Vec<_>>(),
        ["the root module", "base::numbers::integer"]
    );
    let (parsed, environment) = load(sources, None).expect("the nested module loads");
    crate::lang::dsrv::expand::expand(parsed, environment)
        .unwrap()
        .check()
        .without_warnings()
        .expect("the selected nested module provides its definitions");
    assert!(matches!(
        load(collect(root, &NONE).unwrap(), None),
        Err(DsrvSourceError { kind: DsrvSourceErrorKind::Module(ModuleError::UnknownModule { path, .. }), .. })
            if path == "base::numbers::integer"
    ));
    assert!(matches!(
        load(collect("use experimental::modules\nuse client::facade\nin x: Int\n", &BASE_ONLY).unwrap(), None),
        Err(DsrvSourceError { kind: DsrvSourceErrorKind::Module(ModuleError::UnknownModule { path, .. }), .. }) if path == "client::facade"
    ));
    assert!(matches!(
        collect("use experimental::modules\nuse base::numbers::missing\nin x: Int\n", &BASE_ONLY),
        Err(DsrvSourceError { kind: DsrvSourceErrorKind::Module(ModuleError::UnknownEmbeddedModule { path, .. }), .. })
            if path == "base::numbers::missing"
    ));
}

#[test]
fn selected_libraries_share_nested_dependencies_in_either_order() {
    let root = "use experimental::{modules, functions}\nuse client::facade::*\nin x: Amount\nout y: Amount = apply(x)\n";
    for registry in [&BASE_FIRST, &CLIENT_FIRST] {
        let sources = collect(root, registry).expect("cross-component imports activate");
        assert_eq!(
            sources.paths().map(show_path).collect::<Vec<_>>(),
            [
                "the root module",
                "base::numbers::integer",
                "client::facade"
            ]
        );
        for path in ["base::numbers::integer", "client::facade"] {
            let path = path
                .split("::")
                .map(|segment| ModuleName::new(segment).unwrap())
                .collect::<Vec<_>>();
            assert!(sources.is_embedded(&path));
        }
        let (parsed, environment) = load(sources, None).expect("libraries load");
        let spec = crate::lang::dsrv::expand::expand(parsed, environment).expect("root expands");
        for var in ["x", "y"] {
            assert_eq!(
                spec.type_annotation(&VarName::from(var)),
                Some(&StreamType::Int)
            );
        }
        let (rows, failure) = run(
            RuntimeSpec::Dataflow(ExecutionPolicy::Synchronous),
            Semantics::TypedUntimed,
            elaborate(spec),
            inputs([("x", vec![Value::Int(3), Value::Int(-2)])]),
        );
        assert_eq!(failure, None);
        assert_eq!(
            rows,
            vec![
                [(VarName::from("y"), Value::Int(6))].into(),
                [(VarName::from("y"), Value::Int(-4))].into(),
            ]
        );
        assert_eq!(
            collect(ROOT, registry)
                .expect("unused libraries stay dormant")
                .len(),
            1
        );
    }
}

#[test]
fn the_default_registry_exposes_std_option_without_a_prelude() {
    const STD_ONLY: LibraryRegistry = LibraryRegistry::new(&[EmbeddedLibrary::STDLIB]);
    for registry in [&STD_ONLY, &LibraryRegistry::DEFAULT] {
        assert_eq!(
            collect(ROOT, registry)
                .expect("no implicit activation")
                .len(),
            1
        );
        let sources = collect(
            "use experimental::{modules, generics}\nuse std::option::*\nin x: Option<Int>\n",
            registry,
        )
        .expect("the standard API is registered");
        let (parsed, environment) = load(sources, None).expect("standard library loads");
        let spec = crate::lang::dsrv::expand::expand(parsed, environment).expect("root expands");
        assert!(
            spec.sources()
                .files()
                .any(|(_, file)| file.label().to_string() == "<embedded std/option.dsrv>")
        );
        spec.check()
            .without_warnings()
            .expect("the standard type checks");
    }
}
