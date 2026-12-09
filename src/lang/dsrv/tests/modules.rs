//! Module paths: where a qualified name's module part ends.
//!
//! Parsing resolves nothing, so the boundary is fixed by letter case alone: the
//! leading lowercase segments are the module, and the capitalised one is the
//! type whose tag follows. These tests pin that split and the experiment that
//! gates reaching outside the file at all; what a module path then *means* is
//! resolution's work, which does not exist yet.

use crate::VarName;
use crate::lang::dsrv::LanguageError;
use crate::lang::dsrv::ast::imports::{ImportKind, ModuleName, PathSegment, TypePath, UseTree};
use crate::lang::dsrv::ast::{DsrvSpecification, ExprView};
use crate::lang::dsrv::errors::ResolutionError;
use crate::lang::dsrv::parser::parse_str;
use crate::lang::dsrv::runtime_expression::RuntimeExpressionSite;
use crate::lang::dsrv::source::SourceResolveError;
use crate::lang::dsrv::syntax::{ParsedDeclaration, parse_specification};
use crate::lang::dsrv::{DsrvSourceError, DsrvSourceErrorKind};

use test_log::test;

const HEADER: &str = "use experimental::{tagged_unions, modules}\n";

fn parse(source: &str) -> DsrvSpecification {
    let source = format!("{HEADER}{source}");
    parse_str(&source).unwrap_or_else(|error| panic!("{source}: {error}"))
}

/// The qualifier `y`'s constructor was written with, as it prints.
fn qualifier_of(source: &str) -> Option<String> {
    let spec = parse(source);
    let expression = spec
        .var_expr_ref(&VarName::from("y"))
        .expect("y is defined");
    let ExprView::Constructor(_, _, qualifier) = expression.view() else {
        panic!("expected a constructor, got {expression}");
    };
    qualifier.as_ref().map(TypePath::to_string)
}

/// Expand a program of several files, supplying each module from `sources`
/// as the collector asks for it.
fn program(root: &str, sources: &[(&str, &str)]) -> DsrvSpecification {
    program_result(root, sources).expect("expands")
}

fn program_result(
    root: &str,
    sources: &[(&str, &str)],
) -> Result<DsrvSpecification, DsrvSourceError> {
    use crate::lang::dsrv::modules::{ModuleCollector, show_path};
    let mut collector = ModuleCollector::new(root).expect("a parsable root");
    while let Some(path) = collector.next_request().map(<[ModuleName]>::to_vec) {
        let wanted = show_path(&path);
        let source = sources
            .iter()
            .find(|(name, _)| *name == wanted)
            .unwrap_or_else(|| panic!("no source for {wanted}"))
            .1;
        collector.supply(source).expect("a parsable module");
    }
    let (parsed, environment) = crate::lang::dsrv::modules::load(collector.finish()?, None)?;
    Ok(crate::lang::dsrv::expand::expand(parsed, environment)?)
}

/// The untyped site of `var`'s expression in an unchecked specification:
/// what source supplied to that node would be parsed and expanded against.
fn runtime_expression_at(spec: &DsrvSpecification, var: &str) -> RuntimeExpressionSite {
    RuntimeExpressionSite::unlocated(
        spec.var_expr_ref(&VarName::from(var))
            .expect("the variable is defined"),
    )
}

fn language_error(source: &str) -> LanguageError {
    match parse_str(source) {
        Err(DsrvSourceError {
            kind: DsrvSourceErrorKind::Language(error),
            ..
        }) => error,
        other => panic!("expected a language error for {source:?}, got {other:?}"),
    }
}

const BODY: &str = "in x: Int\nout y\n";

#[test]
fn a_local_qualifier_still_has_no_module() {
    assert_eq!(
        qualifier_of(&format!("{BODY}y = State::Moving(x)\n")),
        Some("State".to_owned()),
    );
}

#[test]
fn one_lowercase_segment_is_a_module() {
    assert_eq!(
        qualifier_of(&format!("{BODY}y = option::Option::Some(x)\n")),
        Some("option::Option".to_owned()),
    );
}

#[test]
fn every_leading_lowercase_segment_joins_the_module_path() {
    assert_eq!(
        qualifier_of(&format!("{BODY}y = lib::opt::Option::Some(x)\n")),
        Some("lib::opt::Option".to_owned()),
    );
}

#[test]
fn a_nullary_constructor_may_also_be_reached_through_a_module() {
    assert_eq!(
        qualifier_of(&format!("{BODY}y = lib::opt::Option::None\n")),
        Some("lib::opt::Option".to_owned()),
    );
}

/// The capitalised segment ends the module path, so what follows it is the
/// tag rather than another module.
#[test]
fn the_capitalised_segment_ends_the_module_path() {
    let spec = parse(&format!("{BODY}y = lib::inner::Colour::Red\n"));
    let expression = spec
        .var_expr_ref(&VarName::from("y"))
        .expect("y is defined");
    let ExprView::Constructor(_, tag, qualifier) = expression.view() else {
        panic!("expected a constructor");
    };
    assert_eq!(tag, "Red");
    let qualifier = qualifier.as_ref().expect("a qualifier");
    assert_eq!(
        qualifier
            .module()
            .iter()
            .map(|segment| segment.to_string())
            .collect::<Vec<_>>(),
        ["lib", "inner"],
    );
    assert_eq!(qualifier.name().as_str(), "Colour");
}

#[test]
fn a_constructor_prints_the_path_it_was_written_with() {
    let spec = parse(&format!("{BODY}y = lib::opt::Option::Some(x)\n"));
    let printed = spec
        .var_expr_ref(&VarName::from("y"))
        .expect("y is defined")
        .to_string();
    assert!(
        printed.contains("lib::opt::Option::Some"),
        "printed as {printed}",
    );
}

#[test]
fn reaching_through_a_module_needs_the_experiment() {
    let error = language_error(&format!(
        "use experimental::{{tagged_unions}}\n{BODY}y = lib::opt::Option::Some(x)\n"
    ));
    assert!(
        matches!(
            &error,
            LanguageError::NeedsExperiment {
                feature: "modules",
                ..
            }
        ),
        "got {error:?}",
    );
}

#[test]
fn a_local_qualifier_does_not_need_the_modules_experiment() {
    let source = format!("use experimental::{{tagged_unions}}\n{BODY}y = State::Moving(x)\n");
    parse_str(&source).expect("a local qualifier needs only tagged_unions");
}

// ---------------------------------------------------------------------------
// `use`: the path and the tree that follows it
// ---------------------------------------------------------------------------

/// Every `use` in a file, as it was written.
fn imports(source: &str) -> Vec<UseTree> {
    let parsed = parse_specification(source).unwrap_or_else(|error| panic!("{source}: {error}"));
    let (_, declarations, _) = parsed.into_parts();
    declarations
        .iter()
        .filter_map(|declaration| match declaration {
            ParsedDeclaration::Use { tree, .. } => Some(tree.clone()),
            _ => None,
        })
        .collect()
}

/// The sole `use` in a file, printed back.
fn import(source: &str) -> String {
    let found = imports(source);
    assert_eq!(found.len(), 1, "expected one use in {source:?}");
    found[0].to_string()
}

#[test]
fn a_grouped_import_keeps_its_path_and_items() {
    assert_eq!(
        import("use lib::inner::{Colour, Label}\nin x: Int\n"),
        "lib::inner::{Colour, Label}",
    );
}

#[test]
fn self_in_a_group_is_a_path_segment_like_any_other() {
    assert_eq!(
        import("use lib::other::{self, Mode, Kind}\nin x: Int\n"),
        "lib::other::{self, Mode, Kind}",
    );
}

#[test]
fn a_group_may_hang_off_a_capitalised_segment() {
    assert_eq!(
        import("use lib::opt::Option::{Some, None}\nin x: Int\n"),
        "lib::opt::Option::{Some, None}",
    );
}

#[test]
fn a_glob_imports_the_whole_module() {
    assert_eq!(import("use store::*\nin x: Int\n"), "store::*");
}

#[test]
fn a_path_with_no_group_imports_one_item() {
    assert_eq!(import("use lib::inner\nin x: Int\n"), "lib::inner");
}

#[test]
fn groups_nest() {
    assert_eq!(
        import("use lib::{inner::{Colour}, other::*}\nin x: Int\n"),
        "lib::{inner::{Colour}, other::*}",
    );
}

#[test]
fn a_segment_is_classified_by_its_case() {
    let found = imports("use lib::opt::Option::{Some}\nin x: Int\n");
    let path = found[0].path();
    assert!(matches!(path[0], PathSegment::Module(_)), "std is a module");
    assert!(
        matches!(path[1], PathSegment::Module(_)),
        "option is a module"
    );
    assert!(matches!(path[2], PathSegment::Name(_)), "Option is a name");
    let ImportKind::Group(items) = found[0].kind() else {
        panic!("expected a group");
    };
    assert!(
        matches!(items[0].path()[0], PathSegment::Name(_)),
        "Some is a name"
    );
}

#[test]
fn self_is_recognised_as_a_segment_not_a_module_called_self() {
    let found = imports("use self::Option::{Some}\nin x: Int\n");
    assert!(matches!(found[0].path()[0], PathSegment::Zelf));
}

/// an item import populates a namespace rather than configuring the file,
/// so it may follow a declaration. `language-libs/dsrv/std/option.dsrv` writes exactly this.
#[test]
fn an_item_import_may_follow_a_declaration() {
    let source = format!(
        "{HEADER}type Option = Union<Some: Int, None>\nuse self::Option::{{Some, None}}\nin x: Int\n"
    );
    parse_str(&source).unwrap_or_else(|error| panic!("{source}: {error}"));
}

#[test]
fn a_late_use_experimental_is_still_an_error() {
    let error = language_error("in x: Int\nuse experimental::{tagged_unions}\n");
    assert!(
        matches!(
            &error,
            LanguageError::HeaderAfterDeclaration {
                keyword: "use experimental",
                ..
            }
        ),
        "got {error:?}",
    );
}

#[test]
fn a_late_language_is_still_an_error_even_after_an_item_import() {
    let source = format!("{HEADER}use lib::inner\nlanguage core\nin x: Int\n");
    match parse_str(&source) {
        Err(DsrvSourceError {
            kind:
                DsrvSourceErrorKind::Language(LanguageError::HeaderAfterDeclaration {
                    keyword: "language",
                    ..
                }),
            ..
        }) => {}
        other => panic!("expected a late-language error, got {other:?}"),
    }
}

#[test]
fn importing_an_item_needs_the_modules_experiment() {
    let error = language_error("use experimental::{tagged_unions}\nuse lib::inner\nin x: Int\n");
    assert!(
        matches!(
            &error,
            LanguageError::NeedsExperiment {
                feature: "modules",
                ..
            }
        ),
        "got {error:?}",
    );
}

#[test]
fn use_experimental_still_enables_features_by_name_and_by_glob() {
    parse_str("use experimental::{tagged_unions, modules}\nin x: Int\n").expect("named");
    parse_str("use experimental::*\nin x: Int\n").expect("glob");
}

#[test]
fn an_unknown_experiment_is_still_named_in_the_error() {
    let error = language_error("use experimental::{teleporting}\nin x: Int\n");
    assert!(
        matches!(&error, LanguageError::UnknownFeature { name, .. } if name == "teleporting"),
        "got {error:?}",
    );
}

/// An experiment may be named without braces. The first segment decides that
/// a line is the header form, so this is not read as an item import.
#[test]
fn an_experiment_may_be_named_without_a_group() {
    parse_str("use experimental::tagged_unions\nin x: Int\nout y\ny = State::Moving(x)\n")
        .expect("unbraced experiment");
}

#[test]
fn an_unbraced_unknown_experiment_is_still_named() {
    let error = language_error("use experimental::teleporting\nin x: Int\n");
    assert!(
        matches!(&error, LanguageError::UnknownFeature { name, .. } if name == "teleporting"),
        "got {error:?}",
    );
}

#[test]
fn use_experimental_with_nothing_after_it_is_not_an_experiment() {
    let error = language_error("use experimental\nin x: Int\n");
    assert!(
        matches!(&error, LanguageError::UnknownFeature { .. }),
        "got {error:?}",
    );
}

// ---------------------------------------------------------------------------
// `mod`: naming a submodule
// ---------------------------------------------------------------------------

/// Every `mod` path in a file, each printed as it was written.
fn modules(source: &str) -> Vec<String> {
    let parsed = parse_specification(source).unwrap_or_else(|error| panic!("{source}: {error}"));
    let (_, declarations, _) = parsed.into_parts();
    declarations
        .iter()
        .filter_map(|declaration| match declaration {
            ParsedDeclaration::Mod { path, .. } => Some(
                path.iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("::"),
            ),
            _ => None,
        })
        .collect()
}

#[test]
fn a_module_is_declared_by_name() {
    assert_eq!(modules("mod store\nin x: Int\n"), ["store"]);
}

#[test]
fn a_module_declaration_may_nest() {
    assert_eq!(modules("mod lib::inner\nin x: Int\n"), ["lib::inner"]);
}

#[test]
fn several_modules_may_be_declared() {
    assert_eq!(
        modules("mod store\nmod lib::inner\nin x: Int\n"),
        ["store", "lib::inner"],
    );
}

#[test]
fn a_declared_module_must_be_lowercase() {
    assert!(
        parse_specification("mod Second\nin x: Int\n").is_err(),
        "a capitalised name is a type, not a module",
    );
}

#[test]
fn self_does_not_name_a_module_to_declare() {
    assert!(parse_specification("mod self\nin x: Int\n").is_err());
}

#[test]
fn declaring_a_module_needs_the_experiment() {
    let error = program_result(
        "use experimental::{tagged_unions}\nmod store\nin x: Int\n",
        &[("store", "")],
    )
    .expect_err("modules need their experiment");
    assert!(
        matches!(
            &error,
            DsrvSourceError {
                kind: DsrvSourceErrorKind::Language(LanguageError::NeedsExperiment {
                    feature: "modules",
                    ..
                }),
                ..
            }
        ),
        "got {error:?}",
    );
}

/// `mod` pulls a file into the program, so unlike an item import it stays
/// in the header region.
#[test]
fn a_module_declaration_may_not_follow_a_declaration() {
    let error = program_result(&format!("{HEADER}in x: Int\nmod store\n"), &[("store", "")])
        .expect_err("mod stays in the header");
    assert!(
        matches!(
            &error,
            DsrvSourceError {
                kind: DsrvSourceErrorKind::Language(LanguageError::HeaderAfterDeclaration {
                    keyword: "mod",
                    ..
                }),
                ..
            }
        ),
        "got {error:?}",
    );
}

#[test]
fn a_module_declaration_may_precede_an_item_import() {
    let source = format!("{HEADER}mod store\nuse store::*\nin x: Int\n");
    program(&source, &[("store", "")]);
}

#[test]
fn type_globs_and_constructor_imports_keep_source_order() {
    use crate::core::StreamType;

    let a = format!("{HEADER}type Selected = Int\ntype First = Union<Hit: Int>\n");
    let z = format!("{HEADER}type Selected = Str\ntype Second = Union<Hit: Str>\n");
    for (imports, selected, constructor) in [
        (
            "use a::*\nuse z::*\nuse a::First::Hit\nuse z::Second::Hit\n",
            StreamType::Str,
            "Second",
        ),
        (
            "use z::*\nuse a::*\nuse z::Second::Hit\nuse a::First::Hit\n",
            StreamType::Int,
            "First",
        ),
    ] {
        let source = format!("{HEADER}mod a\nmod z\n{imports}in x: Selected\nout y = Hit(x)\n");
        let spec = program(&source, &[("a", &a), ("z", &z)]);
        assert_eq!(spec.type_annotation(&VarName::from("x")), Some(&selected));
        assert_eq!(
            spec.source_context()
                .constructor_union(&"Hit".into())
                .map(TypePath::to_string),
            Some(constructor.to_owned()),
        );
        spec.check()
            .discard_warnings()
            .expect("the last constructor import accepts the selected type");
    }
}

#[test]
fn repeated_module_imports_keep_glob_values_and_self_imports() {
    use super::support::{elaborate, inputs, run_both};
    use crate::core::Value;

    const FEATURES: &str = "use experimental::{modules, functions, constants}\n";
    let store = format!("{FEATURES}use self::*\nconst c: Int = 3\ndef f() -> Int = c\n");
    for imports in [
        "use store::*\nuse store\n",
        "use store\nuse store::*\nuse store::*\n",
    ] {
        let source = format!(
            "{FEATURES}mod store\n{imports}in pulse: Int\n\
             out y: (Int, Int, Int) = Tuple(c + f(), store::c + store::f(), \
             dynamic(\"c + f()\": Int))\nout tick: Int = pulse\n"
        );
        let spec = program(&source, &[("store", &store)]);
        let (rows, failure) = run_both(elaborate(spec), inputs([("pulse", vec![Value::Int(1)])]));
        assert_eq!(failure, None, "{source}");
        assert_eq!(rows.len(), 1, "{source}: {rows:?}");
        assert_eq!(
            rows[0][&VarName::from("y")],
            Value::Tuple(vec![Value::Int(6); 3].into()),
            "{source}",
        );
    }
}

#[test]
fn a_string_can_omit_an_unused_module_but_a_collector_requires_it() {
    use crate::lang::dsrv::modules::ModuleCollector;
    let source = "use experimental::{modules}\nmod helper\nin x: Int\n";
    parse_str(source).expect("an unused module need not be supplied to a string");
    let error = ModuleCollector::new(source).unwrap().finish().unwrap_err();
    assert!(matches!(error.kind, DsrvSourceErrorKind::Module(
        crate::lang::dsrv::modules::ModuleError::MissingModule { path }
    ) if path == "helper"));
    use crate::dsrv_fixtures::WithoutWarnings;
    program(
        source,
        &[("helper", "use experimental::{modules}\ntype Count = Int\n")],
    )
    .check()
    .without_warnings()
    .expect("an explicitly supplied module loads and checks");
}

// ---------------------------------------------------------------------------
// Qualified names in type position
// ---------------------------------------------------------------------------

fn resolve_error(source: &str) -> SourceResolveError {
    let source = format!("{HEADER}{source}");
    match parse_str(&source) {
        Err(DsrvSourceError {
            kind: DsrvSourceErrorKind::Resolution(ResolutionError::Source(error)),
            ..
        }) => error,
        other => panic!("expected a resolution error for {source:?}, got {other:?}"),
    }
}

/// One segment is the type itself whatever its case, so an alias written in
/// lowercase keeps working and is not read as a module.
#[test]
fn one_segment_in_type_position_is_a_local_name() {
    let spec = parse("type count = Int\nin x: count\n");
    assert_eq!(
        spec.type_annotations().get(&VarName::from("x")),
        Some(&crate::core::StreamType::Int),
    );
}

#[test]
fn a_type_may_be_named_through_a_module() {
    // It cannot resolve until imports populate the namespace, but it parses
    // and the failure names the whole path rather than one segment.
    let error = resolve_error("in x: lib::inner::Colour\n");
    assert!(
        matches!(&error, SourceResolveError::UnknownAlias { name, .. }
            if name.to_string() == "lib::inner::Colour"),
        "got {error:?}",
    );
}

#[test]
fn a_qualified_type_may_take_generic_arguments() {
    let source = "use experimental::{tagged_unions, modules, generics}\n                  in x: lib::inner::Boxed<Int>\n";
    let error = match parse_str(source) {
        Err(DsrvSourceError {
            kind: DsrvSourceErrorKind::Resolution(ResolutionError::Source(error)),
            ..
        }) => error,
        other => panic!("expected a resolution error, got {other:?}"),
    };
    assert!(
        matches!(&error, SourceResolveError::UnknownAlias { name, .. }
            if name.to_string() == "lib::inner::Boxed"),
        "got {error:?}",
    );
}

#[test]
fn a_qualified_type_name_needs_the_modules_experiment() {
    let error = language_error("use experimental::{tagged_unions}\nin x: lib::inner::Colour\n");
    assert!(
        matches!(
            &error,
            LanguageError::NeedsExperiment {
                feature: "modules",
                ..
            }
        ),
        "got {error:?}",
    );
}

#[test]
fn an_internal_alias_needs_the_modules_experiment() {
    let error = language_error(
        "use experimental::{tagged_unions}\ninternal type Hidden = Int\nin x: Int\n",
    );
    assert!(
        matches!(
            &error,
            LanguageError::NeedsExperiment {
                feature: "modules",
                ..
            }
        ),
        "got {error:?}",
    );
}

#[test]
fn an_internal_alias_is_an_ordinary_type_in_its_own_file() {
    let spec = parse("internal type Hidden = Int\nin x: Hidden\n");
    assert_eq!(
        spec.type_annotations().get(&VarName::from("x")),
        Some(&crate::core::StreamType::Int),
    );
}

// ---------------------------------------------------------------------------
// `def`: pure functions
// ---------------------------------------------------------------------------

const FUNCTIONS: &str = "use experimental::{functions}\n";

/// Every `def` the library writes, in the four shapes it uses.
#[test]
fn a_def_parses_in_every_shape_the_library_uses() {
    for source in [
        format!("{FUNCTIONS}def twice(n: Int) -> Int = n * 2\nin x: Int\n"),
        format!("use experimental::{{functions, generics}}\ndef id<T>(v: T) -> T = v\nin x: Int\n"),
        format!("{FUNCTIONS}def ap(f: (Int -> Bool), n: Int) -> Bool = f(n)\nin x: Int\n"),
        format!(
            "use experimental::{{functions, modules}}\ninternal def hid(n: Int) -> Int = n\nin x: Int\n"
        ),
    ] {
        parse_specification(&source).unwrap_or_else(|error| panic!("{source}: {error}"));
    }
}

/// A def owns a parsed root. If expansion did not consume it in declaration
/// order, every later equation would silently take the wrong tree — which
/// type-checks and gives wrong answers.
#[test]
fn an_equation_after_a_def_still_takes_its_own_expression() {
    let spec = parse_str(&format!(
        "{FUNCTIONS}def twice(n: Int) -> Int = n * 2\nin x: Int\nout y: Int\ny = x + 1\n"
    ))
    .expect("parses");
    let printed = spec
        .var_expr_ref(&VarName::from("y"))
        .expect("y is defined")
        .to_string();
    assert!(printed.contains('+'), "y kept its own body, got {printed}");
}

#[test]
fn a_def_needs_the_functions_experiment() {
    let error = language_error("def twice(n: Int) -> Int = n * 2\nin x: Int\n");
    assert!(
        matches!(
            &error,
            LanguageError::NeedsExperiment {
                feature: "functions",
                ..
            }
        ),
        "got {error:?}",
    );
}

#[test]
fn an_internal_def_needs_the_modules_experiment_too() {
    let error = language_error(&format!(
        "{FUNCTIONS}internal def hid(n: Int) -> Int = n\nin x: Int\n"
    ));
    assert!(
        matches!(
            &error,
            LanguageError::NeedsExperiment {
                feature: "modules",
                ..
            }
        ),
        "got {error:?}",
    );
}

/// Text supplied at runtime is expanded where the node stands, so it may
/// call the defs that node's file could. The body is inlined into the text
/// exactly as it is into an equation.
#[test]
fn text_supplied_at_runtime_may_call_a_def() {
    let spec = parse_str(&format!(
        "{FUNCTIONS}def twice(n: Int) -> Int = n * 2\nin x: Int\nout y: Int\ny = dynamic(\"1\": Int)\n"
    ))
    .expect("parses");
    let expr = runtime_expression_at(&spec, "y")
        .parse("twice(x)")
        .expect("the text may call twice");
    let printed = expr.to_string();
    assert!(
        printed.contains('*') && !printed.contains("twice"),
        "the call was inlined, got {printed}",
    );
}

/// A file that declares no def leaves its nodes carrying nothing, so a call
/// in its runtime expression source names a variable, as it did before defs existed.
#[test]
fn text_supplied_at_runtime_calls_nothing_where_no_def_was_declared() {
    let spec = parse_str("in x: Int\nout y: Int\ny = dynamic(\"1\": Int)\n").expect("parses");
    let expr = runtime_expression_at(&spec, "y")
        .parse("twice(x)")
        .expect("parses");
    assert!(
        expr.to_string().contains("twice"),
        "the name was left alone, got {expr}",
    );
}

/// What runtime expression source may call is part of the node, not of the program: a
/// def declared after the node is still one the node's file declared.
#[test]
fn text_supplied_at_runtime_may_call_a_def_declared_after_the_node() {
    let spec = parse_str(&format!(
        "{FUNCTIONS}in x: Int\nout y: Int\ny = dynamic(\"1\": Int)\ndef twice(n: Int) -> Int = n * 2\n"
    ))
    .expect("parses");
    let expr = runtime_expression_at(&spec, "y")
        .parse("twice(x)")
        .expect("the text may call twice");
    assert!(expr.to_string().contains('*'), "got {expr}");
}

/// Runtime expression source a def's own body supplies is expanded the same way, so a
/// def may be called from inside text nested in a call to another.
#[test]
fn source_nested_in_a_runtime_expression_may_call_a_def_in_turn() {
    let spec = parse_str(&format!(
        "{FUNCTIONS}def twice(n: Int) -> Int = n * 2\nin x: Int\nout y: Int\ny = dynamic(\"1\": Int)\n"
    ))
    .expect("parses");
    let outer = runtime_expression_at(&spec, "y")
        .parse("dynamic(\"1\": Int)")
        .expect("the text may name another dynamic");
    let inner = RuntimeExpressionSite::unlocated(outer.as_ref());
    let expr = inner
        .parse("twice(x)")
        .expect("the nested text may call it");
    assert!(expr.to_string().contains('*'), "got {expr}");
}

/// The runtime expression source of a node in a file that took defs from elsewhere may
/// call them too, by the same names its own expressions could.
#[test]
fn text_supplied_at_runtime_may_call_an_imported_def() {
    let spec = program(
        "use experimental::{modules, functions}\nmod store\nuse store::*\nin x: Int\nout y: Int\ny = dynamic(\"1\": Int)\n",
        &[(
            "store",
            "use experimental::{modules, functions}\ndef twice(n: Int) -> Int = n * 2\n",
        )],
    );
    for text in ["twice(x)", "store::twice(x)"] {
        let expr = runtime_expression_at(&spec, "y")
            .parse(text)
            .unwrap_or_else(|error| panic!("{text}: {error}"));
        let printed = expr.to_string();
        assert!(
            printed.contains('*') && !printed.contains("twice"),
            "{text} was inlined, got {printed}",
        );
    }
}

/// What a module keeps to itself stays hidden from the text supplied to
/// another module's node, as it is from that module's own expressions.
#[test]
fn text_supplied_at_runtime_cannot_call_an_internal_def() {
    let spec = program(
        "use experimental::{modules, functions}\nmod store\nuse store::*\nin x: Int\nout y: Int\ny = dynamic(\"1\": Int)\n",
        &[(
            "store",
            "use experimental::{modules, functions}\ninternal def twice(n: Int) -> Int = n * 2\n",
        )],
    );
    let expr = runtime_expression_at(&spec, "y")
        .parse("twice(x)")
        .expect("parses");
    assert!(
        expr.to_string().contains("twice"),
        "the name was left alone, got {expr}",
    );
}

// ---------------------------------------------------------------------------
// A value named through a module
// ---------------------------------------------------------------------------

/// Restricting the constructor qualifier to capitalised names left a
/// lowercase-qualified call unparseable. It parses again, as a module item.
#[test]
fn a_value_may_be_named_through_a_module() {
    let source = format!(
        "use experimental::{{modules, functions}}\nin x: Int\nout y: Int\ny = store::twice(x)\n"
    );
    parse_specification(&source).unwrap_or_else(|error| panic!("{source}: {error}"));
}

#[test]
fn a_module_item_and_a_constructor_qualifier_are_told_apart() {
    // `a::b` is an item; `a::B::C` keeps the qualifier list going.
    for source in [
        "use experimental::{modules, functions}\nin x: Int\nout y: Int\ny = lib::inner::twice(x)\n",
        "use experimental::{modules, tagged_unions}\nin x: Int\nout y\ny = lib::inner::Colour::Red\n",
    ] {
        parse_specification(source).unwrap_or_else(|error| panic!("{source}: {error}"));
    }
}

/// Until a def is inlined, a qualified value names nothing; the message says
/// so rather than reporting an unknown variable.
#[test]
fn a_module_item_naming_no_function_is_refused() {
    let error = resolve_error("in x: Int\nout y: Int\ny = store::twice(x)\n");
    assert!(
        matches!(&error, SourceResolveError::UnknownModuleItem { name, .. }
            if name == "store::twice"),
        "got {error:?}",
    );
}

#[test]
fn naming_a_value_through_a_module_needs_the_experiment() {
    let error = language_error(
        "use experimental::{functions}\nin x: Int\nout y: Int\ny = store::twice(x)\n",
    );
    assert!(
        matches!(
            &error,
            LanguageError::NeedsExperiment {
                feature: "modules",
                ..
            }
        ),
        "got {error:?}",
    );
}

// ---------------------------------------------------------------------------
// Inlining a call to a def
// ---------------------------------------------------------------------------

/// A call becomes an immediate lambda application, so the body appears at
/// the call site rather than the name.
#[test]
fn a_call_to_a_def_is_inlined() {
    let spec = parse_str(&format!(
        "{FUNCTIONS}def twice(n: Int) -> Int = n * 2\nin x: Int\nout y: Int\ny = twice(x)\n"
    ))
    .expect("parses");
    let printed = spec
        .var_expr_ref(&VarName::from("y"))
        .expect("y is defined")
        .to_string();
    assert!(
        printed.contains('*') && !printed.contains("twice"),
        "expected the body, got {printed}",
    );
}

#[test]
fn a_def_may_be_called_more_than_once() {
    let spec = parse_str(&format!(
        "{FUNCTIONS}def twice(n: Int) -> Int = n * 2\nin x: Int\nout y: Int\ny = twice(x) + twice(x)\n"
    ))
    .expect("parses");
    let printed = spec
        .var_expr_ref(&VarName::from("y"))
        .expect("y is defined")
        .to_string();
    assert_eq!(
        printed.matches('*').count(),
        2,
        "one body per call: {printed}"
    );
}

#[test]
fn a_def_may_call_another_def() {
    let spec = parse_str(&format!(
        "{FUNCTIONS}def twice(n: Int) -> Int = n * 2\ndef quad(n: Int) -> Int = twice(twice(n))\nin x: Int\nout y: Int\ny = quad(x)\n"
    ))
    .expect("parses");
    let printed = spec
        .var_expr_ref(&VarName::from("y"))
        .expect("y is defined")
        .to_string();
    assert!(
        !printed.contains("quad") && !printed.contains("twice"),
        "got {printed}"
    );
}

#[test]
fn a_def_may_call_a_later_declaration() {
    use super::support::{elaborate, inputs, run};
    use crate::core::{ExecutionPolicy, RuntimeSpec, Semantics, Value};

    let spec = parse_str(&format!(
        "{FUNCTIONS}def quad(n: Int) -> Int = twice(twice(n))\ndef twice(n: Int) -> Int = n * 2\nin x: Int\nout y: Int = quad(x)\n"
    ))
    .expect("forward calls expand");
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
            [(VarName::from("y"), Value::Int(12))].into(),
            [(VarName::from("y"), Value::Int(-8))].into(),
        ]
    );
}

#[test]
fn a_def_defined_in_terms_of_itself_is_refused() {
    let source = format!(
        "{FUNCTIONS}def loop(n: Int) -> Int = loop(n)\nin x: Int\nout y: Int\ny = loop(x)\n"
    );
    assert!(parse_str(&source).is_err(), "recursion must be refused");
}

#[test]
fn calling_a_def_with_the_wrong_number_of_arguments_is_refused() {
    let source = format!(
        "{FUNCTIONS}def twice(n: Int) -> Int = n * 2\nin x: Int\nout y: Int\ny = twice(x, x)\n"
    );
    assert!(parse_str(&source).is_err(), "arity must be checked");
}
