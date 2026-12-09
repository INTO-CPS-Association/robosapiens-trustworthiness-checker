//! Code inlined from another module keeps the environment it was written in.
//!
//! A def's body is judged by the header of the module that wrote it and
//! resolves names in that module's namespace, wherever it is called from;
//! the arguments a caller writes are the caller's. Text supplied at run time
//! to a `dynamic` a library wrote is read where the library wrote it. Which
//! runtimes may ensure_runtime_support any of it is still the program's to decide.

use crate::lang::dsrv::{DsrvSourceError, DsrvSourceErrorKind};
use contiguous_tree::TreeCursorExt;

use crate::Value;
use crate::VarName;
use crate::dataflow::DataflowMonitor;
use crate::dsrv_fixtures::WithoutWarnings;
use crate::lang::dsrv::ast::imports::ModuleName;
use crate::lang::dsrv::ast::{DsrvSpecification, ExprRef};
use crate::lang::dsrv::expand::language::{Dialect, LanguageError};
use crate::lang::dsrv::modules::{ModuleCollector, show_path};
use crate::lang::dsrv::runtime_expression::{
    RuntimeExpressionError, RuntimeExpressionSite, is_runtime_expression,
};
use crate::lang::dsrv::source_map::{OwnedSite, SourceLabel};
use crate::lang::dsrv::span::Span;

use test_log::test;

const ROOT: &str = "use experimental::{modules, functions}\n";

/// Expand a program whose root is `root.dsrv` and whose modules are
/// supplied from `modules`, each labelled `<prefix><module>.dsrv`.
fn expand_labelled(
    root: &str,
    modules: &[(&str, &str)],
    prefix: &str,
) -> Result<DsrvSpecification, DsrvSourceError> {
    let label = |name: &str| SourceLabel::Path(format!("{prefix}{name}.dsrv").into());
    let mut collector = ModuleCollector::with_label(root, label("root")).expect("a parsable root");
    while let Some(module) = collector.next_request().map(<[ModuleName]>::to_vec) {
        let wanted = show_path(&module);
        let text = modules
            .iter()
            .find(|(name, _)| *name == wanted)
            .unwrap_or_else(|| panic!("no source for {wanted}"))
            .1;
        collector
            .supply_labelled(text, label(&wanted))
            .expect("a parsable module");
    }
    collector.finish().expect("collected").expand(None)
}

fn expand(root: &str, modules: &[(&str, &str)]) -> Result<DsrvSpecification, DsrvSourceError> {
    expand_labelled(root, modules, "")
}

fn program(root: &str, modules: &[(&str, &str)]) -> DsrvSpecification {
    expand(root, modules).unwrap_or_else(|error| panic!("{root}: {error}"))
}

fn body(spec: &DsrvSpecification, var: &str) -> String {
    spec.var_expr_ref(&VarName::from(var))
        .expect("the stream is defined")
        .to_string()
}

fn evaluate_only_output(specification: DsrvSpecification) -> Value {
    let elaborated = specification
        .check_and_elaborate()
        .without_warnings()
        .unwrap();
    let mut monitor = DataflowMonitor::compile_checked(elaborated).unwrap();
    let mut output = vec![Value::NoVal; monitor.output_vars().len()];
    monitor.evaluate(&[], &mut output).unwrap();
    output.pop().unwrap()
}

fn runtime_node<'a>(spec: &'a DsrvSpecification, var: &str) -> ExprRef<'a> {
    spec.var_expr_ref(&VarName::from(var))
        .expect("the stream is defined")
        .postorder()
        .find(|node| is_runtime_expression(*node))
        .expect("a dynamic node")
}

/// What text supplied to `var`'s `dynamic` is read against.
fn site(spec: &DsrvSpecification, var: &str) -> RuntimeExpressionSite {
    RuntimeExpressionSite::unlocated(runtime_node(spec, var))
}

/// The experiment a refused program needed, and the text it was refused at.
fn needed<'a>(error: DsrvSourceError, root: &'a str) -> (&'static str, &'a str) {
    match error {
        DsrvSourceError {
            kind:
                DsrvSourceErrorKind::Language(LanguageError::NeedsExperiment { feature, span, .. }),
            ..
        } => (feature, &root[span.to_range()]),
        other => panic!("expected a missing experiment, got {other:?}"),
    }
}

fn text_at(root: &str, span: Span) -> &str {
    &root[span.to_range()]
}

// -----------------------------------------------------------------------------
// Whose header authorises syntax
// -----------------------------------------------------------------------------

const MATCHING_LIB: &str = "use experimental::{modules, functions, pattern_matching}\n\
    def half() -> Int = match(true) { true -> 1, _ -> 0, }\n\
    def good(n: Int) -> Int = n * 2\n";

const PLAIN_LIB: &str = "use experimental::{modules, functions}\n\
    def half() -> Int = match(true) { true -> 1, _ -> 0, }\n\
    def good(n: Int) -> Int = n * 2\n";

#[test]
fn a_library_body_may_use_syntax_its_own_header_enables() {
    let spec = program(
        &format!("{ROOT}mod lib\nuse lib\nout y: Int\ny = lib::half()\n"),
        &[("lib", MATCHING_LIB)],
    );
    spec.check()
        .discard_warnings()
        .expect("the library's match expression checks");
}

#[test]
fn a_library_body_may_not_use_syntax_only_its_caller_enables() {
    let root = "use experimental::{modules, functions, pattern_matching}\n\
        mod lib\nuse lib\nout y: Int\ny = lib::half()\n";
    let error = expand(root, &[("lib", PLAIN_LIB)])
        .expect_err("the library did not opt in to pattern matching");
    // Reported at the call, which is where inlined code is placed.
    assert_eq!(needed(error, root), ("pattern_matching", "lib::half()"));
}

#[test]
fn a_callers_argument_is_judged_by_the_callers_header() {
    let matching_root = "use experimental::{modules, functions, pattern_matching}\n\
        mod lib\nuse lib\nin x: Int\nout y: Int\n\
        y = lib::good(match(true) { true -> x, _ -> 0, })\n";
    program(matching_root, &[("lib", PLAIN_LIB)]);

    let plain_root = "use experimental::{modules, functions}\n\
        mod lib\nuse lib\nin x: Int\nout y: Int\n\
        y = lib::good(match(true) { true -> x, _ -> 0, })\n";
    let error = expand(plain_root, &[("lib", MATCHING_LIB)])
        .expect_err("the caller did not opt in to pattern matching");
    assert_eq!(
        needed(error, plain_root),
        ("pattern_matching", "match(true) { true -> x, _ -> 0, }")
    );
}

/// Code reached through a module in between is judged by the module that
/// wrote it, not by the one that relayed it.
#[test]
fn relayed_code_is_judged_by_the_module_that_wrote_it() {
    let mid = |experiments: &str| {
        format!(
            "use experimental::{{{experiments}}}\nmod leaf\nuse mid::leaf\n\
             def relay() -> Int = mid::leaf::half()\n"
        )
    };
    let root = format!("{ROOT}mod mid\nuse mid\nout y: Int\ny = mid::relay()\n");
    program(
        &root,
        &[
            ("mid", &mid("modules, functions")),
            ("mid::leaf", MATCHING_LIB),
        ],
    );
    let error = expand(
        &root,
        &[
            ("mid", &mid("modules, functions, pattern_matching")),
            ("mid::leaf", PLAIN_LIB),
        ],
    )
    .expect_err("the leaf did not opt in");
    assert_eq!(needed(error, &root), ("pattern_matching", "mid::relay()"));
}

// -----------------------------------------------------------------------------
// Whose names a body resolves
// -----------------------------------------------------------------------------

#[test]
fn a_library_body_resolves_types_in_its_own_namespace() {
    let lib = "use experimental::{modules, functions}\ntype Meters = Int\n\
        def further(m: Meters) -> Meters = m + 1\n";
    let spec = program(
        &format!("{ROOT}mod lib\nuse lib\nin x: Int\nout y: Int\ny = lib::further(x)\n"),
        &[("lib", lib)],
    );
    spec.check()
        .discard_warnings()
        .expect("Meters is the library's name");
}

/// A root alias of the same name does not change what the library meant.
#[test]
fn a_callers_alias_does_not_shadow_the_librarys() {
    let lib = "use experimental::{modules, functions}\ntype Measure = Float\n\
        def scale(n: Int) -> Float = n as Measure\n";
    let spec = program(
        &format!(
            "{ROOT}mod lib\nuse lib\ntype Measure = Str\nin x: Int\nout y: Float\ny = lib::scale(x)\n"
        ),
        &[("lib", lib)],
    );
    assert!(
        body(&spec, "y").contains("as Float"),
        "{}",
        body(&spec, "y")
    );
    spec.check()
        .discard_warnings()
        .expect("the library's Measure is a Float");
}

/// A bare tag is a constructor where its module took on tagged unions, and
/// its union is the one that module imported the tag from.
#[test]
fn a_library_constructor_resolves_in_the_librarys_namespace() {
    let lib = "use experimental::{modules, functions, tagged_unions}\n\
        type State = Union<Stopped, Moving: Int>\nuse self::State::*\n\
        def start(n: Int) -> State = Moving(n)\n";
    let spec = program(
        &format!("{ROOT}mod lib\nuse lib\nin x: Int\nout y\ny = lib::start(x)\n"),
        &[("lib", lib)],
    );
    spec.check()
        .discard_warnings()
        .expect("the library imported its own tags");
}

const CONSTANTS: &str = "use experimental::{modules, functions, constants}\n";

#[test]
fn a_library_body_names_its_own_constants_not_the_callers() {
    let lib = format!("{CONSTANTS}const factor: Int = 2\ndef scaled(n: Int) -> Int = n * factor\n");
    let spec = program(
        &format!(
            "{CONSTANTS}mod lib\nuse lib\nconst factor: Int = 100\n\
             in x: Int\nout y: Int\ny = lib::scaled(x)\n"
        ),
        &[("lib", &lib)],
    );
    let written = body(&spec, "y");
    assert!(
        written.contains('2') && !written.contains("100"),
        "{written}"
    );
}

#[test]
fn a_callers_constant_does_not_capture_a_library_parameter() {
    let lib = format!("{CONSTANTS}def inc(limit: Int) -> Int = limit + 1\n");
    let spec = program(
        &format!(
            "{CONSTANTS}mod lib\nuse lib\nconst limit: Int = 100\n\
             in x: Int\nout y: Int\ny = lib::inc(x)\n"
        ),
        &[("lib", &lib)],
    );
    assert!(!body(&spec, "y").contains("100"), "{}", body(&spec, "y"));
}

#[test]
fn definition_constants_do_not_capture_function_or_nested_binders() {
    let local = format!(
        "{}const n: Int = 100\n\
         def f() -> Int = n\n\
         def g(n: Int) -> Int = f()\n\
         out y: Int\ny = g(7)\n",
        ROOT.replace("functions}", "functions, constants}")
    );
    assert_eq!(evaluate_only_output(program(&local, &[])), Value::Int(100));
    let lambda = local.replace("y = g(7)", "y = (\\n: Int -> f())(7)");
    assert_eq!(evaluate_only_output(program(&lambda, &[])), Value::Int(100));

    let root = format!("{ROOT}mod lib\nuse lib\nout y: Int\ny = lib::read(2)\n");
    let function = format!(
        "{}const n: Int = 100\ndef read(n: Int) -> Int = n + 1\n",
        ROOT.replace("functions}", "functions, constants}")
    );
    assert_eq!(
        evaluate_only_output(program(&root, &[("lib", &function)])),
        Value::Int(3)
    );

    let lambda = function.replace("n + 1", "(\\n: Int -> n + 1)(n)");
    assert_eq!(
        evaluate_only_output(program(&root, &[("lib", &lambda)])),
        Value::Int(3)
    );

    let root = format!(
        "{}mod lib\nuse lib\n\
         type State = Union<Moving: Int>\nout y: Int\ny = lib::read(Moving(2))\n",
        ROOT.replace("functions}", "functions, tagged_unions}")
    );
    let matched = format!(
        "{}const n: Int = 100\n\
         type State = Union<Moving: Int>\n\
         def read(state: State) -> Int = match(state) {{ Moving(n) -> n + 1, }}\n",
        ROOT.replace(
            "functions}",
            "functions, constants, tagged_unions, pattern_matching}"
        )
    );
    assert_eq!(
        evaluate_only_output(program(&root, &[("lib", &matched)])),
        Value::Int(3)
    );

    let root = format!(
        "{}mod lib\nuse lib\n\
         type State = Union<Moving: Int>\nout y: Bool\ny = lib::is_two(Moving(2))\n",
        ROOT.replace("functions}", "functions, tagged_unions}")
    );
    let matched = format!(
        "{}const n: Int = 100\n\
         type State = Union<Moving: Int>\n\
         def is_two(state: State) -> Bool = matches(state, Moving(n) if n == 2)\n",
        ROOT.replace(
            "functions}",
            "functions, constants, tagged_unions, pattern_matching}"
        )
    );
    assert_eq!(
        evaluate_only_output(program(&root, &[("lib", &matched)])),
        Value::Bool(true)
    );
}

#[test]
fn a_callers_def_does_not_capture_a_library_parameter() {
    let lib = format!("{ROOT}def ap(f: (Int -> Int), n: Int) -> Int = f(n)\n");
    let spec = program(
        &format!(
            "{ROOT}mod lib\nuse lib\ndef f(n: Int) -> Int = n + 100\n\
             in x: Int\nout y: Int\ny = lib::ap(\\v -> v, x)\n"
        ),
        &[("lib", &lib)],
    );
    assert!(!body(&spec, "y").contains("100"), "{}", body(&spec, "y"));
}

/// A binder's name is the binder's, even where a def of the same name is in
/// scope: inlining a call to that def there would give the caller a body it
/// never named. The rule is the one a constant already follows.
#[test]
fn a_binder_shadows_a_def_of_the_same_name() {
    let functions = format!("{ROOT}def f(n: Int) -> Int = n + 100\n");

    // A def's own parameter, called in its body.
    let parameter = format!(
        "{functions}def ap(f: (Int -> Int), n: Int) -> Int = f(n)\n\
         out y: Int\ny = ap(\\v: Int -> v, 7)\n"
    );
    let spec = program(&parameter, &[]);
    assert!(!body(&spec, "y").contains("100"), "{}", body(&spec, "y"));
    assert_eq!(evaluate_only_output(spec), Value::Int(7));

    // A lambda parameter, called in the lambda's body.
    let lambda = format!("{functions}out y: Int\ny = (\\f: (Int -> Int) -> f(7))(\\v: Int -> v)\n");
    let spec = program(&lambda, &[]);
    assert!(!body(&spec, "y").contains("100"), "{}", body(&spec, "y"));
    assert_eq!(evaluate_only_output(spec), Value::Int(7));

    // A name a pattern bound, called in the arm it belongs to.
    let matched = format!(
        "{}def f(n: Int) -> Int = n + 100\n\
         type Handler = Union<Handle: (Int -> Int)>\nuse self::Handler::*\n\
         out y: Int\ny = match(Handle(\\v: Int -> v)) {{ Handle(f) -> f(7), }}\n",
        ROOT.replace("functions}", "functions, tagged_unions, pattern_matching}")
    );
    let spec = program(&matched, &[]);
    assert!(!body(&spec, "y").contains("100"), "{}", body(&spec, "y"));
    assert_eq!(evaluate_only_output(spec), Value::Int(7));
}

/// The same rule decides whether an offset's name is a constant: a binder's
/// name is not, so the offset is left for offset resolution to refuse.
#[test]
fn a_binder_shadows_a_constant_named_as_an_offset() {
    let folded = format!(
        "{CONSTANTS}const back: Int = 1\n\
         def prev(n: Int) -> Int = n + x[back]\n\
         in x: Int\nout y: Int\ny = prev(x)\n"
    );
    assert!(
        body(&program(&folded, &[]), "y").contains("[1]"),
        "the constant is folded where nothing shadows it"
    );

    let shadowed = folded.replace("def prev(n: Int)", "def prev(n: Int, back: Int)");
    let shadowed = shadowed.replace("y = prev(x)", "y = prev(x, x)");
    let error = expand(&shadowed, &[]).expect_err("a parameter is not a count");
    assert!(error.to_string().contains("back"), "{error}");
}

/// An offset naming a constant is folded where it was written, too.
#[test]
fn a_library_offset_names_its_own_constant() {
    let lib = format!("{CONSTANTS}const back: Int = 1\ndef prev(n: Int) -> Int = n + x[back]\n");
    let spec = program(
        &format!(
            "{CONSTANTS}mod lib\nuse lib\nconst back: Int = 7\n\
             in x: Int\nout y: Int\ny = lib::prev(x)\n"
        ),
        &[("lib", &lib)],
    );
    let written = body(&spec, "y");
    assert!(
        written.contains("[1]") && !written.contains("[7]"),
        "{written}"
    );
}

// -----------------------------------------------------------------------------
// Text supplied at run time
// -----------------------------------------------------------------------------

const HELPER_LIB: &str = "use experimental::{modules, functions, pattern_matching}\n\
    def helper(n: Int) -> Int = n * 10\n\
    def read(s: Str) -> Int = dynamic(s: Int)\n";

fn helper_program() -> DsrvSpecification {
    program(
        &format!(
            "{ROOT}mod lib\nuse lib\ndef helper(n: Int) -> Int = n + 1\n\
             in s: Str\nout y: Int\nout z: Int\ny = lib::read(s)\nz = dynamic(s: Int)\n"
        ),
        &[("lib", HELPER_LIB)],
    )
}

#[test]
fn text_supplied_to_a_library_dynamic_calls_the_librarys_helper() {
    let spec = helper_program();
    let library = site(&spec, "y").parse("helper(2)").expect("parses");
    let caller = site(&spec, "z").parse("helper(2)").expect("parses");
    assert!(library.to_string().contains("* 10"), "{library}");
    assert!(caller.to_string().contains("+ 1"), "{caller}");
}

#[test]
fn runtime_text_keeps_the_defining_namespace_and_bindings_together() {
    let lib = format!(
        "{ROOT}internal type Measure = Int\n\
         internal def helper(n: Int) -> Measure = n * 10\n\
         def read(s: Str) -> Int = dynamic(s: Int)\n"
    );
    let root = format!(
        "{ROOT}mod lib\nuse lib\ntype Measure = Bool\n\
         def helper(n: Int) -> Int = n + 100\n\
         out y: Int = lib::read(\"helper(2) as Measure\")\n"
    );
    let spec = program(&root, &[("lib", &lib)]);
    let elaborated = spec.check_and_elaborate().without_warnings().unwrap();
    let retained = elaborated
        .var_expr_ref(&VarName::from("y"))
        .unwrap()
        .postorder()
        .find(|node| is_runtime_expression(node.expr()))
        .unwrap()
        .runtime_expression()
        .clone();
    drop(elaborated);
    let accepted = retained
        .parse_and_check("helper(2) as Measure")
        .expect("the private alias and helper survive together after owner drop");
    assert_eq!(accepted.typ(), &crate::core::StreamType::Int);
    assert!(accepted.expr().to_string().contains("* 10"));
}

#[test]
fn text_supplied_to_a_library_dynamic_is_judged_by_the_librarys_header() {
    let spec = helper_program();
    site(&spec, "y")
        .parse("match(true) { true -> 2, _ -> 0, }")
        .expect("the library opted into pattern matching");
    assert!(matches!(
        site(&spec, "z").parse("match(true) { true -> 2, _ -> 0, }"),
        Err(RuntimeExpressionError::Parse { .. })
    ));
}

#[test]
fn a_library_dynamic_carries_the_librarys_environment() {
    let spec = helper_program();
    let library = site(&spec, "y");
    let caller = site(&spec, "z");
    assert!(!library.same_lexical_environment(&caller));
    assert_eq!(
        library
            .context()
            .language()
            .experiment_names()
            .collect::<Vec<_>>(),
        ["pattern_matching", "modules", "functions"]
    );
    assert_eq!(
        caller
            .context()
            .language()
            .experiment_names()
            .collect::<Vec<_>>(),
        ["modules", "functions"]
    );
}

#[test]
fn text_supplied_to_a_library_dynamic_checks_and_runs_the_librarys_helper() {
    let elaborated = helper_program()
        .check_and_elaborate()
        .without_warnings()
        .expect("checks");
    let prepared = |var: &str| {
        elaborated
            .var_expr_ref(&VarName::from(var))
            .unwrap()
            .postorder()
            .find(|node| is_runtime_expression(node.expr()))
            .expect("a dynamic node")
            .runtime_expression()
            .clone()
    };
    let library = prepared("y").parse_and_check("helper(2)").expect("checks");
    let caller = prepared("z").parse_and_check("helper(2)").expect("checks");
    assert!(library.as_ref().expr().to_string().contains("* 10"));
    assert!(caller.as_ref().expr().to_string().contains("+ 1"));
}

// -----------------------------------------------------------------------------
// Admission
// -----------------------------------------------------------------------------

/// A library that names no dialect is read inside the program's: its
/// runtime expression source is admitted exactly as the program's own is.
#[test]
fn a_library_dynamic_keeps_the_programs_dialect() {
    let spec = program(
        &format!(
            "language distributed\n{ROOT}mod lib\nuse lib\n\
             in s: Str\nout y: Int\ny = lib::read(s)\n"
        ),
        &[("lib", HELPER_LIB)],
    );
    let library = site(&spec, "y");
    assert_eq!(library.context().language().dialect(), Dialect::Distributed);
    library
        .parse("monitored_at(s, A)")
        .expect("the program is distributed");
}

#[test]
fn a_library_body_is_admitted_by_the_programs_dialect() {
    let lib = "use experimental::{modules, functions}\n\
        def here(v: Str) -> Bool = monitored_at(v, A)\n";
    let distributed = format!(
        "language distributed\n{ROOT}mod lib\nuse lib\nin s: Str\nout y: Bool\ny = lib::here(s)\n"
    );
    program(&distributed, &[("lib", lib)]);
    let full = format!("{ROOT}mod lib\nuse lib\nin s: Str\nout y: Bool\ny = lib::here(s)\n");
    assert!(matches!(
        expand(&full, &[("lib", lib)]),
        Err(DsrvSourceError { kind: DsrvSourceErrorKind::Language(LanguageError::NeedsDistributed { span, .. }), .. })
            if text_at(&full, span) == "lib::here(s)"
    ));
}

// -----------------------------------------------------------------------------
// Diagnostics
// -----------------------------------------------------------------------------

fn named(site: Option<&OwnedSite>) -> Option<(String, String)> {
    site.map(|site| {
        (
            site.label().to_string(),
            site.snippet().expect("a span within its file").to_owned(),
        )
    })
}

/// Code read in its own environment is still reported at the call, with a
/// note naming where it was written.
#[test]
fn a_finding_in_library_code_is_primary_at_the_call_with_a_definition_note() {
    let lib = "use experimental::{modules, functions}\ntype Meters = Int\n\
        def bad(m: Meters) -> Meters = (m as Float) + true\n";
    let errors = program(
        &format!("{ROOT}mod lib\nuse lib\nin x: Int\nout y: Int\ny = lib::bad(x)\n"),
        &[("lib", lib)],
    )
    .check()
    .discard_warnings()
    .expect_err("bad does not check");
    let location = errors[0].location();
    assert_eq!(
        named(location.primary()),
        Some(("root.dsrv".to_owned(), "lib::bad(x)".to_owned()))
    );
    let (label, text) = named(location.definition()).expect("a definition note");
    assert_eq!(label, "lib.dsrv");
    assert!("(m as Float) + true".contains(&text), "defined at {text:?}");
}

#[test]
fn an_imported_result_contract_names_its_definition() {
    for declaration in [
        "def bad(n: Int) -> Bool = n",
        "def bad<T>(n: T) -> Bool = n",
    ] {
        let lib = format!("use experimental::{{modules, functions, generics}}\n{declaration}\n");
        let root = "use experimental::{modules, functions, generics}\n\
                    mod lib\nuse lib\nin x: Int\nout y: Bool\ny = lib::bad(x)\n";
        let errors = program(root, &[("lib", &lib)])
            .check()
            .discard_warnings()
            .expect_err("the body does not return the declared Bool");
        let location = errors[0].location();
        assert_eq!(
            named(location.primary()),
            Some(("root.dsrv".to_owned(), "lib::bad(x)".to_owned()))
        );
        assert_eq!(
            named(location.definition()),
            Some(("lib.dsrv".to_owned(), "Bool".to_owned()))
        );
    }
}

// -----------------------------------------------------------------------------
// Identity
// -----------------------------------------------------------------------------

/// What the dataflow descriptor records of `var`'s runtime-expression site.
fn identity(spec: &DsrvSpecification, var: &str) -> String {
    let site = site(spec, var);
    let mut described = serde_json::to_string(site.context().fingerprint()).unwrap();
    if let Some(bindings) = site.bindings() {
        bindings.describe(&mut described);
    }
    described
}

#[test]
fn completed_function_visibility_agrees_with_ordinary_calls_and_identity() {
    let a = format!("{ROOT}def pick() -> Int = 1\n");
    let z = format!("{ROOT}def pick() -> Int = 2\ninternal def hidden() -> Int = 8\n");
    for local in [false, true] {
        let declaration = if local {
            "internal def pick() -> Int = 9\n"
        } else {
            ""
        };
        let mut previous_identity = None;
        for imports in ["use a::*\nuse z::*\n", "use z::*\nuse a::*\n"] {
            let root = format!(
                "{ROOT}mod a\nmod z\n{imports}{declaration}\
                 out y: (Int, Int, Int, Int, Int, Int) = \
                 Tuple(pick(), a::pick(), z::pick(), \
                 dynamic(\"pick()\": Int), dynamic(\"a::pick()\": Int), \
                 dynamic(\"z::pick()\": Int))\n"
            );
            let spec = program(&root, &[("a", &a), ("z", &z)]);
            assert!(
                site(&spec, "y").parse("z::hidden()").is_err(),
                "qualified imports must still hide private functions"
            );
            let described = identity(&spec, "y");
            if let Some(previous) = &previous_identity {
                assert_eq!(
                    &described, previous,
                    "use-line order must not affect identity"
                );
            }
            previous_identity = Some(described);
            let selected = if local { 9 } else { 2 };
            assert_eq!(
                evaluate_only_output(spec),
                Value::Tuple(
                    vec![selected, 1, 2, selected, 1, 2]
                        .into_iter()
                        .map(Value::Int)
                        .collect::<Vec<_>>()
                        .into()
                ),
                "{root}"
            );
        }
    }
}

fn helper_root() -> String {
    format!(
        "{ROOT}mod lib\nuse lib\ndef helper(n: Int) -> Int = n + 1\n\
         in s: Str\nout y: Int\nout z: Int\ny = lib::read(s)\nz = dynamic(s: Int)\n"
    )
}

#[test]
fn a_library_sites_identity_follows_the_librarys_settings_and_not_its_label() {
    let root = helper_root();
    // Headers of one length, so that changing the settings moves no span.
    let lib = HELPER_LIB.replace("pattern_matching}", "pattern_matching,  generics}");
    let original = program(&root, &[("lib", &lib)]);
    let relabelled = expand_labelled(&root, &[("lib", &lib)], "elsewhere/").expect("expands");
    assert_eq!(identity(&original, "y"), identity(&relabelled, "y"));
    assert_eq!(identity(&original, "z"), identity(&relabelled, "z"));
    assert!(!identity(&original, "y").contains("lib.dsrv"));

    // An experiment nothing uses is still a different reading of the text.
    let resettled = lib.replace(
        "pattern_matching,  generics}",
        "pattern_matching, constants}",
    );
    let changed = program(&root, &[("lib", &resettled)]);
    assert_ne!(identity(&original, "y"), identity(&changed, "y"));
    // The caller's site can call the library's defs, so it changes too.
    assert_ne!(identity(&original, "z"), identity(&changed, "z"));
}

/// The library's site means what the library wrote; the caller's settings
/// are not part of it.
#[test]
fn a_library_sites_identity_does_not_follow_the_callers_settings() {
    let root = helper_root();
    let original = program(&root, &[("lib", HELPER_LIB)]);
    let resettled = program(
        &root.replacen("functions}", "functions, generics}", 1),
        &[("lib", HELPER_LIB)],
    );
    assert_eq!(identity(&original, "y"), identity(&resettled, "y"));
    assert_ne!(identity(&original, "z"), identity(&resettled, "z"));
}

#[test]
fn a_callers_site_identity_includes_helpers_of_nested_runtime_sites() {
    let root = format!("{ROOT}mod lib\nuse lib\nin s: Str\nout y: Int\ny = dynamic(s: Int)\n");
    let library = |operator| {
        format!(
            "{ROOT}internal def helper(n: Int) -> Int = n {operator} 2\n\
             def read(s: Str) -> Int = dynamic(s: Int)\n"
        )
    };
    let doubled = program(&root, &[("lib", &library("*"))]);
    let increased = program(&root, &[("lib", &library("+"))]);

    assert_ne!(identity(&doubled, "y"), identity(&increased, "y"));
}

#[test]
fn nested_runtime_sites_retain_their_transitive_callable_sources() {
    let root = format!("{ROOT}mod lib\nuse lib\nin s: Str\nout y: Int\ny = dynamic(s: Int)\n");
    let lib = format!(
        "{ROOT}mod leaf\nmod spare\nuse lib::leaf::*\nuse lib::spare\n\
         def read(s: Str) -> Int = dynamic(s: Int)\n"
    );
    let leaf = format!("{ROOT}def helper(n: Int) -> Int = n * 2\n");
    let spare = format!("{ROOT}def alternative(n: Int) -> Int = n + 1\n");
    let specification = program(
        &root,
        &[("lib", &lib), ("lib::leaf", &leaf), ("lib::spare", &spare)],
    );
    let elaborated = specification
        .check_and_elaborate()
        .without_warnings()
        .unwrap();
    let outer = elaborated
        .var_expr_ref(&VarName::new("y"))
        .unwrap()
        .runtime_expression()
        .clone();

    let accepted = outer
        .parse_and_check("lib::read(\"helper(1)\")")
        .expect("the accepted expression prepares its nested library site");
    let nested = accepted
        .as_ref()
        .postorder()
        .filter(|node| is_runtime_expression(node.expr()))
        .map(|node| node.runtime_expression().clone())
        .collect::<Vec<_>>();
    assert!(
        !nested.is_empty(),
        "the accepted call contains a library dynamic"
    );
    drop(accepted);
    drop(elaborated);
    for site in nested {
        let labels = site
            .sources()
            .expect("the nested site retains its sources")
            .files()
            .map(|(_, file)| file.label().to_string())
            .collect::<std::collections::BTreeSet<_>>();
        for label in ["lib.dsrv", "lib::leaf.dsrv", "lib::spare.dsrv"] {
            assert!(labels.contains(label), "missing {label}: {labels:?}");
        }
        site.parse_and_check("helper(1) + lib::spare::alternative(1)")
            .expect("both glob and qualified helpers survive their owner's drop");
    }
}

// -----------------------------------------------------------------------------
// Threads
// -----------------------------------------------------------------------------

#[cfg(feature = "thread-safe-ast")]
static_assertions::assert_impl_all!(
    crate::lang::dsrv::modules::ModuleBindings: Send,
    Sync
);

#[cfg(feature = "thread-safe-ast")]
#[test]
fn a_library_site_accepts_text_on_another_thread_after_the_program_is_dropped() {
    let elaborated = helper_program()
        .check_and_elaborate()
        .without_warnings()
        .expect("checks");
    let site = elaborated
        .var_expr_ref(&VarName::from("y"))
        .unwrap()
        .postorder()
        .find(|node| is_runtime_expression(node.expr()))
        .expect("a dynamic node")
        .runtime_expression()
        .clone();
    drop(elaborated);
    let body = std::thread::spawn(move || {
        site.parse_and_check("helper(2) + trunc(2.5)")
            .expect("the library's helper and rounding functions")
            .as_ref()
            .expr()
            .to_string()
    })
    .join()
    .unwrap();
    assert!(body.contains("* 10"), "{body}");
}

// -----------------------------------------------------------------------------
// `defer`
// -----------------------------------------------------------------------------

/// A `defer` a library wrote is a runtime-expression site like a `dynamic`,
/// and carries the same environment: the library's helper and the library's
/// syntax, not the caller's.
#[test]
fn text_supplied_to_a_library_defer_is_read_where_the_library_wrote_it() {
    let lib = "use experimental::{modules, functions, pattern_matching}\n\
        def helper(n: Int) -> Int = n * 10\n\
        def wait(s: Str) -> Int = defer(s: Int)\n";
    let spec = program(
        &format!(
            "{ROOT}mod lib\nuse lib\ndef helper(n: Int) -> Int = n + 1\n\
             in s: Str\nout y: Int\nout z: Int\ny = lib::wait(s)\nz = defer(s: Int)\n"
        ),
        &[("lib", lib)],
    );
    let library = site(&spec, "y");
    let caller = site(&spec, "z");
    assert!(!library.same_lexical_environment(&caller));

    let supplied = library.parse("helper(2)").expect("parses");
    assert!(supplied.to_string().contains("* 10"), "{supplied}");
    assert!(
        caller
            .parse("helper(2)")
            .expect("parses")
            .to_string()
            .contains("+ 1")
    );

    library
        .parse("match(true) { true -> 2, _ -> 0, }")
        .expect("the library opted into pattern matching");
    assert!(matches!(
        caller.parse("match(true) { true -> 2, _ -> 0, }"),
        Err(RuntimeExpressionError::Parse { .. })
    ));
}

// -----------------------------------------------------------------------------
// `lazy_if`
// -----------------------------------------------------------------------------

/// How each `if` in a stream's definition chooses its branches, in postorder.
fn if_policies(spec: &DsrvSpecification, var: &str) -> Vec<crate::lang::dsrv::IfPolicy> {
    spec.var_expr_ref(&VarName::from(var))
        .expect("the stream is defined")
        .postorder()
        .filter(|node| matches!(node.kind(), crate::lang::dsrv::ast::ExprKind::If(..)))
        .map(ExprRef::if_policy)
        .collect()
}

const LAZY_PICK: &str = "use experimental::{modules, functions, lazy_if}\n\
    def pick(c: Bool, x: Int) -> Int = if c then x else 0\n\
    def read(s: Str) -> Int = dynamic(s: Int)\n";
const EAGER_PICK: &str = "use experimental::{modules, functions}\n\
    def pick(c: Bool, x: Int) -> Int = if c then x else 0\n\
    def read(s: Str) -> Int = dynamic(s: Int)\n";

/// An `if` runs as the module that wrote it says, wherever it is inlined:
/// a lazy library's `if` stays lazy in an eager program, and an eager
/// library's stays eager in a lazy one.
#[test]
fn an_inlined_if_keeps_the_policy_of_the_module_that_wrote_it() {
    use crate::core::{RuntimeCapabilities, RuntimeCapability, Specification};
    use crate::lang::dsrv::IfPolicy::{Eager, Lazy};

    let eager_root = format!(
        "{ROOT}mod lib\nuse lib\nin c: Bool\nin x: Int\nout y: Int\n\
         y = if c then lib::pick(c, x) else 1\n"
    );
    let spec = program(&eager_root, &[("lib", LAZY_PICK)]);
    assert_eq!(if_policies(&spec, "y"), [Lazy, Eager]);
    let requirement = spec
        .first_unsupported_construct(RuntimeCapabilities::NONE)
        .unwrap();
    assert_eq!(requirement.capability, RuntimeCapability::LazyIf);

    let lazy_root = format!(
        "use experimental::{{modules, functions, lazy_if}}\nmod lib\nuse lib\n\
         in c: Bool\nin x: Int\nout y: Int\ny = if c then lib::pick(c, x) else 1\n"
    );
    let spec = program(&lazy_root, &[("lib", EAGER_PICK)]);
    assert_eq!(if_policies(&spec, "y"), [Eager, Lazy]);

    // Neither module lazy: nothing to ensure_runtime_support.
    let spec = program(&eager_root, &[("lib", EAGER_PICK)]);
    assert_eq!(if_policies(&spec, "y"), [Eager, Eager]);
    assert_eq!(
        spec.first_unsupported_construct(RuntimeCapabilities::NONE),
        None
    );
}

/// Text supplied to a `dynamic` is read where the `dynamic` was written, so
/// an `if` in it follows that module's policy, not the caller's.
#[test]
fn an_if_in_runtime_expression_source_follows_the_module_that_wrote_the_site() {
    use crate::lang::dsrv::IfPolicy::{Eager, Lazy};

    let root = format!(
        "{ROOT}mod lib\nuse lib\nin s: Str\nout y: Int\nout z: Int\n\
         y = lib::read(s)\nz = dynamic(s: Int)\n"
    );
    let spec = program(&root, &[("lib", LAZY_PICK)]);
    let text = "if true then 1 else 2";
    let library = site(&spec, "y").parse(text).expect("parses");
    let caller = site(&spec, "z").parse(text).expect("parses");
    assert_eq!(library.as_ref().if_policy(), Lazy);
    assert_eq!(caller.as_ref().if_policy(), Eager);
}

#[cfg(feature = "thread-safe-ast")]
#[test]
fn a_lazy_site_reads_text_on_another_thread_with_its_policy() {
    let root = format!("{ROOT}mod lib\nuse lib\nin s: Str\nout y: Int\ny = lib::read(s)\n");
    let elaborated = program(&root, &[("lib", LAZY_PICK)])
        .check_and_elaborate()
        .without_warnings()
        .expect("checks");
    let site = elaborated
        .var_expr_ref(&VarName::from("y"))
        .unwrap()
        .postorder()
        .find(|node| is_runtime_expression(node.expr()))
        .expect("a dynamic node")
        .runtime_expression()
        .clone();
    drop(elaborated);
    let policy = std::thread::spawn(move || {
        site.parse_and_check("if true then 1 else 2")
            .expect("checks")
            .as_ref()
            .expr()
            .if_policy()
    })
    .join()
    .unwrap();
    assert_eq!(policy, crate::lang::dsrv::IfPolicy::Lazy);
}
