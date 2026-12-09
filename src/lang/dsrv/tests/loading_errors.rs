//! Source failures retain their kind, typed cause and definition context.

use crate::lang::dsrv::ast::DsrvAstError;
use crate::lang::dsrv::errors::{
    DeclarationError, ErrorContext, FunctionError, InternalError, ResolutionError,
};
use crate::lang::dsrv::modules::{
    ModuleCollector, collect_modules_from_file, load_specification_file,
};
use crate::lang::dsrv::parser::{parse_labelled, parse_str};
use crate::lang::dsrv::source::SourceResolveError;
use crate::lang::dsrv::source_map::{ProvenanceError, SourceLabel};
use crate::lang::dsrv::{DsrvSourceError, DsrvSourceErrorKind as Kind};
use std::error::Error;

fn has_cause<T: Error + 'static>(error: &DsrvSourceError) -> bool {
    let mut cause = error.source();
    while let Some(error) = cause {
        if error.is::<T>() {
            return true;
        }
        cause = error.source();
    }
    false
}

#[test]
fn arity_has_one_kind_in_root_calls_and_definition_bodies() {
    for (body, owner) in [
        ("out y: Int = twice(1, 2)\n", None),
        (
            "def bad(n: Int) -> Int = twice(n, n)\nout y: Int = bad(1)\n",
            Some("bad"),
        ),
    ] {
        let source =
            format!("use experimental::functions\ndef twice(n: Int) -> Int = n * 2\n{body}");
        let error = parse_str(&source).unwrap_err();
        assert!(
            matches!(&error.kind, Kind::Function(FunctionError::Arity {name, expected:1, found:2}) if name=="twice"),
            "{error:?}"
        );
        assert!(has_cause::<FunctionError>(&error));
        let site = error
            .location
            .primary()
            .expect("the offending call is located");
        assert_eq!(
            site.snippet(),
            Some(if owner.is_some() {
                "twice(n, n)"
            } else {
                "twice(1, 2)"
            })
        );
        if let Some(owner) = owner {
            assert!(
                error.context.iter().any(
                    |frame| matches!(frame, ErrorContext::Function {name} if name.name()==owner)
                )
            );
        }
    }
}

#[test]
fn unknown_aliases_have_one_kind_in_annotations_and_constants() {
    for source in [
        "in x: Missing\n",
        "use experimental::constants\nconst c: Missing = 1\nout y: Int = 0\n",
    ] {
        let error = parse_str(source).unwrap_err();
        assert!(
            matches!(&error.kind, Kind::Resolution(ResolutionError::Source(SourceResolveError::UnknownAlias {name,..})) if name.to_string()=="Missing")
        );
        assert!(has_cause::<SourceResolveError>(&error));
        assert!(error.location.primary().is_some(), "{error:?}");
    }
}

fn imported_error(source: &str) -> DsrvSourceError {
    let mut collector = ModuleCollector::with_label(
        "use experimental::modules\nmod lib\nin x: Int\n",
        SourceLabel::Path("root.dsrv".into()),
    )
    .unwrap();
    if let Err(error) = collector.supply_labelled(source, SourceLabel::Path("library.dsrv".into()))
    {
        return error;
    }
    collector
        .finish()
        .unwrap()
        .expand(None)
        .err()
        .expect("the imported source is invalid")
}

#[test]
fn imported_syntax_and_declaration_failures_keep_module_identity() {
    let syntax = imported_error("out x: Int = (1 +\n");
    assert!(matches!(syntax.kind, Kind::Syntax(_)));
    assert!(syntax.span().is_some());
    let declaration = imported_error("type Same = Int\ntype Same = Bool\n");
    assert!(matches!(
        declaration.kind,
        Kind::Declaration(DeclarationError::Alias(
            SourceResolveError::DuplicateAlias { .. }
        ))
    ));
    assert!(has_cause::<SourceResolveError>(&declaration));
    for error in [syntax, declaration] {
        assert!(error.context.iter().any(|frame| matches!(frame, ErrorContext::Module{path,source} if path.iter().map(ToString::to_string).collect::<Vec<_>>()==["lib"] && source.to_string()=="library.dsrv")), "{error:?}");
        assert_eq!(
            error.location.primary().unwrap().label().to_string(),
            "library.dsrv"
        );
        assert!(error.to_string().contains("library.dsrv"));
    }
}

#[test]
fn structural_failures_are_typed_internal_errors() {
    let error: DsrvSourceError = contiguous_tree::TranscodeError::<
        SourceResolveError,
        crate::lang::dsrv::ast::ExprId,
    >::ChildrenChanged {
        expected: vec![],
        actual: vec![],
    }
    .into();
    assert!(matches!(
        error.kind,
        Kind::Internal(InternalError::Transcode(_))
    ));
    assert!(has_cause::<
        contiguous_tree::TranscodeError<SourceResolveError, crate::lang::dsrv::ast::ExprId>,
    >(&error));
    let error: DsrvSourceError = contiguous_tree::TranscodeError::<
        SourceResolveError,
        crate::lang::dsrv::ast::ExprId,
    >::Convert(SourceResolveError::InvalidName {
        name: "bad".into(),
    })
    .into();
    assert!(matches!(
        error.kind,
        Kind::Declaration(DeclarationError::Alias(
            SourceResolveError::InvalidName { .. }
        ))
    ));
    assert!(has_cause::<SourceResolveError>(&error));
    let error: DsrvSourceError = ProvenanceError::ForeignArchive.into();
    assert!(matches!(
        error.kind,
        Kind::Provenance(ProvenanceError::ForeignArchive)
    ));
    assert!(has_cause::<ProvenanceError>(&error));
}

#[test]
fn file_and_string_entry_points_share_categories_and_read_errors_are_typed() {
    let directory = std::env::temp_dir().join(format!(
        "dsrv-source-errors-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&directory).unwrap();
    let file = directory.join("root.dsrv");
    let label = SourceLabel::Path(file.display().to_string().into());
    for (source, syntax) in [("out x: Int = (1 +\n", true), ("in x: Missing\n", false)] {
        std::fs::write(&file, source).unwrap();
        let from_file = smol::block_on(load_specification_file(file.to_str().unwrap(), None))
            .err()
            .unwrap();
        let from_string = parse_labelled(source, label.clone(), None).unwrap_err();
        assert_eq!(
            std::mem::discriminant(&from_file.kind),
            std::mem::discriminant(&from_string.kind)
        );
        assert!(matches!(&from_file.kind, Kind::Syntax(_)) == syntax);
        assert_eq!(
            from_file.location.primary().unwrap().label(),
            from_string.location.primary().unwrap().label()
        );
    }
    std::fs::remove_file(&file).unwrap();
    let error = smol::block_on(collect_modules_from_file(file.to_str().unwrap()))
        .err()
        .unwrap();
    assert!(
        matches!(&error.kind,Kind::Read(read) if read.path==file && read.source.kind()==std::io::ErrorKind::NotFound)
    );
    assert!(has_cause::<std::io::Error>(&error));
    std::fs::remove_dir(directory).unwrap();
}

#[test]
fn declaration_payloads_are_preserved_without_exposing_tree_failures_as_declarations() {
    let error: DsrvSourceError = DsrvAstError::DuplicateExpressionField {
        field: "again".into(),
    }
    .into();
    assert!(
        matches!(&error.kind,Kind::Declaration(DeclarationError::Ast(DsrvAstError::DuplicateExpressionField{field})) if field=="again")
    );
    assert!(has_cause::<DsrvAstError>(&error));
}

#[test]
fn imported_constant_check_retains_findings_and_definition_context() {
    let error = imported_error("use experimental::constants\nconst wrong: Bool = 1\n");
    let Kind::Constant(crate::lang::dsrv::errors::ConstantError::Check { errors, .. }) =
        &error.kind
    else {
        panic!("{error:?}")
    };
    assert!(errors.iter().any(|error| matches!(error,crate::lang::dsrv::diagnostics::SemanticError::TypeError(error) if *error.kind()==crate::lang::dsrv::diagnostics::TypeErrorKind::AnnotationTypeMismatch)));
    assert!(
        error
            .context
            .iter()
            .any(|frame| matches!(frame,ErrorContext::Constant{name} if name.name()=="wrong"))
    );
    assert!(error.context.iter().any(|frame|matches!(frame,ErrorContext::Module{path,source} if path.len()==1 && path[0].as_str()=="lib" && source.to_string()=="library.dsrv")));
    assert_eq!(error.location.primary().unwrap().snippet(), Some("1"));
    assert_eq!(
        error.location.primary().unwrap().label().to_string(),
        "library.dsrv"
    );
}

#[test]
fn missing_imported_modules_keep_the_import_location() {
    let error = parse_str("use experimental::modules\nuse missing::*\nin x: Int\n").unwrap_err();
    assert!(matches!(
        error.kind,
        Kind::Module(crate::lang::dsrv::modules::ModuleError::UnknownModule { .. })
    ));
    assert_eq!(
        error.location.primary().unwrap().snippet(),
        Some("missing::*")
    );
}

#[test]
fn duplicate_fields_keep_spans_with_and_without_source_files() {
    let expression = "{again: 1, again: 2}";
    let unlocated = crate::lang::dsrv::parser::parse_expr(expression).unwrap_err();
    assert!(matches!(
        unlocated.kind,
        Kind::Declaration(DeclarationError::Ast(
            DsrvAstError::DuplicateExpressionField { .. }
        ))
    ));
    let span = unlocated
        .span()
        .expect("the expression retains its byte span");
    assert_eq!(&expression[span.to_range()], expression);
    assert!(unlocated.location.primary().is_none());

    let source = format!("out y: Struct<again: Int> = {expression}\n");
    let located =
        parse_labelled(&source, SourceLabel::Path("fields.dsrv".into()), None).unwrap_err();
    assert!(matches!(
        located.kind,
        Kind::Declaration(DeclarationError::Ast(
            DsrvAstError::DuplicateExpressionField { .. }
        ))
    ));
    assert_eq!(
        located.location.primary().unwrap().snippet(),
        Some(expression)
    );
}

#[test]
fn expression_annotations_locate_the_unknown_type_without_widening_its_span() {
    for expression in ["1 as Missing", "1 + (2 as Missing)"] {
        let bare = crate::lang::dsrv::parser::parse_expr(expression).unwrap_err();
        let written = parse_str(&format!("out y = {expression}\n")).unwrap_err();
        assert!(matches!(
            written.kind,
            Kind::Resolution(ResolutionError::Source(
                SourceResolveError::UnknownAlias { .. }
            ))
        ));
        assert_eq!(&expression[bare.span().unwrap().to_range()], "Missing");
        assert!(bare.location.primary().is_none());
        assert_eq!(
            written.location.primary().unwrap().snippet(),
            Some("Missing")
        );
        assert!(written.location.definition().is_none());
    }
}

#[test]
fn function_annotation_errors_keep_the_definition_type_and_the_call() {
    let header = "use experimental::{modules, functions}\n";
    for definition in [
        "def bad(n: Missing) -> Int = 1\n",
        "def bad(n: Int) -> Missing = n\n",
        "def bad(n: Int) -> Int = 1 as Missing\n",
    ] {
        for imported in [false, true] {
            let error = if imported {
                let mut collector = ModuleCollector::with_label(
                    &format!("{header}mod lib\nuse lib::*\nout y: Int = bad(1)\n"),
                    SourceLabel::Path("root.dsrv".into()),
                )
                .unwrap();
                collector
                    .supply_labelled(
                        &format!("{header}{definition}"),
                        SourceLabel::Path("lib.dsrv".into()),
                    )
                    .unwrap();
                collector.finish().unwrap().expand(None).unwrap_err()
            } else {
                parse_labelled(
                    &format!("{header}{definition}out y: Int = bad(1)\n"),
                    SourceLabel::Path("root.dsrv".into()),
                    None,
                )
                .unwrap_err()
            };
            assert!(
                matches!(
                    error.kind,
                    Kind::Resolution(ResolutionError::Source(
                        SourceResolveError::UnknownAlias { .. }
                    ))
                ),
                "{error:?}"
            );
            let call = error.location.primary().expect("the call is retained");
            assert_eq!(call.label().to_string(), "root.dsrv");
            assert_eq!(call.snippet(), Some("bad(1)"));
            let site = error
                .location
                .definition()
                .expect("the type is located in its definition");
            assert_eq!(
                site.label().to_string(),
                if imported { "lib.dsrv" } else { "root.dsrv" }
            );
            assert_eq!(site.snippet(), Some("Missing"), "{error:?}");
        }
    }
}

#[test]
fn function_argument_annotation_errors_stay_in_the_callers_source() {
    let header = "use experimental::{modules, functions}\n";
    let mut collector = ModuleCollector::with_label(
        &format!("{header}mod lib\nuse lib::*\nout y: Int = good(1 as Missing)\n"),
        SourceLabel::Path("caller.dsrv".into()),
    )
    .unwrap();
    collector
        .supply_labelled(
            &format!("{header}def good(n: Int) -> Int = n\n"),
            SourceLabel::Path("lib.dsrv".into()),
        )
        .unwrap();
    let error = collector.finish().unwrap().expand(None).unwrap_err();
    assert!(matches!(
        error.kind,
        Kind::Resolution(ResolutionError::Source(
            SourceResolveError::UnknownAlias { .. }
        ))
    ));
    let site = error.location.primary().unwrap();
    assert_eq!(site.label().to_string(), "caller.dsrv");
    assert_eq!(site.snippet(), Some("Missing"));
    assert!(error.location.definition().is_none());
}

#[test]
fn syntax_error_ranges_cover_invalid_characters_and_end_at_eof() {
    for (source, expected) in [
        ("in x: Int\n@", "@"),
        ("in x: Int\n☃", "☃"),
        ("out x: Int = (", ""),
        ("out x: Int = (  \n", ""),
    ] {
        let error =
            parse_labelled(source, SourceLabel::Path("root.dsrv".into()), None).unwrap_err();
        let site = error.location.primary().unwrap();
        assert_eq!(site.snippet(), Some(expected), "{error:?}");
        if expected.is_empty() {
            assert_eq!(site.span().start as usize, source.len());
        }
    }
}
