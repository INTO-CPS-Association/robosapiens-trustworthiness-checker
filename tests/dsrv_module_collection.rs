use trustworthiness_checker::lang::dsrv::{
    DsrvSourceError, DsrvSourceErrorKind,
    errors::ErrorContext,
    modules::{ModuleCollector, ModuleError, show_path},
    source_map::SourceLabel,
};

fn assert_terminal(error: DsrvSourceError) {
    assert!(
        matches!(
            error.kind,
            DsrvSourceErrorKind::Module(ModuleError::CollectorFailed)
        ),
        "{error:?}"
    );
}

#[test]
fn invalid_last_buffer_cannot_finish_as_a_complete_collection() {
    let mut collector = ModuleCollector::new("use experimental::modules\nmod filters").unwrap();
    assert_eq!(show_path(collector.next_request().unwrap()), "filters");
    let label = SourceLabel::Supplied("filters buffer".into());
    let diagnostic = collector.supply_labelled("!!!", label.clone()).unwrap_err();
    assert!(matches!(diagnostic.kind, DsrvSourceErrorKind::Syntax(_)));
    assert!(diagnostic.context.iter().any(|context| matches!(context,
        ErrorContext::Module { source, path } if source == &label && show_path(path) == "filters"
    )));
    assert!(collector.next_request().is_none());
    assert_terminal(collector.supply("").unwrap_err());
    assert_terminal(collector.supply_labelled("", label).unwrap_err());
    assert_terminal(collector.finish().unwrap_err());
}

#[test]
fn failure_after_discovering_a_child_ends_collection() {
    let mut collector =
        ModuleCollector::new("use experimental::modules\nmod filters\nmod other").unwrap();
    let diagnostic = collector
        .supply("use experimental::modules\nmod child\nmod child")
        .unwrap_err();
    assert!(matches!(diagnostic.kind,
        DsrvSourceErrorKind::Module(ModuleError::DuplicateModule { ref path }) if path == "filters::child"
    ));
    assert!(collector.next_request().is_none());
    assert_terminal(collector.finish().unwrap_err());
}

#[test]
fn supplied_module_can_be_expanded_and_checked_from_memory() {
    use trustworthiness_checker::{VarName, core::StreamType, lang::dsrv::Dialect};

    let root = "use experimental::modules\nmod filters\nuse filters::Count\nin x: Count";
    let mut collector = ModuleCollector::new(root).unwrap();
    collector
        .supply_labelled(
            "use experimental::modules\ntype Count = Int",
            SourceLabel::Supplied("unsaved filters buffer".into()),
        )
        .unwrap();
    let sources = collector.finish().unwrap();
    let specification = sources.expand(Some(Dialect::Full)).unwrap();
    let (checked, _) = specification.check().into_parts();
    assert_eq!(
        checked.unwrap().type_annotation(&VarName::new("x")),
        Some(&StreamType::Int)
    );
}
