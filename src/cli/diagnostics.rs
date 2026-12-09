//! Presenting semantic warnings on the command line.
//!
//! Warnings are dedicated diagnostics on standard error. They do not pass
//! through tracing, so `RUST_LOG` and `--log-file` neither hide nor redirect
//! them, and they never reach standard output, which carries monitor output.
//!
//! Each warning is shown against the text that was checked: the root file as
//! the loader read it, or the submitted text of a live replacement. A
//! position is one-based, in lines and Unicode scalar values, followed by
//! the span's byte range. A span that does not fit the text is shown as its
//! byte range alone, and a warning without a span is shown without a
//! position.
//!
//! A warning about a function body leads with the code that caused it,
//! followed by where the function was called. The body location uses the
//! file the warning owns; the call uses the checked source and its label.

use std::io::{self, Write};

use anyhow::Context;

use crate::lang::dsrv::diagnostics::SemanticWarning;
use crate::lang::dsrv::source_map::position;
use crate::lang::dsrv::span::Span;

/// The label a live replacement's warnings are shown under; it has no file.
pub const REPLACEMENT_LABEL: &str = "<reconfiguration>";

/// Write `warnings`, in order, as diagnostics against `source`, which is
/// named `label`.
pub fn render_warnings(
    out: &mut impl Write,
    label: &str,
    source: &str,
    warnings: &[SemanticWarning],
) -> io::Result<()> {
    for warning in warnings {
        writeln!(out, "warning[{}]: {}", warning.code(), warning.message())?;
        if let Some(definition) = warning.location().definition() {
            render_site(
                out,
                "-->",
                definition.label(),
                definition.file().text(),
                Some(definition.span()),
            )?;
            render_site(out, "called at", label, source, warning.span())?;
        } else {
            render_site(out, "-->", label, source, warning.span())?;
        }
    }
    out.flush()
}

fn render_site(
    out: &mut impl Write,
    prefix: &str,
    label: impl std::fmt::Display,
    source: &str,
    span: Option<Span>,
) -> io::Result<()> {
    write!(out, "  {prefix} {label}")?;
    if let Some(span) = span {
        if let Some((line, column)) = position(source, span) {
            write!(out, ":{line}:{column}")?;
        }
        write!(out, " (bytes {}..{})", span.start, span.end)?;
    }
    writeln!(out)
}

/// Write `warnings` to standard error. Failing to write them is an error.
pub fn present_warnings(
    label: &str,
    source: &str,
    warnings: &[SemanticWarning],
) -> anyhow::Result<()> {
    render_warnings(&mut io::stderr().lock(), label, source, warnings)
        .context("semantic warnings could not be written to standard error")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lang::dsrv::diagnostics::SemanticWarningKind;
    use crate::lang::dsrv::span::Span;

    fn warning(kind: SemanticWarningKind, span: Option<Span>) -> SemanticWarning {
        SemanticWarning::new(kind, "fixture message", span)
    }

    fn rendered(source: &str, warnings: &[SemanticWarning]) -> String {
        let mut out = Vec::new();
        render_warnings(&mut out, "model.dsrv", source, warnings).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn a_position_counts_lines_and_unicode_scalars_from_one() {
        let source = "in x: Int\nout ÿé: Str = \"warn\"";
        let start = source.find("\"warn\"").unwrap();
        let span = Span::new(start as u32, (start + 6) as u32);
        assert_eq!(
            rendered(
                source,
                &[warning(SemanticWarningKind::RedundantCast, Some(span))]
            ),
            format!(
                "warning[dsrv.redundant-cast]: fixture message\n  --> model.dsrv:2:15 (bytes {start}..{})\n",
                start + 6
            )
        );
    }

    #[test]
    fn a_span_that_does_not_fit_the_text_shows_its_bytes_alone() {
        let source = "out é: Str";
        for span in [
            // Beyond the end.
            Span::new(4, 40),
            // Inside the two bytes of `é`.
            Span::new(5, 6),
            // Reversed.
            Span::new(6, 4),
        ] {
            assert_eq!(
                rendered(
                    source,
                    &[warning(SemanticWarningKind::RedundantCast, Some(span))]
                ),
                format!(
                    "warning[dsrv.redundant-cast]: fixture message\n  --> model.dsrv (bytes {}..{})\n",
                    span.start, span.end
                )
            );
        }
    }

    #[test]
    fn a_warning_without_a_span_is_shown_without_a_position() {
        assert_eq!(
            rendered(
                "out y: Str",
                &[warning(SemanticWarningKind::RedundantCast, None)]
            ),
            "warning[dsrv.redundant-cast]: fixture message\n  --> model.dsrv\n"
        );
    }

    #[test]
    fn warnings_are_rendered_in_the_order_given() {
        let source = "abc";
        let text = rendered(
            source,
            &[
                warning(SemanticWarningKind::RedundantCast, Some(Span::new(2, 3))),
                warning(SemanticWarningKind::RedundantCast, None),
                warning(SemanticWarningKind::RedundantCast, Some(Span::new(0, 1))),
            ],
        );
        assert_eq!(
            text,
            "warning[dsrv.redundant-cast]: fixture message\n  --> model.dsrv:1:3 (bytes 2..3)\n\
             warning[dsrv.redundant-cast]: fixture message\n  --> model.dsrv\n\
             warning[dsrv.redundant-cast]: fixture message\n  --> model.dsrv:1:1 (bytes 0..1)\n"
        );
    }

    #[test]
    fn a_body_finding_leads_with_its_own_file_then_the_call() {
        use crate::lang::dsrv::source_map::{
            ExprOrigin, SourceFile, SourceLabel, SourceMap, SourceSite,
        };

        let source = "out y: Str\ny = helper()";
        let mut archive = SourceMap::new();
        let root = archive.push(SourceFile::new(
            SourceLabel::Path("model.dsrv".into()),
            Vec::new(),
            source,
        ));
        let library = archive.push(SourceFile::new(
            SourceLabel::Embedded("std/helper.dsrv".into()),
            Vec::new(),
            "def helper() -> Str =\n  \"é\" as Str",
        ));
        let call = Span::new(15, 23);
        let cast = Span::new(24, 35);
        let located = |definition| {
            warning(SemanticWarningKind::RedundantCast, Some(call)).with_location(archive.locate(
                ExprOrigin::new(Some(root), Some(SourceSite::new(library, definition))),
                call,
            ))
        };
        assert_eq!(
            rendered(source, &[located(cast)]),
            "warning[dsrv.redundant-cast]: fixture message\n  --> <embedded std/helper.dsrv>:2:3 (bytes 24..35)\n  \
             called at model.dsrv:2:5 (bytes 15..23)\n"
        );
        // A definition span that does not fit its file shows its bytes alone.
        assert_eq!(
            rendered(source, &[located(Span::new(26, 27))]),
            "warning[dsrv.redundant-cast]: fixture message\n  --> <embedded std/helper.dsrv> (bytes 26..27)\n  \
             called at model.dsrv:2:5 (bytes 15..23)\n"
        );
    }

    #[test]
    fn local_and_imported_body_warnings_use_the_same_presentation() {
        use crate::lang::dsrv::modules::ModuleCollector;
        use crate::lang::dsrv::source_map::SourceLabel;

        let header = "use experimental::{modules, functions}\n";
        let definition = "def tagged(n: Int) -> Str = \"a\" as Str\n";
        for imported in [false, true] {
            let (root, expected) = if imported {
                (
                    format!(
                        "{header}mod lib\nuse lib\nin x: Int\nout y: Str\ny = lib::tagged(x)\n"
                    ),
                    "warning[dsrv.redundant-cast]: cast from Str to Str is redundant\n  \
                     --> lib.dsrv:2:29 (bytes 67..77)\n  \
                     called at model.dsrv:6:5 (bytes 80..94)\n",
                )
            } else {
                (
                    format!("{header}{definition}in x: Int\nout y: Str\ny = tagged(x)\n"),
                    "warning[dsrv.redundant-cast]: cast from Str to Str is redundant\n  \
                     --> model.dsrv:2:29 (bytes 67..77)\n  \
                     called at model.dsrv:5:5 (bytes 103..112)\n",
                )
            };
            let mut collector =
                ModuleCollector::with_label(&root, SourceLabel::Path("model.dsrv".into())).unwrap();
            if imported {
                collector
                    .supply_labelled(
                        &format!("{header}{definition}"),
                        SourceLabel::Path("lib.dsrv".into()),
                    )
                    .unwrap();
            }
            let spec = collector.finish().unwrap().expand(None).unwrap();
            let (checked, warnings) = spec.check().into_parts();
            drop(checked.unwrap());
            assert_eq!(rendered(&root, &warnings), expected);
        }
    }

    #[test]
    fn an_argument_warning_stays_at_the_argument_with_the_supplied_label() {
        use crate::lang::dsrv::ast::CheckedDsrvSpecification;

        let source = "use experimental::functions\n\
                      def identity(s: Str) -> Str = s\n\
                      out y: Str = identity(\"a\" as Str)\n";
        let (checked, warnings) = CheckedDsrvSpecification::parse(source)
            .unwrap()
            .into_parts();
        drop(checked.unwrap());
        let mut out = Vec::new();
        render_warnings(&mut out, REPLACEMENT_LABEL, source, &warnings).unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "warning[dsrv.redundant-cast]: cast from Str to Str is redundant\n  \
             --> <reconfiguration>:3:23 (bytes 82..92)\n"
        );
    }

    #[test]
    fn no_warnings_render_nothing() {
        assert_eq!(rendered("out y: Str", &[]), "");
    }

    struct FailingWriter;

    impl Write for FailingWriter {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::other("closed"))
        }

        fn flush(&mut self) -> io::Result<()> {
            Err(io::Error::other("closed"))
        }
    }

    #[test]
    fn a_failed_write_is_returned() {
        let error = render_warnings(
            &mut FailingWriter,
            "model.dsrv",
            "",
            &[warning(SemanticWarningKind::RedundantCast, None)],
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "closed");
    }
}
