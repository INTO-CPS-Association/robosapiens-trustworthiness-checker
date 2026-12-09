//! The filesystem boundary of module loading: reading a root file and the
//! module files it declares. Resolution itself is [`super::load`]'s, which
//! reads nothing.

use std::path::Path;

use crate::lang::dsrv::errors::{DsrvSourceError, SourceReadError};

use crate::lang::dsrv::{
    ast::DsrvSpecification,
    ast::imports::ModuleName,
    expand::language::Dialect,
    modules::{ModuleCollector, ModuleSources, module_file, show_path},
    source_map::SourceLabel,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModuleOrigin {
    Filesystem(String),
    Embedded,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivatedModule {
    pub path: String,
    pub origin: ModuleOrigin,
}

/// A specification read from disk and expanded with the default libraries.
pub struct LoadedSpecification {
    pub specification: DsrvSpecification,
    pub root_source: String,
    pub modules: Vec<ActivatedModule>,
}

/// Read a program and every filesystem module it declares.
pub async fn collect_modules_from_file(file: &str) -> Result<ModuleSources, DsrvSourceError> {
    let directory = Path::new(file)
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_owned();
    let root = smol::fs::read_to_string(file).await.map_err(|source| {
        DsrvSourceError::from(SourceReadError {
            path: file.into(),
            source,
        })
        .in_module(&[], SourceLabel::Path(file.into()))
    })?;
    let mut collector = ModuleCollector::with_label(&root, SourceLabel::Path(file.into()))?;
    while let Some(path) = collector.next_request().map(<[ModuleName]>::to_vec) {
        let location = directory.join(module_file(&path));
        let source = smol::fs::read_to_string(&location)
            .await
            .map_err(|source| {
                DsrvSourceError::from(SourceReadError {
                    path: location.clone(),
                    source,
                })
                .in_module(
                    &path,
                    SourceLabel::Path(location.display().to_string().into()),
                )
            })?;
        collector.supply_labelled(
            &source,
            SourceLabel::Path(location.display().to_string().into()),
        )?;
    }
    Ok(collector.finish()?)
}

/// Load and expand the complete root specification without checking it.
pub async fn load_specification_file(
    file: &str,
    requested_dialect: Option<Dialect>,
) -> Result<LoadedSpecification, DsrvSourceError> {
    let sources = collect_modules_from_file(file).await?;
    let directory = Path::new(file).parent().unwrap_or_else(|| Path::new("."));
    let modules = sources
        .paths()
        .filter(|path| !path.is_empty())
        .map(|path| ActivatedModule {
            path: show_path(path),
            origin: if sources.is_embedded(path) {
                ModuleOrigin::Embedded
            } else {
                ModuleOrigin::Filesystem(directory.join(module_file(path)).display().to_string())
            },
        })
        .collect();
    let root_source = sources.root_source().to_owned();
    Ok(LoadedSpecification {
        specification: sources.expand(requested_dialect)?,
        root_source,
        modules,
    })
}
