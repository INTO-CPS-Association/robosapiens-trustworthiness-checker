//! The filesystem boundary of module loading: reading a root file, its
//! `dsrv.toml` manifest and the module files it declares or imports.
//! Resolution itself is [`super::load`]'s, which reads nothing.

use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::Path;

use crate::lang::dsrv::errors::{DsrvSourceError, DsrvSourceErrorKind, SourceReadError};

use crate::lang::dsrv::{
    ast::DsrvSpecification,
    ast::imports::ModuleName,
    expand::language::Dialect,
    modules::{
        ModuleCollector, ModuleError, ModulePath, ModuleRequestKind, ModuleSources, module_file,
        show_path,
    },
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    #[serde(default)]
    search: Vec<String>,
}

async fn find_import(
    directory: &Path,
    manifest: &Manifest,
    path: &[ModuleName],
) -> Result<Option<std::path::PathBuf>, DsrvSourceError> {
    for dir in &manifest.search {
        let candidate = directory.join(dir).join(module_file(path));
        match smol::fs::metadata(&candidate).await {
            Ok(metadata) if metadata.is_file() => return Ok(Some(candidate)),
            Ok(_) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ) => {}
            Err(source) => {
                return Err(SourceReadError {
                    path: candidate,
                    source,
                }
                .into());
            }
        }
    }
    Ok(None)
}

fn declared_location(
    directory: &Path,
    locations: &BTreeMap<ModulePath, std::path::PathBuf>,
    collector: &ModuleCollector,
    path: &[ModuleName],
) -> std::path::PathBuf {
    let owner = collector.declaring_module(path);
    let base = if owner.is_empty() {
        directory.to_owned()
    } else {
        let source = locations
            .get(owner)
            .expect("declaring module has a location");
        source
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(source.file_stem().expect("module file has a stem"))
    };
    base.join(module_file(&path[owner.len()..]))
}

async fn collect_with_locations(file: &Path) -> Result<ModuleSources, DsrvSourceError> {
    let directory = file.parent().unwrap_or_else(|| Path::new(".")).to_owned();
    let root = smol::fs::read_to_string(file).await.map_err(|source| {
        DsrvSourceError::from(SourceReadError {
            path: file.into(),
            source,
        })
        .in_module(
            &[],
            SourceLabel::Path(file.to_string_lossy().into_owned().into()),
        )
    })?;

    let manifest_path = directory.join("dsrv.toml");
    let manifest = match smol::fs::read_to_string(&manifest_path).await {
        Ok(text) => Some(toml::from_str::<Manifest>(&text).map_err(|source| {
            DsrvSourceError::from(DsrvSourceErrorKind::Manifest {
                path: manifest_path.clone(),
                source,
            })
        })?),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(source) => {
            return Err(SourceReadError {
                path: manifest_path,
                source,
            }
            .into());
        }
    };
    let mut collector = if manifest.is_some() {
        ModuleCollector::with_label_resolving_imports(
            &root,
            SourceLabel::Path(file.to_string_lossy().into_owned().into()),
        )?
    } else {
        ModuleCollector::with_label(
            &root,
            SourceLabel::Path(file.to_string_lossy().into_owned().into()),
        )?
    };
    let mut locations: BTreeMap<ModulePath, std::path::PathBuf> = BTreeMap::new();

    while let Some(path) = collector.next_request().map(<[ModuleName]>::to_vec) {
        let location = match collector.next_request_kind().expect("pending request") {
            ModuleRequestKind::Declared => {
                declared_location(&directory, &locations, &collector, &path)
            }
            kind @ (ModuleRequestKind::VerifyDeclared | ModuleRequestKind::VerifyImported) => {
                let loaded = locations.get(&path).expect("module has a location");
                let declared = declared_location(&directory, &locations, &collector, &path);
                let imported = if kind == ModuleRequestKind::VerifyDeclared {
                    Some(loaded.clone())
                } else {
                    find_import(
                        &directory,
                        manifest.as_ref().expect("manifest for import requests"),
                        &path,
                    )
                    .await?
                };
                if let Some(imported) = imported {
                    let imported_canonical =
                        smol::fs::canonicalize(&imported).await.map_err(|source| {
                            SourceReadError {
                                path: imported.clone(),
                                source,
                            }
                        })?;
                    let declared_canonical =
                        smol::fs::canonicalize(&declared).await.map_err(|source| {
                            SourceReadError {
                                path: declared.clone(),
                                source,
                            }
                        })?;
                    if imported_canonical != declared_canonical {
                        return Err(ModuleError::ConflictingOrigins {
                            path: show_path(&path),
                            imported: imported.display().to_string(),
                            declared: declared.display().to_string(),
                        }
                        .into());
                    }
                }
                collector.accept_declared_origin();
                continue;
            }
            ModuleRequestKind::Imported => {
                match find_import(
                    &directory,
                    manifest.as_ref().expect("manifest for import requests"),
                    &path,
                )
                .await?
                {
                    Some(location) => location,
                    None => {
                        collector.decline();
                        continue;
                    }
                }
            }
        };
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
        locations.insert(path, location.clone());
        collector.supply_labelled(
            &source,
            SourceLabel::Path(location.display().to_string().into()),
        )?;
    }
    collector.finish()
}

/// Read a program and its declared or manifest-resolved modules.
pub async fn collect_modules_from_file(
    file: impl AsRef<Path>,
) -> Result<ModuleSources, DsrvSourceError> {
    collect_with_locations(file.as_ref()).await
}

/// Load and expand the complete root specification without checking it.
pub async fn load_specification_file(
    file: impl AsRef<Path>,
    requested_dialect: Option<Dialect>,
) -> Result<LoadedSpecification, DsrvSourceError> {
    let file = file.as_ref();
    let sources = collect_with_locations(file).await?;
    let modules = sources
        .paths()
        .filter(|path| !path.is_empty())
        .map(|path| ActivatedModule {
            path: show_path(path),
            origin: if sources.is_embedded(path) {
                ModuleOrigin::Embedded
            } else {
                match sources.label(path).expect("filesystem source has a label") {
                    SourceLabel::Path(path) => ModuleOrigin::Filesystem(path.to_string()),
                    _ => unreachable!("filesystem source has a path label"),
                }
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
