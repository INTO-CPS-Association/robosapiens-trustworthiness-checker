//! The embedded `rpio` DSRV library: the vocabulary of observation journal
//! records (`rpio::journal`) and MAPLE-K observation and event helpers
//! (`rpio::maplek`). Its sources live under `language-libs/dsrv/rpio/`.

use crate::lang::dsrv::modules::{EmbeddedLibrary, EmbeddedModule};

/// The library, as the default registry embeds it.
pub(crate) const LIBRARY: EmbeddedLibrary = EmbeddedLibrary::new(
    &["rpio"],
    &[
        EmbeddedModule {
            path: &["rpio", "journal"],
            file: "rpio/journal.dsrv",
            source: include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/language-libs/dsrv/rpio/journal.dsrv"
            )),
        },
        EmbeddedModule {
            path: &["rpio", "journal", "knowledge"],
            file: "rpio/journal/knowledge.dsrv",
            source: include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/language-libs/dsrv/rpio/journal/knowledge.dsrv"
            )),
        },
        EmbeddedModule {
            path: &["rpio", "journal", "state"],
            file: "rpio/journal/state.dsrv",
            source: include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/language-libs/dsrv/rpio/journal/state.dsrv"
            )),
        },
        EmbeddedModule {
            path: &["rpio", "journal", "timing"],
            file: "rpio/journal/timing.dsrv",
            source: include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/language-libs/dsrv/rpio/journal/timing.dsrv"
            )),
        },
        EmbeddedModule {
            path: &["rpio", "maplek"],
            file: "rpio/maplek.dsrv",
            source: include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/language-libs/dsrv/rpio/maplek.dsrv"
            )),
        },
        EmbeddedModule {
            path: &["rpio", "maplek", "events"],
            file: "rpio/maplek/events.dsrv",
            source: include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/language-libs/dsrv/rpio/maplek/events.dsrv"
            )),
        },
        EmbeddedModule {
            path: &["rpio", "maplek", "observe"],
            file: "rpio/maplek/observe.dsrv",
            source: include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/language-libs/dsrv/rpio/maplek/observe.dsrv"
            )),
        },
    ],
);
