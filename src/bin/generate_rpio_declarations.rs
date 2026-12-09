//! Translate an application's observation schema into the DSRV declarations
//! its specifications import.
//!
//! ```sh
//! generate_rpio_declarations observation_schema.json --output declarations.dsrv
//! ```
//!
//! The application authors `observation_schema.json` once:
//!
//! ```json
//! {"schema_version": 4,
//!  "knowledge": {"FrameRef": {"frame_path": "Option<Str>", "brightness": "Option<Float>"}},
//!  "message": {"reason": "Option<Str>"},
//!  "trigger": {"detection_type": "Option<Str>"}}
//! ```
//!
//! Each field type is DSRV type syntax, pasted verbatim. The generator emits one
//! open struct per Knowledge key, the `Knowledge` union of them, the open
//! `Message` (sent) and `Trigger` (received) structs, and one accessor per key
//! that selects a cited `Resolved` tuple of that key. It emits no journal
//! vocabulary, which `rpio::journal` declares, and no application checks.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::Context;
use clap::Parser;
use trustworthiness_checker::lang::dsrv::{parser::is_identifier, source::TypeName};

#[derive(Parser)]
#[command(about = "Generate DSRV declarations from an RPIO observation schema")]
struct Args {
    /// The application's `observation_schema.json`.
    schema: PathBuf,
    /// Where to write the module; standard output if omitted.
    #[arg(long)]
    output: Option<PathBuf>,
    /// Exit with failure if the output file differs from what would be
    /// generated, instead of writing it.
    #[arg(long, requires = "output")]
    check: bool,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let path = args.schema.display().to_string();
    let schema = ObservationSchema::read(&args.schema)?;
    let source = args
        .schema
        .file_name()
        .map_or(path.clone(), |name| name.to_string_lossy().into_owned());
    let text = generate(&schema, &source);
    match args.output {
        None => print!("{text}"),
        Some(output) if args.check => {
            let current = std::fs::read_to_string(&output)
                .with_context(|| format!("{} could not be read", output.display()))?;
            anyhow::ensure!(
                current == text,
                "{} is not the declarations generated from {path}; regenerate it",
                output.display()
            );
        }
        Some(output) => std::fs::write(&output, text)
            .with_context(|| format!("{} could not be written", output.display()))?,
    }
    Ok(())
}

/// The only schema version this generator reads.
const SCHEMA_VERSION: u32 = 4;

/// Field name to DSRV type, in the schema's (sorted) order.
type Fields = BTreeMap<String, String>;

/// An application's observation schema.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ObservationSchema {
    schema_version: u32,
    knowledge: BTreeMap<String, Fields>,
    #[serde(default)]
    message: Fields,
    #[serde(default)]
    trigger: Fields,
}

/// Names defined, imported, or used as constructors in the generated module.
const RESERVED: [&str; 7] = [
    "Knowledge",
    "Message",
    "Trigger",
    "Resolved",
    "Option",
    "Some",
    "None",
];

impl ObservationSchema {
    fn read(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| {
            format!("observation schema `{}` could not be read", path.display())
        })?;
        Self::parse(&text).with_context(|| format!("observation schema `{}`", path.display()))
    }

    fn parse(text: &str) -> anyhow::Result<Self> {
        let schema: Self = serde_json::from_str(text)?;
        schema.validate()?;
        Ok(schema)
    }

    fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.schema_version == SCHEMA_VERSION,
            "schema_version is {}, and only version {SCHEMA_VERSION} is read",
            self.schema_version
        );
        anyhow::ensure!(
            !self.knowledge.is_empty(),
            "knowledge must contain at least one key"
        );
        let mut accessors = BTreeMap::new();
        for (key, fields) in &self.knowledge {
            anyhow::ensure!(
                key.starts_with(|c: char| c.is_ascii_uppercase())
                    && TypeName::new(key.as_str()).is_ok(),
                "Knowledge key `{key}` is not a type name"
            );
            anyhow::ensure!(
                !RESERVED.contains(&key.as_str()),
                "Knowledge key `{key}` would hide the generated type of that name"
            );
            let accessor = snake(key);
            if let Some(previous) = accessors.insert(accessor.clone(), key) {
                anyhow::bail!(
                    "Knowledge keys `{previous}` and `{key}` produce duplicate accessor `{accessor}`"
                );
            }
            anyhow::ensure!(
                is_identifier(&accessor),
                "Knowledge key `{key}` produces reserved accessor `{accessor}`"
            );
            check_fields(&format!("Knowledge key `{key}`"), fields)?;
        }
        check_fields("message", &self.message)?;
        check_fields("trigger", &self.trigger)
    }
}

fn check_fields(owner: &str, fields: &Fields) -> anyhow::Result<()> {
    for (name, ty) in fields {
        anyhow::ensure!(identifier(name), "{owner} field `{name}` is not a name");
        anyhow::ensure!(
            !ty.trim().is_empty() && !ty.contains(['\n', '\r']),
            "{owner} field `{name}` has no type on one line"
        );
    }
    Ok(())
}

fn identifier(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// An open struct of `fields`.
fn open_struct(fields: &Fields) -> String {
    let mut members: Vec<String> = fields
        .iter()
        .map(|(name, ty)| {
            let field = if is_identifier(name) {
                name.clone()
            } else {
                format!("\"{name}\"")
            };
            format!("{field}: {}", ty.trim())
        })
        .collect();
    members.push("...".into());
    format!("Struct<{}>", members.join(", "))
}

/// `FrameRef` -> `frame_ref`.
fn snake(name: &str) -> String {
    let mut out = String::new();
    for (index, c) in name.chars().enumerate() {
        if c.is_ascii_uppercase() {
            if index > 0 {
                out.push('_');
            }
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

/// The DSRV module text for `schema`, recording `source` as its origin.
fn generate(schema: &ObservationSchema, source: &str) -> String {
    let mut out = String::new();
    let mut line = |text: &str| {
        out.push_str(text);
        out.push('\n');
    };
    line(&format!(
        "// GENERATED from {source} by generate_rpio_declarations; do not edit."
    ));
    line("use experimental::high_level_dsrv");
    line("use rpio::journal::{Resolved}");
    line("use std::option::Option");
    line("");
    line("// Knowledge values, one type per key.");
    for (key, fields) in &schema.knowledge {
        line(&format!("type {key} = {}", open_struct(fields)));
    }
    let arms: Vec<String> = schema
        .knowledge
        .keys()
        .map(|key| format!("{key}: {key}"))
        .collect();
    line(&format!("type Knowledge = Union<{}>", arms.join(", ")));
    line("");
    line("// The messages callbacks send (Event) and the messages that start them (Start).");
    line(&format!("type Message = {}", open_struct(&schema.message)));
    line(&format!("type Trigger = {}", open_struct(&schema.trigger)));
    line("");
    line("// The value of a cited tuple, when it is of that key.");
    for key in schema.knowledge.keys() {
        line(&format!(
            "def {}(r: Option<Resolved<Knowledge>>) -> Option<{key}> =\n  \
             match(r) {{ Some({{ value: {key}(v), .. }}) -> Some(v), _ -> None }}",
            snake(key)
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_open_structs_knowledge_union_and_accessors() {
        let schema = ObservationSchema::parse(
            r#"{
                "schema_version": 4,
                "knowledge": {
                    "FrameRef": {"frame_path": "Option<Str>", "brightness": "Option<Float>"},
                    "ActiveModel": {"model_id": "Int"}
                },
                "message": {"reason": "Option<Str>"},
                "trigger": {"detection_type": "Option<Str>"}
            }"#,
        )
        .unwrap();
        let text = generate(&schema, "observation_schema.json");
        assert_eq!(
            text,
            concat!(
                "// GENERATED from observation_schema.json by generate_rpio_declarations; do not edit.\n",
                "use experimental::high_level_dsrv\n",
                "use rpio::journal::{Resolved}\n",
                "use std::option::Option\n",
                "\n",
                "// Knowledge values, one type per key.\n",
                "type ActiveModel = Struct<model_id: Int, ...>\n",
                "type FrameRef = Struct<brightness: Option<Float>, frame_path: Option<Str>, ...>\n",
                "type Knowledge = Union<ActiveModel: ActiveModel, FrameRef: FrameRef>\n",
                "\n",
                "// The messages callbacks send (Event) and the messages that start them (Start).\n",
                "type Message = Struct<reason: Option<Str>, ...>\n",
                "type Trigger = Struct<detection_type: Option<Str>, ...>\n",
                "\n",
                "// The value of a cited tuple, when it is of that key.\n",
                "def active_model(r: Option<Resolved<Knowledge>>) -> Option<ActiveModel> =\n",
                "  match(r) { Some({ value: ActiveModel(v), .. }) -> Some(v), _ -> None }\n",
                "def frame_ref(r: Option<Resolved<Knowledge>>) -> Option<FrameRef> =\n",
                "  match(r) { Some({ value: FrameRef(v), .. }) -> Some(v), _ -> None }\n",
            )
        );
    }

    #[test]
    fn a_schema_is_refused_unless_it_names_types_and_fields() {
        for (text, problem) in [
            (r#"{"schema_version":3,"knowledge":{}}"#, "schema_version"),
            (
                r#"{"schema_version":4,"knowledge":{"frame":{}}}"#,
                "type name",
            ),
            (r#"{"schema_version":4,"knowledge":{"Message":{}}}"#, "hide"),
            (
                r#"{"schema_version":4,"knowledge":{"A":{"x y":"Int"}}}"#,
                "not a name",
            ),
            (
                r#"{"schema_version":4,"knowledge":{"A":{"x":" "}}}"#,
                "no type",
            ),
            (
                r#"{"schema_version":4,"knowledge":{},"extra":1}"#,
                "unknown field",
            ),
        ] {
            let error = format!("{:#}", ObservationSchema::parse(text).unwrap_err());
            assert!(error.contains(problem), "{text}: {error}");
        }
    }

    #[test]
    fn generated_declarations_check_and_name_boundaries_are_rejected() {
        let schema = ObservationSchema::parse(
            r#"{"schema_version":4,"knowledge":{"FrameRef":{"type":"Int"}}}"#,
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt;
            let name = format!("rpio-schema-{}-", std::process::id());
            let mut bytes = name.into_bytes();
            bytes.extend_from_slice(b"\xff.json");
            let path = std::env::temp_dir().join(std::ffi::OsString::from_vec(bytes));
            std::fs::write(
                &path,
                r#"{"schema_version":4,"knowledge":{"FrameRef":{"type":"Int"}}}"#,
            )
            .unwrap();
            assert_eq!(ObservationSchema::read(&path).unwrap(), schema);
            std::fs::remove_file(path).unwrap();
        }
        let text = generate(&schema, "schema.json");
        assert!(text.contains("\"type\": Int"));
        let spec = trustworthiness_checker::lang::dsrv::parser::parse_str(&text)
            .expect("generated declarations parse");
        let (checked, _) = spec.check().into_parts();
        checked.expect("generated declarations check with rpio::journal");
        for knowledge in [
            r#"{}"#,
            r#"{"FooBar":{},"Foo_bar":{}}"#,
            r#"{"Int":{}}"#,
            r#"{"Option":{}}"#,
            r#"{"Resolved":{}}"#,
            r#"{"Some":{}}"#,
            r#"{"None":{}}"#,
            r#"{"Match":{}}"#,
            r#"{"Default":{}}"#,
        ] {
            let source = format!(r#"{{"schema_version":4,"knowledge":{knowledge}}}"#);
            assert!(ObservationSchema::parse(&source).is_err(), "{source}");
        }
    }
}
