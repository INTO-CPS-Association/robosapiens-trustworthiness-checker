//! DSRV language suites spanning parsing, expansion, checking and execution.
//! Checker-internal tests live under `type_checker::tests`; these exercise the
//! language features through the public pipeline and shared execution fixtures.

mod casts;
mod constants;
mod duration_literals;
mod equation_where;
mod generics;
mod lexical;
mod library_registry;
mod loading_errors;
mod local_streams;
mod matches;
mod modules;
mod newtypes;
mod search_paths;
mod std_list;
mod std_option;
mod std_stream;
mod std_timing;
mod stream_functions;
mod struct_updates;
mod tagged_unions;
mod validation;
mod warnings;

mod support;
