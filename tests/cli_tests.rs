//! # CLI Integration Tests
//!
//! This module contains integration tests for the trustworthiness checker's command-line interface.
//! These tests run the actual compiled binary and verify its behaviour with various input files
//! and command-line options using custom fixture files.
//!
//! ## Test Organization
//!
//! The tests are organized into several categories:
//! - **Basic functionality tests**: Simple addition, counter, string concatenation
//! - **Data type tests**: Integer, Float, String, Boolean operations
//! - **Language feature tests**: If-else conditions, past indexing, arithmetic operations
//! - **Error handling tests**: Invalid files, malformed input, missing arguments
//! - **CLI option tests**: Different parser modes, language modes, distribution modes
//! - **Edge case tests**: Empty input, single timestep, help output
//!
//! ## Test Fixtures
//!
//! All test data is stored in the `tests/fixtures/` directory:
//!
//! ### Model Files (`.dsrv`)
//! - `simple_add_typed.dsrv` - Basic addition with typed inputs
//! - `counter.dsrv` - Counter with past indexing
//! - `string_concat.dsrv` - String concatenation
//! - `float_arithmetic.dsrv` - Float arithmetic operations
//! - `if_else.dsrv` - Conditional logic
//! - `past_indexing.dsrv` - Past value access
//! - `debug_simple.dsrv` - Minimal test case
//!
//! ### Input Files (`.input`)
//! - `simple_add_typed.input` - Integer inputs for addition
//! - `counter.input` - Sequential integer inputs
//! - `string_concat.input` - String inputs
//! - `float_arithmetic.input` - Float inputs
//! - `if_else.input` - Mixed positive/negative integers
//! - `past_indexing.input` - Sequential inputs for past indexing
//! - `debug_simple.input` - Minimal test inputs
//! - `malformed.input` - Malformed input for error testing
//! - `single_timestep.input` - Single timestep test data
//! - `empty.input` - Empty input file for edge case testing
//!
//! ## Input File Format
//!
//! Input files use this format:
//! ```text
//! 0: var1 = value1
//!    var2 = value2
//! 1: var1 = value3
//!    var2 = value4
//! ```
//!
//! Where:
//! - `0:`, `1:`, etc. are timestep markers
//! - `var1`, `var2` are input variable names
//! - `value1`, `value2` are the values (Int, Float, String, Bool)
//!
//! ## Running Tests
//!
//! ### Prerequisites
//! 1. Build the project: `cargo build`
//! 2. Ensure the binary exists at `target/debug/trustworthiness_checker`
//!
//! ### Commands
//! ```bash
//! # Run all CLI integration tests
//! cargo test cli_integration_tests
//!
//! # Run specific test
//! cargo test test_simple_add_typed
//!
//! # Run with verbose output
//! cargo test test_simple_add_typed -- --nocapture
//! ```
//!
//! ## Test Coverage
//!
//! The tests cover:
//! - Basic arithmetic operations (add, subtract, multiply, divide)
//! - String operations (concatenation)
//! - Boolean operations and conditionals
//! - Past indexing and temporal operations
//! - Type system (Int, Float, String, Bool)
//! - Error handling (file not found, parse errors)
//! - CLI argument parsing
//! - Different parser modes
//! - Different language modes
//! - Output formatting
//! - Edge cases (empty input, single timestep)
//!
//! ## Debugging Failed Tests
//!
//! ### Common Issues
//! 1. **Binary not found**: Run `cargo build` first
//! 2. **File not found**: Check that fixture files exist
//! 3. **Parse errors**: Verify model syntax is correct
//! 4. **Output format changes**: Update expected output strings
//!
//! ### Debug Commands
//! ```bash
//! # Run binary manually to see output
//! ./target/debug/trustworthiness_checker tests/fixtures/simple_add_typed.dsrv \
//!   --input-file tests/fixtures/simple_add_typed.input --output-stdout
//!
//! # Run single test in isolation
//! cargo test test_simple_add_typed --exact
//! ```
//!
//! ## Dependencies
//!
//! The integration tests require:
//! - Access to the compiled binary
//! - Test fixture files in `tests/fixtures/` directory

#[cfg(test)]
mod integration_tests {

    use futures::FutureExt;
    use macro_rules_attribute::apply;
    use smol::process::Command;
    use smol::{LocalExecutor, Timer};
    #[cfg(feature = "ros")]
    use std::fs;
    #[cfg(feature = "ros")]
    use std::os::unix::process::ExitStatusExt;
    use std::path::Path;
    use std::rc::Rc;
    use std::time::Duration;
    #[cfg(feature = "ros")]
    use tc_testutils::ros::qualified_ros_name;
    use tracing::{error, info};
    use trustworthiness_checker::async_test;

    /// Helper function to get the path to the binary
    fn get_binary_path() -> String {
        env!("CARGO_BIN_EXE_trustworthiness_checker").to_owned()
    }

    /// Helper function to run the CLI with given arguments and return output
    async fn run_cli(args: &[&str]) -> Result<std::process::Output, std::io::Error> {
        let binary_path = get_binary_path();
        info!("Running CLI command: {} {}", binary_path, args.join(" "));

        // Add timeout to prevent hanging
        let command_future = Command::new(binary_path)
            .args(args)
            .env("RUST_LOG", "error")
            .output();
        let timeout_future = smol::Timer::after(Duration::from_secs(5));

        futures::select! {
            result = command_future.fuse() => result,
            _ = futures::FutureExt::fuse(timeout_future) => {
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "CLI command timed out after 5 seconds"
                ))
            }
        }
    }

    async fn run_cli_with_rust_log(
        args: &[&str],
        rust_log: &str,
    ) -> Result<std::process::Output, std::io::Error> {
        Command::new(get_binary_path())
            .args(args)
            .env("RUST_LOG", rust_log)
            .output()
            .await
    }

    /// Helper function to run CLI with streaming output capture for infinite processes
    async fn run_cli_streaming(
        args: &[&str],
        timeout: Duration,
    ) -> Result<(String, String, Option<std::process::ExitStatus>), std::io::Error> {
        use smol::io::{AsyncBufReadExt, BufReader};
        use std::process::Stdio;

        let binary_path = get_binary_path();

        let mut child = Command::new(binary_path)
            .args(args)
            .env("RUST_LOG", "error")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;

        let stdout = child.stdout.take().unwrap();
        let stderr = child.stderr.take().unwrap();
        let mut stdout_reader = BufReader::new(stdout);
        let mut stderr_reader = BufReader::new(stderr);
        let mut stdout_output = String::new();
        let mut stderr_output = String::new();
        let mut stdout_line = String::new();
        let mut stderr_line = String::new();

        // Read output with timeout
        let mut expected_lines = 0;
        let start_time = std::time::Instant::now();
        let timeout_duration = Duration::from_secs(10);
        let mut process_exited = false;
        let mut exit_status = None;

        loop {
            // Check timeout
            if start_time.elapsed() > timeout_duration {
                break; // Timeout reached
            }

            let timeout_future = Timer::after(timeout);
            futures::select! {
                result = stdout_reader.read_line(&mut stdout_line).fuse() => {
                    match result {
                        Ok(0) => break, // EOF
                        Ok(_) => {
                            stdout_output.push_str(&stdout_line);
                            // Check if we got expected outputs (z = 4 and z = 6)
                            if stdout_line.contains("4") || stdout_line.contains("6") {
                                expected_lines += 1;
                                if expected_lines >= 2 {
                                    error!("Too much output in CLI test, terminating process");
                                    break; // Got both expected outputs
                                }
                            }
                            stdout_line.clear();
                        }
                        Err(e) => return Err(e),
                    }
                }
                result = stderr_reader.read_line(&mut stderr_line).fuse() => {
                    match result {
                        Ok(0) => {}, // EOF on stderr
                        Ok(_) => {
                            stderr_output.push_str(&stderr_line);
                            stderr_line.clear();
                        }
                        Err(_) => {}, // Ignore stderr read errors
                    }
                }
                _ = futures::FutureExt::fuse(timeout_future) => {
                    // Check if process has exited
                    if let Ok(status) = child.try_status() {
                        if let Some(exit_status_val) = status {
                            exit_status = Some(exit_status_val);
                            process_exited = true;
                            break;
                        }
                    }
                    // Short timeout to avoid blocking, continue loop
                }
            }

            if process_exited {
                break;
            }
        }

        // Terminate the child process if it hasn't exited naturally
        if !process_exited {
            if let Err(_) = child.kill() {
                // If kill fails, try to wait for natural termination
            }
            if let Ok(status) = child.status().await {
                exit_status = Some(status);
            }
        }

        Ok((stdout_output, stderr_output, exit_status))
    }

    /// Helper function to get fixture file path
    fn fixture_path(filename: &str) -> String {
        format!("tests/fixtures/{}", filename)
    }

    fn temporary_output_config_path(label: &str) -> String {
        std::env::temp_dir()
            .join(format!(
                "trustworthiness-checker-cli-output-{label}-{}.json5",
                std::process::id()
            ))
            .to_string_lossy()
            .into_owned()
    }

    fn assert_cli_error_contains(output: &std::process::Output, fragments: &[&str]) {
        assert!(
            !output.status.success(),
            "CLI unexpectedly succeeded; stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !stderr.trim().is_empty(),
            "CLI error did not explain the failure"
        );
        for fragment in fragments {
            assert!(
                stderr.contains(fragment),
                "Expected stderr to contain {fragment:?}, got: {stderr}"
            );
        }
    }

    #[cfg(feature = "ros")]
    fn render_template(template_path: &str, replacements: &[(&str, &str)]) -> String {
        let mut content =
            fs::read_to_string(template_path).expect("Failed to read mapping template file");
        for (placeholder, value) in replacements {
            content = content.replace(placeholder, value);
        }
        content
    }

    #[cfg(feature = "ros")]
    fn cleanup_file(path: &str) {
        let _ = fs::remove_file(path);
    }

    /// Test simple addition with typed inputs
    #[apply(async_test)]
    async fn test_simple_add_typed() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);

        // Expected output: z = 3, 7 (from adding x + y for each timestep)
        assert!(
            stdout.contains("3"),
            "Expected output '3' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("7"),
            "Expected output '7' not found in: {}",
            stdout
        );
    }

    /// Test simple addition with typed inputs: check default stdout usage
    #[apply(async_test)]
    async fn test_simple_add_typed_no_stdout() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);

        // Expected output: z = 3, 7 (from adding x + y for each timestep)
        assert!(
            stdout.contains("3"),
            "Expected output '3' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("7"),
            "Expected output '7' not found in: {}",
            stdout
        );
    }

    /// Test counter with past indexing
    #[apply(async_test)]
    async fn test_counter() {
        let output = run_cli(&[
            &fixture_path("counter.dsrv"),
            "--input-file",
            &fixture_path("counter.input"),
            "--output-stdout",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);

        // Expected output: z = 1, 2, 3, 4 (cumulative sum)
        assert!(
            stdout.contains("1"),
            "Expected output '1' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("2"),
            "Expected output '2' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("3"),
            "Expected output '3' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("4"),
            "Expected output '4' not found in: {}",
            stdout
        );
    }

    /// Test string concatenation
    #[apply(async_test)]
    async fn test_string_concat() {
        let output = run_cli(&[
            &fixture_path("string_concat.dsrv"),
            "--input-file",
            &fixture_path("string_concat.input"),
            "--output-stdout",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);

        // Expected output: concatenated strings
        assert!(
            stdout.contains("HelloWorld"),
            "Expected 'HelloWorld' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("Test123"),
            "Expected 'Test123' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("AB"),
            "Expected 'AB' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("Empty"),
            "Expected 'Empty' not found in: {}",
            stdout
        );
    }

    /// Test float arithmetic operations
    #[apply(async_test)]
    async fn test_float_arithmetic() {
        let output = run_cli(&[
            &fixture_path("float_arithmetic.dsrv"),
            "--input-file",
            &fixture_path("float_arithmetic.input"),
            "--output-stdout",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);

        // Expected output: sum=13.0, diff=8.0, product=26.25, quotient=4.2 for first timestep
        assert!(
            stdout.contains("13"),
            "Expected sum '13' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("8"),
            "Expected diff '8' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("26.25"),
            "Expected product '26.25' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("4.2"),
            "Expected quotient '4.2' not found in: {}",
            stdout
        );
    }

    /// Test if-else conditional logic
    #[apply(async_test)]
    async fn test_if_else() {
        let output = run_cli(&[
            &fixture_path("if_else.dsrv"),
            "--input-file",
            &fixture_path("if_else.input"),
            "--output-stdout",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);

        // Check that the output contains expected values
        // First timestep: x=5, y=3, so result=5 (max), positive=true
        // Second timestep: x=2, y=8, so result=8 (max), positive=true
        // Fourth timestep: x=-5, y=2, so result=2 (max), positive=false
        assert!(
            stdout.contains("5"),
            "Expected result '5' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("8"),
            "Expected result '8' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("true"),
            "Expected 'true' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("false"),
            "Expected 'false' not found in: {}",
            stdout
        );
    }

    /// Test past indexing functionality
    #[apply(async_test)]
    async fn test_past_indexing() {
        let output = run_cli(&[
            &fixture_path("past_indexing.dsrv"),
            "--input-file",
            &fixture_path("past_indexing.input"),
            "--output-stdout",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);

        // Verify that past indexing works correctly
        // At timestep 0: current=1, prev1=0, prev2=0, diffprev=1, sumlast3=1
        // At timestep 1: current=2, prev1=1, prev2=0, diffprev=1, sumlast3=3
        // At timestep 2: current=3, prev1=2, prev2=1, diffprev=1, sumlast3=6
        assert!(
            stdout.contains("1"),
            "Expected current '1' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("2"),
            "Expected current '2' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("3"),
            "Expected current '3' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("6"),
            "Expected sumlast3 '6' not found in: {}",
            stdout
        );
    }

    /// Test error handling for invalid model file
    #[apply(async_test)]
    async fn test_invalid_model_file() {
        let output = run_cli(&[
            "nonexistent_model.dsrv",
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            !output.status.success(),
            "CLI should have failed with invalid model file"
        );

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("nonexistent_model.dsrv"), "{stderr}");
        assert!(stderr.contains("No such file"), "{stderr}");
        assert_eq!(stderr.matches("No such file").count(), 1, "{stderr}");
    }

    #[apply(async_test)]
    async fn semi_sync_matches_dataflow_for_lexical_match_calls() {
        let model = fixture_path("lexical_match_calls.dsrv");
        let input = fixture_path("lexical_match_calls.input");
        let expected = [
            "direct[0] = true",
            "direct[1] = false",
            "direct[2] = true",
            "forwarded[0] = true",
            "forwarded[1] = false",
            "forwarded[2] = false",
            "nested[0] = true",
            "nested[1] = false",
            "nested[2] = true",
        ];
        for semantics in ["typed-untimed", "gradual-typed-untimed"] {
            for runtime in ["dataflow", "semi-sync"] {
                let output = run_cli(&[
                    &model,
                    "--input-file",
                    &input,
                    "--output-stdout",
                    "--runtime",
                    runtime,
                    "--semantics",
                    semantics,
                ])
                .await
                .expect("the checker runs");
                assert!(
                    output.status.success(),
                    "{runtime}/{semantics}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                let stdout = String::from_utf8(output.stdout).expect("UTF-8 output");
                let mut lines: Vec<_> = stdout.lines().collect();
                lines.sort_unstable();
                assert_eq!(lines, expected, "{runtime}/{semantics}");
            }
        }
    }

    /// Dataflow is the reference runtime for stream function instances;
    /// semi-sync admits them because it produces the same results. The
    /// program has several files, and every output of every tick is compared.
    #[apply(async_test)]
    async fn semi_sync_agrees_with_dataflow_on_every_stream_function_output() {
        let model = fixture_path("stream_function_parity/root.dsrv");
        let input = fixture_path("stream_function_parity/root.input");
        let mut outputs = Vec::new();
        for runtime in ["dataflow", "semi-sync"] {
            let output = run_cli(&[
                &model,
                "--input-file",
                &input,
                "--output-stdout",
                "--runtime",
                runtime,
                "--semantics",
                "untimed",
            ])
            .await
            .expect("the checker runs");
            assert!(
                output.status.success(),
                "{runtime}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let stdout = String::from_utf8(output.stdout).expect("UTF-8 output");
            let mut lines: Vec<String> = stdout.lines().map(str::to_owned).collect();
            lines.sort_unstable();
            outputs.push(lines);
        }
        let dataflow = &outputs[0];
        for expected in [
            // Two uses of `Count`, nested in one `Pair`, keep apart.
            "hits[3] = 3",
            "misses[3] = 1",
            // The struct result, one field at a time.
            "count[3] = 4",
            "total[3] = 16",
            "high[1] = 3",
            "high[3] = 7",
            // A fixed function, and an inferred type parameter.
            "positives[3] = 3",
            "before[0] = -1",
            "before[2] = -1",
            "before[3] = 7",
        ] {
            assert!(
                dataflow.iter().any(|line| line == expected),
                "dataflow lacks {expected}: {dataflow:?}"
            );
        }
        assert_eq!(&outputs[1], dataflow);
    }

    // An overflowing source literal fails at the CLI boundary with
    // diagnostics instead of aborting or being accepted as infinity.
    #[apply(async_test)]
    async fn test_dsrv_syntax_revision_invalid_float_literal() {
        let model = fixture_path("dsrv_syntax_revision_invalid_literal.dsrv");
        let input = fixture_path("empty.input");
        let output = run_cli(&[&model, "--input-file", &input, "--output-stdout"])
            .await
            .expect("Failed to run CLI");

        assert!(
            !output.status.success(),
            "overflowing literal must fail the CLI"
        );
        let diagnostics = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            diagnostics.contains("float literal")
                || diagnostics.contains("could not be parsed")
                || diagnostics.contains("invalid"),
            "expected a source diagnostic, got: {diagnostics}"
        );
    }

    #[apply(async_test)]
    async fn syntax_error_is_reported_once_with_location() {
        let path =
            std::env::temp_dir().join(format!("tc-syntax-error-{}.dsrv", std::process::id()));
        std::fs::write(&path, "out x: Int = ☃\n").unwrap();
        let output = run_cli(&[
            path.to_str().unwrap(),
            "--input-file",
            &fixture_path("empty.input"),
            "--output-stdout",
        ])
        .await
        .unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(path.to_str().unwrap()), "{stderr}");
        assert!(stderr.contains("Invalid token"), "{stderr}");
        assert_eq!(stderr.matches("invalid DSRV syntax").count(), 1, "{stderr}");
    }

    #[apply(async_test)]
    async fn duplicate_equation_is_reported_once() {
        let path =
            std::env::temp_dir().join(format!("tc-duplicate-equation-{}.dsrv", std::process::id()));
        std::fs::write(&path, "out x: Int\nx = 1\nx = 2\n").unwrap();
        let output = run_cli(&[
            path.to_str().unwrap(),
            "--input-file",
            &fixture_path("empty.input"),
            "--output-stdout",
        ])
        .await
        .unwrap();
        std::fs::remove_file(path).unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            stderr.matches("has more than one equation").count(),
            1,
            "{stderr}"
        );
    }

    /// Test error handling for invalid input file
    #[apply(async_test)]
    async fn test_invalid_input_file() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            "nonexistent_input.input",
            "--output-stdout",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            !output.status.success(),
            "CLI should have failed with invalid input file"
        );

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("No such file") || stderr.contains("could not be"),
            "Expected error message not found in: {}",
            stderr
        );
    }

    #[apply(async_test)]
    async fn test_output_config_dsrv_multi_destination() {
        let output = run_cli(&[
            &fixture_path("if_else.dsrv"),
            "--input-file",
            &fixture_path("if_else.input"),
            "--output-config",
            &fixture_path("output_config_dsrv_multi.json5"),
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("result[0]") && stdout.contains("result[1]"),
            "Expected partitioned DSRV output not found in: {stdout}"
        );
    }

    #[apply(async_test)]
    async fn test_output_config_mstlo_multi_destination() {
        let output = run_cli(&[
            &fixture_path("simple_stl.mstlo"),
            "--input-file",
            &fixture_path("simple_stl.input"),
            "--output-config",
            &fixture_path("output_config_mstlo_mirror.json5"),
            "--language",
            "mstlo",
            "--semantics",
            "delayed-qualitative",
            "--execution-policy",
            "synchronous",
            "--mstlo-synchronization",
            "none",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("always_x[0]") && stdout.contains("combo[3]"),
            "Expected mirrored MSTLO output not found in: {stdout}"
        );
    }

    #[apply(async_test)]
    async fn test_output_config_unreadable_path() {
        let missing_path = temporary_output_config_path("missing");
        let _ = std::fs::remove_file(&missing_path);

        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-config",
            &missing_path,
        ])
        .await
        .expect("Failed to run CLI");

        assert_cli_error_contains(&output, &["output config", "could not be read"]);
    }

    #[apply(async_test)]
    async fn test_output_config_malformed_json5() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-config",
            &fixture_path("output_config_malformed.json5"),
        ])
        .await
        .expect("Failed to run CLI");

        assert_cli_error_contains(&output, &["output config", "could not be parsed"]);
    }

    #[apply(async_test)]
    async fn test_output_config_strict_validation() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-config",
            &fixture_path("output_config_missing_limit.json5"),
        ])
        .await
        .expect("Failed to run CLI");

        assert_cli_error_contains(&output, &["limited-null", "limit"]);
    }

    #[apply(async_test)]
    async fn test_output_config_conflicts_with_stdout_binary() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-config",
            &fixture_path("output_config_mstlo_mirror.json5"),
            "--output-stdout",
        ])
        .await
        .expect("Failed to run CLI");

        assert_cli_error_contains(&output, &["output-config", "output-stdout"]);
    }

    #[apply(async_test)]
    async fn test_mstlo_runtime_selector_is_rejected() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--runtime",
            "mstlo",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            !output.status.success(),
            "CLI should reject the unsupported MSTLO runtime selector"
        );

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("invalid value 'mstlo'"),
            "Expected an invalid runtime error, got: {stderr}"
        );
        assert!(
            !stderr.contains("panicked at"),
            "Invalid runtime selection should not panic: {stderr}"
        );
    }

    #[apply(async_test)]
    async fn test_unsupported_dsrv_runtime_semantics_is_rejected_cleanly() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--runtime",
            "dataflow",
            "--semantics",
            "delayed-quantitative",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("--runtime dataflow"), "{stderr}");
        assert!(
            stderr.contains("--semantics delayed-quantitative"),
            "{stderr}"
        );
        assert!(stderr.contains("supports only"), "{stderr}");
        assert!(!stderr.contains("panicked at"), "{stderr}");
    }

    #[apply(async_test)]
    async fn test_causal_rejects_other_runtimes_and_mstlo_before_opening_io() {
        for extra in [
            vec![],
            vec!["--runtime", "async"],
            vec!["--runtime", "dataflow"],
            vec!["--runtime", "distributed"],
            vec!["--runtime", "reconf-semi-sync"],
            vec!["--runtime", "reconf-dataflow"],
            vec!["--language", "mstlo", "--runtime", "semi-sync"],
        ] {
            let mut args = vec![
                "missing.dsrv",
                "--mqtt-input",
                "--output-stdout",
                "--semantics",
                "causal",
            ];
            args.extend_from_slice(&extra);
            let output = run_cli(&args).await.expect("Failed to run CLI");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(!output.status.success(), "{args:?} unexpectedly succeeded");
            assert!(stderr.contains("causal"), "{args:?}: {stderr}");
            assert!(output.stdout.is_empty(), "{args:?} produced output");
            assert!(!stderr.contains("panicked at"), "{args:?}: {stderr}");
            assert!(
                !stderr.contains("could not be parsed"),
                "{args:?}: {stderr}"
            );
        }
    }

    #[apply(async_test)]
    async fn test_causal_addition_reports_values_and_input_ticks() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--runtime",
            "semi-sync",
            "--semantics",
            "causal",
        ])
        .await
        .expect("Failed to run CLI");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        let lines = stdout.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 3, "{stdout}");
        for (tick, expected) in [3, 7, 11].into_iter().enumerate() {
            let prefix = format!("z[{tick}] = ");
            let report: serde_json::Value = serde_json::from_str(
                lines[tick]
                    .strip_prefix(&prefix)
                    .expect("CLI variable/tick prefix"),
            )
            .unwrap();
            assert_eq!(
                report,
                serde_json::json!({
                    "value": expected,
                    "causality": {"alternatives": [{"causes": [
                        {"input": "x", "logical_tick": tick, "roles": []},
                        {"input": "y", "logical_tick": tick, "roles": []},
                    ]}]},
                })
            );
        }
    }

    #[apply(async_test)]
    async fn test_causal_counter_retains_causes_from_previous_ticks() {
        let output = run_cli(&[
            &fixture_path("counter.dsrv"),
            "--input-file",
            &fixture_path("counter.input"),
            "--output-stdout",
            "--runtime",
            "semi-sync",
            "--semantics",
            "causal",
        ])
        .await
        .expect("Failed to run CLI");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        let lines = stdout.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 6, "{stdout}");
        for (tick, line) in lines.into_iter().enumerate() {
            let report: serde_json::Value =
                serde_json::from_str(line.split_once(" = ").unwrap().1).unwrap();
            let causes = report["causality"]["alternatives"][0]["causes"]
                .as_array()
                .unwrap();
            assert_eq!(report["value"], [1, 2, 3, 4, 6, 9][tick], "{line}");
            let expected = (0..=tick)
                .map(|logical_tick| {
                    serde_json::json!({
                        "input": "x", "logical_tick": logical_tick, "roles": [],
                    })
                })
                .collect::<Vec<_>>();
            assert_eq!(*causes, expected, "{line}");
        }
    }

    #[apply(async_test)]
    async fn test_causal_stdout_suppresses_absent_values_without_renumbering_ticks() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("causal_missing.input"),
            "--output-stdout",
            "--runtime",
            "semi-sync",
            "--semantics",
            "causal",
        ])
        .await
        .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        let lines = stdout.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 2, "{stdout}");
        assert!(lines[0].starts_with("z[1] = "), "{stdout}");
        assert!(lines[1].starts_with("z[2] = "), "{stdout}");
        let report: serde_json::Value =
            serde_json::from_str(lines[1].split_once(" = ").unwrap().1).unwrap();
        assert_eq!(report["value"], 9);
        assert_eq!(
            report["causality"]["alternatives"][0]["causes"],
            serde_json::json!([
                {"input": "x", "logical_tick": 2, "roles": []},
                {"input": "y", "logical_tick": 1, "roles": []},
                {"input": "y", "logical_tick": 2, "roles": []},
            ])
        );
    }

    #[apply(async_test)]
    async fn test_invalid_typed_models_fail_without_panicking() {
        for semantics in ["typed-untimed", "untimed", "gradual-typed-untimed"] {
            let output = run_cli(&[
                &fixture_path("invalid_typed_model.dsrv"),
                "--input-file",
                &fixture_path("debug_simple.input"),
                "--output-stdout",
                "--semantics",
                semantics,
            ])
            .await
            .expect("Failed to run CLI");

            assert!(
                !output.status.success(),
                "invalid {semantics} model unexpectedly succeeded"
            );
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                !stderr.contains("TypeError(") && stderr.contains("invalid_typed_model.dsrv:"),
                "a type error should be shown with its line and column: {stderr}"
            );
            assert!(
                stderr.contains("type check"),
                "expected a type-checking error for {semantics}: {stderr}"
            );
            assert!(
                !stderr.contains("panicked at"),
                "invalid {semantics} model panicked: {stderr}"
            );
        }
    }

    #[apply(async_test)]
    async fn test_untimed_choices_and_legacy_alias_run_inferred_outputs() {
        for runtime in ["async", "semi-sync", "dataflow"] {
            for semantics in [
                None,
                Some("untimed"),
                Some("typed-untimed"),
                Some("gradual-typed-untimed"),
            ] {
                let model = fixture_path("simple_add_inferred.dsrv");
                let input = fixture_path("simple_add_typed.input");
                let mut args = vec![
                    model.as_str(),
                    "--input-file",
                    input.as_str(),
                    "--output-stdout",
                    "--runtime",
                    runtime,
                ];
                if let Some(semantics) = semantics {
                    args.extend(["--semantics", semantics]);
                }
                let output = run_cli(&args).await.unwrap();
                assert!(
                    output.status.success(),
                    "{args:?}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                assert_eq!(
                    String::from_utf8(output.stdout).unwrap(),
                    "z[0] = 3\nz[1] = 7\nz[2] = 11\n",
                    "{args:?}"
                );
            }
        }
    }

    #[apply(async_test)]
    async fn every_checked_semantics_requires_input_annotations() {
        let path = std::env::temp_dir().join(format!("tc-bare-input-{}.dsrv", std::process::id()));
        std::fs::write(&path, "in x\nin y: Int\nout z = x + y").unwrap();
        for semantics in ["untimed", "typed-untimed", "gradual-typed-untimed"] {
            let output = run_cli(&[
                path.to_str().unwrap(),
                "--input-file",
                &fixture_path("simple_add_typed.input"),
                "--semantics",
                semantics,
            ])
            .await
            .unwrap();
            assert!(
                !output.status.success(),
                "{semantics} accepted a bare input"
            );
            assert!(output.stdout.is_empty());
            let error = String::from_utf8_lossy(&output.stderr);
            assert!(
                error.contains("annotation") && error.contains("x"),
                "{error}"
            );
        }
        std::fs::remove_file(path).unwrap();
    }

    #[apply(async_test)]
    async fn a_captured_nominal_argument_is_evaluated_once_per_call() {
        for runtime in ["async", "semi-sync"] {
            let output = run_cli_with_rust_log(
                &[
                    &fixture_path("nominal_argument_demand.dsrv"),
                    "--input-file",
                    &fixture_path("debug_simple.input"),
                    "--output-stdout",
                    "--runtime",
                    runtime,
                ],
                "trustworthiness_checker::semantics::untimed_dsrv::dynamic=debug",
            )
            .await
            .expect("the checker runs");
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "{runtime}: {stderr}");
            let rows: Vec<_> = stdout
                .lines()
                .filter(|line| line.starts_with("z["))
                .collect();
            assert_eq!(rows, ["z[0] = 1", "z[1] = 3", "z[2] = 5"], "{runtime}");
            let installations = stdout.matches("Runtime expression accepted").count()
                + stderr.matches("Runtime expression accepted").count();
            assert_eq!(
                installations, 1,
                "{runtime} installed the runtime text twice"
            );
        }
    }

    #[apply(async_test)]
    async fn semantic_warning_uses_dedicated_stderr_not_logging_or_monitor_output() {
        let log_path = std::env::temp_dir().join(format!(
            "trustworthiness-checker-warning-{}.log",
            std::process::id()
        ));
        let log_path_text = log_path.to_string_lossy().into_owned();
        let model = fixture_path("redundant_cast.dsrv");
        let output = run_cli_with_rust_log(
            &[
                &model,
                "--input-file",
                &fixture_path("debug_simple.input"),
                "--output-stdout",
                "--log-file",
                &log_path_text,
            ],
            "off",
        )
        .await
        .expect("CLI should run");

        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        let diagnostic = "warning[dsrv.redundant-cast]: cast from Int to Int is redundant";
        assert_eq!(stderr.matches(diagnostic).count(), 1, "{stderr}");
        assert!(
            stderr.contains("redundant_cast.dsrv:3:5 (bytes 25..33)"),
            "{stderr}"
        );
        assert!(!stdout.contains("warning["), "{stdout}");
        assert!(stdout.contains("y"), "monitor output was absent: {stdout}");
        let log = std::fs::read_to_string(&log_path).unwrap_or_default();
        assert!(!log.contains("dsrv.redundant-cast"), "{log}");
        let _ = std::fs::remove_file(log_path);
    }

    #[apply(async_test)]
    async fn semantic_warning_is_presented_once_alongside_a_semantic_error() {
        let output = run_cli_with_rust_log(
            &[
                &fixture_path("redundant_cast_with_error.dsrv"),
                "--input-file",
                &fixture_path("debug_simple.input"),
                "--output-stdout",
                "--semantics",
                "typed-untimed",
            ],
            "off",
        )
        .await
        .expect("CLI should run");

        assert!(!output.status.success());
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            stderr.matches("warning[dsrv.redundant-cast]").count(),
            1,
            "{stderr}"
        );
        assert!(
            stderr.contains("cast from Int to Int is redundant"),
            "{stderr}"
        );
        assert!(stderr.contains("type check"), "{stderr}");
        assert!(stdout.is_empty(), "{stdout}");
    }

    #[apply(async_test)]
    async fn test_file_input_is_rejected_cleanly_for_reconfiguration() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--runtime",
            "reconf-semi-sync",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            !output.status.success(),
            "CLI should reject file input for a reconfigurable runtime"
        );

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("--input-file cannot be used with --runtime reconf-semi-sync"),
            "Expected an incompatible input error, got: {stderr}"
        );
        assert!(
            !stderr.contains("panicked at"),
            "Incompatible input should return an error rather than panic: {stderr}"
        );
    }

    /// Test error handling for malformed input
    #[apply(async_test)]
    async fn test_malformed_input() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("malformed.input"),
            "--output-stdout",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            !output.status.success(),
            "CLI should have failed with malformed input"
        );

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("parse") || stderr.contains("invalid") || stderr.contains("error"),
            "Expected error message not found in: {}",
            stderr
        );
    }

    /// Test CLI with different language modes
    #[apply(async_test)]
    async fn test_dsrv_language() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--language",
            "dsrv",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("3"),
            "Expected output '3' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("7"),
            "Expected output '7' not found in: {}",
            stdout
        );
    }

    /// Test MSTLO CLI with shared semantics and MSTLO synchronization options
    #[apply(async_test)]
    async fn test_mstlo_language_with_delayed_qualitative_semantics() {
        let output = run_cli(&[
            &fixture_path("simple_stl.mstlo"),
            "--input-file",
            &fixture_path("simple_stl.input"),
            "--output-stdout",
            "--language",
            "mstlo",
            "--semantics",
            "delayed-qualitative",
            "--execution-policy",
            "synchronous",
            "--mstlo-synchronization",
            "none",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("always_x[0]") && stdout.contains("\"value\":true"),
            "Expected delayed qualitative MSTLO output not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("combo[3]") && stdout.contains("\"value\":true"),
            "Expected combo MSTLO output not found in: {}",
            stdout
        );
    }

    /// Test MSTLO CLI variable bindings and algorithm option
    #[apply(async_test)]
    async fn test_mstlo_language_with_vars_and_algorithm() {
        let unique = format!(
            "{}_{}",
            std::process::id(),
            std::thread::current().name().unwrap_or("mstlo")
        );
        let spec_path = format!("/tmp/tc_{unique}.mstlo");
        let input_path = format!("/tmp/tc_{unique}.input");
        std::fs::write(&spec_path, "thresholded: x > $threshold\n")
            .expect("failed to write MSTLO test spec");
        std::fs::write(
            &input_path,
            "0: x = {\"time\": 0, \"value\": 7.0}\n1: x = {\"time\": 1000, \"value\": 4.0}\n",
        )
        .expect("failed to write MSTLO test input");

        let output = run_cli(&[
            &spec_path,
            "--input-file",
            &input_path,
            "--output-stdout",
            "--language",
            "mstlo",
            "--mstlo-vars",
            "threshold=5.0",
            "--mstlo-algorithm",
            "incremental",
        ])
        .await
        .expect("Failed to run CLI");

        let _ = std::fs::remove_file(&spec_path);
        let _ = std::fs::remove_file(&input_path);

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("thresholded[0]") && stdout.contains("\"value\":2"),
            "Expected positive threshold robustness not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("thresholded[1]") && stdout.contains("\"value\":-1"),
            "Expected negative threshold robustness not found in: {}",
            stdout
        );
    }

    /// Test CLI with centralised distribution mode (default)
    #[apply(async_test)]
    async fn test_centralised_mode() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--centralised",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("3"),
            "Expected output '3' not found in: {}",
            stdout
        );
        assert!(
            stdout.contains("7"),
            "Expected output '7' not found in: {}",
            stdout
        );
    }

    /// Test CLI with empty input file
    #[ignore] // TODO: TWright: fix this test
    #[apply(async_test)]
    async fn test_empty_input(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("empty.input"),
            "--output-stdout",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.is_empty(), "Expected empty stdout found: {}", stdout);
    }

    /// Test CLI with single timestep input
    #[apply(async_test)]
    async fn test_single_timestep(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("single_timestep.input"),
            "--output-stdout",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("100"),
            "Expected output '100' (42+58) not found in: {}",
            stdout
        );
    }

    /// Test that CLI produces help output
    #[apply(async_test)]
    async fn test_help_output(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&["--help"]).await.expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI help command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("Usage:"),
            "Expected 'Usage:' in help output: {}",
            stdout
        );
        assert!(
            stdout.contains("input-file"),
            "Expected 'input-file' in help output: {}",
            stdout
        );
        assert!(
            stdout.contains("output-stdout"),
            "Expected 'output-stdout' in help output: {}",
            stdout
        );
    }

    /// Test CLI with missing required arguments
    #[apply(async_test)]
    async fn test_missing_required_args() {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"), // Missing input mode
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            !output.status.success(),
            "CLI should have failed with missing required args"
        );

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("required") || stderr.contains("error"),
            "Expected error message about missing args not found in: {}",
            stderr
        );
    }

    /// Integration test to ensure binary is built before running tests
    #[test]
    fn test_binary_exists() {
        let binary_path = get_binary_path();
        assert!(
            Path::new(&binary_path).exists(),
            "Binary not found at {}. Please run 'cargo build' first",
            binary_path
        );
    }

    #[apply(async_test)]
    async fn test_distribution_graph_with_local_node(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_distributable.dsrv"),
            "--input-file",
            &fixture_path("simple_add.input"),
            "--output-stdout",
            "--distribution-graph",
            &fixture_path("simple_add_distribution_graph.json5"),
            "--local-node",
            "A",
        ])
        .await
        .expect("Failed to run CLI");

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("w[0] = 3"));
        assert!(stdout.contains("w[1] = 7"));
        assert!(!stdout.contains("v[0] ="));
        assert!(!stdout.contains("v[1] ="));

        // Should succeed with proper arguments
        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_distribution_graph_missing_local_node(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--distribution-graph",
            &fixture_path("simple_add_distribution_graph.json"),
        ])
        .await
        .expect("Failed to run CLI");

        // Should fail because --distribution-graph requires --local-node
        assert!(
            !output.status.success(),
            "CLI command should have failed due to missing --local-node"
        );
    }

    #[apply(async_test)]
    async fn test_local_topics_trivial(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add.input"),
            "--output-stdout",
            "--local-topics",
            "z",
        ])
        .await
        .expect("Failed to run CLI");

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("z[0] = 3"));
        assert!(stdout.contains("z[1] = 7"));

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_local_topics_nontrivial(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_distributable.dsrv"),
            "--input-file",
            &fixture_path("simple_add.input"),
            "--output-stdout",
            "--local-topics",
            "w",
        ])
        .await
        .expect("Failed to run CLI");

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("w[0] = 3"));
        assert!(stdout.contains("w[1] = 7"));
        assert!(!stdout.contains("v[0] ="));
        assert!(!stdout.contains("v[1] ="));

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_mqtt_centralised_distributed_mode(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--mqtt-centralised-distributed",
            "node1",
            "node2",
            "node3",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_mqtt_randomized_distributed_mode(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--mqtt-randomized-distributed",
            "node1",
            "node2",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_mqtt_static_optimized_with_constraints(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--mqtt-static-optimized",
            "node1",
            "node2",
            "--distribution-constraints",
            "constraint1",
            "constraint2",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_mqtt_static_optimized_missing_constraints(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--mqtt-static-optimized",
            "node1",
            "node2",
        ])
        .await
        .expect("Failed to run CLI");

        // Should fail because --mqtt-static-optimized requires --distribution-constraints
        assert!(
            !output.status.success(),
            "CLI command should have failed due to missing --distribution-constraints"
        );
    }

    #[apply(async_test)]
    async fn test_mqtt_dynamic_optimized_with_constraints(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--mqtt-dynamic-optimized",
            "node1",
            "node2",
            "--distribution-constraints",
            "constraint1",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_mqtt_dynamic_optimized_missing_constraints(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--mqtt-dynamic-optimized",
            "node1",
        ])
        .await
        .expect("Failed to run CLI");

        // Should fail because --mqtt-dynamic-optimized requires --distribution-constraints
        assert!(
            !output.status.success(),
            "CLI command should have failed due to missing --distribution-constraints"
        );
    }

    #[apply(async_test)]
    async fn test_distributed_work_with_local_node(_executor: Rc<LocalExecutor>) {
        // Use streaming version since --distributed-work waits indefinitely for work assignment
        let (_stdout, stderr, exit_status) = run_cli_streaming(
            &[
                &fixture_path("simple_add_typed.dsrv"),
                "--input-file",
                &fixture_path("simple_add_typed.input"),
                "--output-stdout",
                "--distributed-work",
                "--local-node",
                "worker1",
            ],
            Duration::from_secs(2),
        )
        .await
        .expect("Failed to run CLI streaming");

        // Process should start successfully (no immediate error)
        // It will be terminated by timeout since it waits for work assignment
        if let Some(status) = exit_status {
            // If process exited naturally, it should not be due to argument parsing errors
            if !status.success() {
                // Check if it's not an argument parsing error
                assert!(
                    !stderr.contains("error:")
                        || !stderr.contains("required")
                        || !stderr.contains("argument"),
                    "CLI argument parsing failed: {}",
                    stderr
                );
            }
        }
        // If no exit status, the process was terminated due to timeout (expected behaviour)
    }

    #[apply(async_test)]
    async fn test_distributed_work_missing_local_node(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--distributed-work",
        ])
        .await
        .expect("Failed to run CLI");

        // Should fail because --distributed-work requires --local-node
        assert!(
            !output.status.success(),
            "CLI command should have failed due to missing --local-node"
        );
    }

    #[apply(async_test)]
    async fn test_scheduling_mode_mock(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--scheduling-mode",
            "mock",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_scheduling_mode_ros_with_defaults(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--scheduling-mode",
            "ros",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_scheduling_mode_ros_with_explicit_scheduler_args(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--scheduling-mode",
            "ros",
            "--scheduler-ros-node-name",
            "custom_scheduler_node",
            "--scheduler-reconf-topic",
            "custom_reconfig_topic",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_scheduler_reconf_topic_requires_scheduler_ros_node_name(
        _executor: Rc<LocalExecutor>,
    ) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--scheduling-mode",
            "mock",
            "--scheduler-reconf-topic",
            "custom_reconfig_topic",
        ])
        .await
        .expect("Failed to run CLI");

        // Should fail because --scheduler-reconf-topic requires --scheduler-ros-node-name
        assert!(
            !output.status.success(),
            "CLI command should have failed because --scheduler-reconf-topic requires --scheduler-ros-node-name"
        );
    }

    #[apply(async_test)]
    async fn test_scheduling_mode_invalid(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--scheduling-mode",
            "invalid",
        ])
        .await
        .expect("Failed to run CLI");

        // Should fail due to invalid scheduling mode
        assert!(
            !output.status.success(),
            "CLI command should have failed due to invalid scheduling mode"
        );
    }

    #[apply(async_test)]
    async fn test_distribution_constraints_standalone(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--distribution-constraints",
            "memory<1GB",
            "cpu<50%",
            "network<10Mbps",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_mqtt_port_configuration(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--mqtt-port",
            "1884",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_redis_port_configuration(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--redis-port",
            "6380",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_multiple_distribution_modes_conflict(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--mqtt-centralised-distributed",
            "node1",
            "--mqtt-randomized-distributed",
            "node2",
        ])
        .await
        .expect("Failed to run CLI");

        // Should fail because multiple distribution modes are conflicting
        assert!(
            !output.status.success(),
            "CLI command should have failed due to conflicting distribution modes"
        );
    }

    #[apply(async_test)]
    async fn test_default_centralised_mode(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            // No distribution mode specified - should default to centralised
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("3"),
            "Expected output '3' not found in: {}",
            stdout
        );
    }

    #[apply(async_test)]
    async fn test_explicit_centralised_mode(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--centralised",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("7"),
            "Expected output '7' not found in: {}",
            stdout
        );
    }

    #[apply(async_test)]
    async fn test_async_runtime_with_distribution(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_distributable.dsrv"),
            "--input-file",
            &fixture_path("simple_add.input"),
            "--output-stdout",
            "--runtime",
            "async",
            "--distribution-graph",
            &fixture_path("simple_add_distribution_graph.json"),
            "--local-node",
            "A",
        ])
        .await
        .expect("Failed to run CLI");

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("w[0] = 3"));
        assert!(stdout.contains("w[1] = 7"));
        assert!(!stdout.contains("v[0] ="));
        assert!(!stdout.contains("v[1] ="));

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_dataflow_runtime_default_with_mqtt_distributed(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--mqtt-centralised-distributed",
            "node1",
            "node2",
            // No --runtime specified, so this exercises the dataflow default.
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[apply(async_test)]
    async fn test_runtime_async(_executor: Rc<LocalExecutor>) {
        let output = run_cli(&[
            &fixture_path("simple_add_typed.dsrv"),
            "--input-file",
            &fixture_path("simple_add_typed.input"),
            "--output-stdout",
            "--runtime",
            "async",
        ])
        .await
        .expect("Failed to run CLI");

        assert!(
            output.status.success(),
            "CLI command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("3"),
            "Expected output '3' not found in: {}",
            stdout
        );
    }

    #[cfg(feature = "testcontainers")]
    mod testcontainers {

        use async_compat::Compat as TokioCompat;
        use async_unsync::oneshot;
        use futures::{StreamExt, stream};
        use std::os::unix::process::ExitStatusExt;
        use tc_testutils::{
            mqtt::{dummy_stream_mqtt_publisher, get_mqtt_outputs, start_mqtt},
            redis::{dummy_redis_receiver, dummy_redis_stream_sender, start_redis},
            streams::{TickSender, with_timeout, with_timeout_res},
        };
        use trustworthiness_checker::Value;
        use trustworthiness_checker::ValueMap;
        use trustworthiness_checker::core::{MQTT_HOSTNAME, REDIS_HOSTNAME};
        use trustworthiness_checker::io::mqtt::{self, MqttMessage};

        use super::*;

        #[apply(async_test)]
        async fn test_causal_file_input_mqtt_output() {
            let broker = start_mqtt().await;
            let port = TokioCompat::new(broker.get_host_port_ipv4(1883))
                .await
                .unwrap();
            let (subscriber, mut messages) =
                mqtt::connect_and_receive(&format!("tcp://localhost:{port}"))
                    .await
                    .unwrap();
            subscriber.subscribe(&"z".to_owned(), 1).await.unwrap();
            let output = run_cli(&[
                &fixture_path("simple_add_typed.dsrv"),
                "--input-file",
                &fixture_path("simple_add_typed.input"),
                "--runtime",
                "semi-sync",
                "--semantics",
                "causal",
                "--mqtt-output",
                "--mqtt-port",
                &port.to_string(),
            ])
            .await
            .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(output.stdout.is_empty());
            for (tick, expected) in [3, 7, 11].into_iter().enumerate() {
                let message = with_timeout(messages.next(), 5, "causal MQTT output")
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                let envelope: serde_json::Value = serde_json::from_str(&message.payload).unwrap();
                assert_eq!(envelope.as_object().unwrap().len(), 1);
                let report = &envelope["value"];
                assert_eq!(
                    *report,
                    serde_json::json!({
                        "value": expected,
                        "causality": {"alternatives": [{"causes": [
                            {"input": "x", "logical_tick": tick, "roles": []},
                            {"input": "y", "logical_tick": tick, "roles": []},
                        ]}]},
                    })
                );
            }
            subscriber.disconnect().await.unwrap();
        }

        #[apply(async_test)]
        async fn test_causal_file_input_redis_output() {
            let server = start_redis().await;
            let port = TokioCompat::new(server.get_host_port_ipv4(6379))
                .await
                .unwrap();
            let client = redis::Client::open(format!("redis://localhost:{port}")).unwrap();
            let mut subscriber = client.get_async_pubsub().await.unwrap();
            subscriber.subscribe("z").await.unwrap();
            let output = run_cli(&[
                &fixture_path("simple_add_typed.dsrv"),
                "--input-file",
                &fixture_path("simple_add_typed.input"),
                "--runtime",
                "semi-sync",
                "--semantics",
                "causal",
                "--redis-output",
                "--redis-port",
                &port.to_string(),
            ])
            .await
            .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(output.stdout.is_empty());
            let mut messages = subscriber.on_message();
            for (tick, expected) in [3, 7, 11].into_iter().enumerate() {
                let message = with_timeout(messages.next(), 5, "causal Redis output")
                    .await
                    .unwrap()
                    .unwrap();
                let payload: String = message.get_payload().unwrap();
                let report: serde_json::Value = serde_json::from_str(&payload).unwrap();
                assert_eq!(
                    report,
                    serde_json::json!({
                        "value": expected,
                        "causality": {"alternatives": [{"causes": [
                            {"input": "x", "logical_tick": tick, "roles": []},
                            {"input": "y", "logical_tick": tick, "roles": []},
                        ]}]},
                    })
                );
            }
        }

        fn generate_mqtt_test_publisher_tasks(
            executor: Rc<LocalExecutor>,
            xs: Vec<Value>,
            ys: Vec<Value>,
            mqtt_port: u16,
        ) -> (
            (TickSender, smol::Task<anyhow::Result<()>>),
            (TickSender, smol::Task<anyhow::Result<()>>),
        ) {
            let (x_tick, x_pub_stream) =
                tc_testutils::streams::tick_stream(stream::iter(xs.clone()).boxed_local());
            let (y_tick, y_pub_stream) =
                tc_testutils::streams::tick_stream(stream::iter(ys.clone()).boxed_local());

            let x_publisher_task = executor.spawn(with_timeout_res(
                dummy_stream_mqtt_publisher(
                    "x_publisher".to_string(),
                    "x".to_string(),
                    x_pub_stream,
                    xs.len(),
                    mqtt_port,
                ),
                10,
                "x_publisher_task",
            ));

            let y_publisher_task = executor.spawn(with_timeout_res(
                dummy_stream_mqtt_publisher(
                    "y_publisher".to_string(),
                    "y".to_string(),
                    y_pub_stream,
                    ys.len(),
                    mqtt_port,
                ),
                10,
                "y_publisher_task",
            ));

            ((x_tick, x_publisher_task), (y_tick, y_publisher_task))
        }

        fn generate_redis_test_publisher_tasks(
            executor: Rc<LocalExecutor>,
            redis_port: u16,
            xs: Vec<Value>,
            ys: Vec<Value>,
        ) -> (
            (TickSender, smol::Task<anyhow::Result<()>>),
            (TickSender, smol::Task<anyhow::Result<()>>),
        ) {
            let (x_tick, x_pub_stream) =
                tc_testutils::streams::tick_stream(stream::iter(xs).boxed_local());
            let (y_tick, y_pub_stream) =
                tc_testutils::streams::tick_stream(stream::iter(ys).boxed_local());

            let x_publisher_task = executor.spawn(with_timeout_res(
                dummy_redis_stream_sender(
                    REDIS_HOSTNAME,
                    Some(redis_port),
                    "x".to_string(),
                    x_pub_stream,
                ),
                10,
                "x_publisher_task",
            ));

            let y_publisher_task = executor.spawn(with_timeout_res(
                dummy_redis_stream_sender(
                    REDIS_HOSTNAME,
                    Some(redis_port),
                    "y".to_string(),
                    y_pub_stream,
                ),
                10,
                "y_publisher_task",
            ));

            ((x_tick, x_publisher_task), (y_tick, y_publisher_task))
        }

        /// Test MQTT connection on the cli
        #[cfg(feature = "testcontainers")]
        #[apply(async_test)]
        async fn test_add_monitor_mqtt_input_cli(executor: Rc<LocalExecutor>) {
            let xs = vec![Value::Int(1), Value::Int(2)];
            let ys = vec![Value::Int(3), Value::Int(4)];

            let mqtt_server = start_mqtt().await;
            let mqtt_port = TokioCompat::new(mqtt_server.get_host_port_ipv4(1883))
                .await
                .expect("Failed to get host port for MQTT server");
            let cli_timeout = Duration::from_secs(3);

            // Start CLI process with streaming output capture
            let args = vec![
                fixture_path("simple_add_typed.dsrv"),
                "--mqtt-input".to_string(),
                "--mqtt-port".to_string(),
                format!("{}", mqtt_port),
                "--execution-policy".to_string(),
                "synchronous".to_string(),
                "--output-stdout".to_string(),
            ];
            let cli_task = executor.spawn(async move {
                let args_refs: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
                run_cli_streaming(&args_refs, cli_timeout).await
            });

            // Wait for CLI to start and subscribe to MQTT topics
            Timer::after(Duration::from_millis(1000)).await;

            let mut x_sub = with_timeout(
                get_mqtt_outputs("x".to_string(), "x_cli_subscriber".to_string(), mqtt_port),
                5,
                "x_cli_subscriber",
            )
            .await
            .expect("Failed to subscribe to x topic");
            let mut y_sub = with_timeout(
                get_mqtt_outputs("y".to_string(), "y_cli_subscriber".to_string(), mqtt_port),
                5,
                "y_cli_subscriber",
            )
            .await
            .expect("Failed to subscribe to y topic");

            let ((mut x_tick, x_publisher_task), (mut y_tick, y_publisher_task)) =
                generate_mqtt_test_publisher_tasks(
                    executor.clone(),
                    xs.clone(),
                    ys.clone(),
                    mqtt_port,
                );

            let mut x_iter = xs.into_iter();
            let mut y_iter = ys.into_iter();

            for (x_expected, y_expected) in x_iter.by_ref().zip(y_iter.by_ref()) {
                with_timeout_res(x_tick.send(()), 3, "x_tick.send")
                    .await
                    .expect("Failed to send x tick");
                let x_received = with_timeout(x_sub.next(), 5, "x_sub.next()")
                    .await
                    .expect("Failed to receive x publication");
                assert_eq!(x_received, Some(x_expected));

                with_timeout_res(y_tick.send(()), 3, "y_tick.send")
                    .await
                    .expect("Failed to send y tick");
                let y_received = with_timeout(y_sub.next(), 5, "y_sub.next()")
                    .await
                    .expect("Failed to receive y publication");
                assert_eq!(y_received, Some(y_expected));
            }

            // Final ticks let the controlled streams observe EOF so the publisher tasks can finish.
            with_timeout_res(x_tick.send(()), 3, "x_tick.send")
                .await
                .expect("Failed to send final x tick");
            with_timeout_res(y_tick.send(()), 3, "y_tick.send")
                .await
                .expect("Failed to send final y tick");

            x_publisher_task.await.expect("Failed to run x_publisher");
            y_publisher_task.await.expect("Failed to run y_publisher");

            // Wait for CLI to capture output or timeout
            let (stdout, stderr, exit_status) =
                cli_task.await.expect("Failed to run CLI streaming");

            if let Some(status) = exit_status {
                if !(status.success() || status.signal().is_some()) {
                    panic!(
                        "CLI failed with exit status: {:?}, stderr: '{}'",
                        status, stderr
                    );
                }
            }

            // Expected output: z = 4, 6 (from adding x + y for each timestep)
            assert!(
                stdout.lines().any(|line| line.ends_with(" = 4")),
                "Expected MQTT-derived output value 4 not found in: '{}'",
                stdout
            );
            assert!(
                stdout.lines().any(|line| line.ends_with(" = 6")),
                "Expected MQTT-derived output value 6 not found in: '{}'",
                stdout
            );
        }

        /// Test Redis connection on the cli
        #[cfg(feature = "testcontainers")]
        #[apply(async_test)]
        async fn test_add_monitor_redis_input_cli(executor: Rc<LocalExecutor>) {
            let xs = vec![Value::Int(1), Value::Int(2)];
            let ys = vec![Value::Int(3), Value::Int(4)];

            let redis_server = start_redis().await;
            let redis_port = TokioCompat::new(redis_server.get_host_port_ipv4(6379))
                .await
                .expect("Failed to get host port for Redis server");
            let cli_timeout = Duration::from_secs(3);

            // Start CLI process with streaming output capture
            let args = vec![
                fixture_path("simple_add_typed.dsrv"),
                "--redis-input".to_string(),
                "--redis-port".to_string(),
                format!("{}", redis_port),
                "--execution-policy".to_string(),
                "synchronous".to_string(),
                "--output-stdout".to_string(),
            ];
            let cli_task = executor.spawn(async move {
                let args_refs: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
                run_cli_streaming(&args_refs, cli_timeout).await
            });

            let ready_channel = oneshot::channel();
            let (ready_tx, ready_rx) = ready_channel.into_split();

            let receiver_outputs = dummy_redis_receiver(
                executor.clone(),
                REDIS_HOSTNAME,
                Some(redis_port),
                vec!["x".to_string(), "y".to_string()],
                ready_tx,
            )
            .await
            .expect("Failed to create Redis receiver");

            ready_rx
                .await
                .expect("Redis receiver should signal readiness");

            // Give the CLI time to subscribe before releasing the controlled publishers.
            Timer::after(Duration::from_millis(1000)).await;

            let mut receiver_outputs = receiver_outputs.into_iter();
            let mut x_sub = receiver_outputs
                .next()
                .expect("Missing x Redis receiver stream");
            let mut y_sub = receiver_outputs
                .next()
                .expect("Missing y Redis receiver stream");

            let ((mut x_tick, x_publisher_task), (mut y_tick, y_publisher_task)) =
                generate_redis_test_publisher_tasks(
                    executor.clone(),
                    redis_port,
                    xs.clone(),
                    ys.clone(),
                );

            let mut x_iter = xs.into_iter();
            let mut y_iter = ys.into_iter();

            for (x_expected, y_expected) in x_iter.by_ref().zip(y_iter.by_ref()) {
                with_timeout_res(x_tick.send(()), 3, "x_tick.send")
                    .await
                    .expect("Failed to send x tick");
                let x_received = with_timeout(x_sub.next(), 5, "x_sub.next()")
                    .await
                    .expect("Failed to receive x publication");
                assert_eq!(x_received, Some(x_expected));

                with_timeout_res(y_tick.send(()), 3, "y_tick.send")
                    .await
                    .expect("Failed to send y tick");
                let y_received = with_timeout(y_sub.next(), 5, "y_sub.next()")
                    .await
                    .expect("Failed to receive y publication");
                assert_eq!(y_received, Some(y_expected));
            }

            with_timeout_res(x_tick.send(()), 3, "x_tick.send")
                .await
                .expect("Failed to send final x tick");
            with_timeout_res(y_tick.send(()), 3, "y_tick.send")
                .await
                .expect("Failed to send final y tick");

            // Wait for publishers to complete
            x_publisher_task.await.expect("Failed to run x_publisher");
            y_publisher_task.await.expect("Failed to run y_publisher");

            // Wait for CLI to capture output or timeout
            let (stdout, stderr, exit_status) =
                cli_task.await.expect("Failed to run CLI streaming");

            if let Some(status) = exit_status {
                if !(status.success() || status.signal().is_some()) {
                    panic!(
                        "CLI failed with exit status: {:?}, stderr: '{}'",
                        status, stderr
                    );
                }
            }

            // Expected output: z = 4, 6 (from adding x + y for each timestep)
            assert!(
                stdout.lines().any(|line| line.ends_with(" = 4")),
                "Expected Redis-derived output value 4 not found in: '{}'",
                stdout
            );
            assert!(
                stdout.lines().any(|line| line.ends_with(" = 6")),
                "Expected Redis-derived output value 6 not found in: '{}'",
                stdout
            );
        }

        /// Test file input with MQTT output
        #[cfg(feature = "testcontainers")]
        #[apply(async_test)]
        async fn test_file_input_redis_output(executor: Rc<LocalExecutor>) {
            let redis_server = start_redis().await;
            let redis_port = TokioCompat::new(redis_server.get_host_port_ipv4(6379))
                .await
                .expect("Failed to get host port for Redis server");
            let cli_timeout = Duration::from_secs(5);

            // Set up Redis receiver to capture output
            let ready_channel = oneshot::channel();
            let (ready_tx, ready_rx) = ready_channel.into_split();

            let mut receiver_outputs = dummy_redis_receiver(
                executor.clone(),
                REDIS_HOSTNAME,
                Some(redis_port),
                vec!["z".to_string()], // The output variable from simple_add_typed.dsrv
                ready_tx,
            )
            .await
            .expect("Failed to create Redis receiver");

            // Wait for receiver to be ready
            ready_rx.await.unwrap();

            // Start CLI process with file input and Redis output
            let args = vec![
                fixture_path("simple_add_typed.dsrv"),
                "--input-file".to_string(),
                fixture_path("simple_add_typed.input"),
                "--redis-output".to_string(),
                "--redis-port".to_string(),
                format!("{}", redis_port),
            ];

            let cli_task = executor.spawn(async move {
                let args_refs: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
                run_cli_streaming(&args_refs, cli_timeout).await
            });

            // Wait for CLI to process the file and output to Redis
            let (_stdout, stderr, exit_status) =
                cli_task.await.expect("Failed to run CLI streaming");

            // Check that CLI completed successfully
            if let Some(status) = exit_status {
                if !(status.success() || status.signal().is_some()) {
                    panic!(
                        "CLI failed with exit status: {:?}, stderr: '{}'",
                        status, stderr
                    );
                }
            }

            // Capture output from Redis
            if let Some(mut stream) = receiver_outputs.pop() {
                let mut results = Vec::new();

                // Collect messages with timeout
                for _ in 0..3 {
                    // Expect 3 timesteps from simple_add_typed.input
                    let timeout = Timer::after(Duration::from_millis(1000));
                    futures::select! {
                        value = stream.next().fuse() => {
                            if let Some(val) = value {
                                results.push(val);
                            } else {
                                break;
                            }
                        }
                        _ = futures::FutureExt::fuse(timeout) => {
                            break; // Timeout reached
                        }
                    }
                }

                // Verify the expected results: x + y for each timestep
                // simple_add_typed.input has: (1,2), (3,4), (5,6) -> expected z: 3, 7, 11
                assert_eq!(
                    results.len(),
                    3,
                    "Expected 3 output values, got {}",
                    results.len()
                );
                assert_eq!(results[0], Value::Int(3), "First result should be 3");
                assert_eq!(results[1], Value::Int(7), "Second result should be 7");
                assert_eq!(results[2], Value::Int(11), "Third result should be 11");
            } else {
                panic!("No Redis output stream found");
            }
        }

        /// Test file input with MQTT output
        #[cfg(feature = "testcontainers")]
        #[apply(async_test)]
        async fn test_file_input_mqtt_output(executor: Rc<LocalExecutor>) {
            let mqtt_server = start_mqtt().await;
            let mqtt_port = TokioCompat::new(mqtt_server.get_host_port_ipv4(1883))
                .await
                .expect("Failed to get host port for MQTT server");
            let cli_timeout = Duration::from_secs(5);

            let pub_client = mqtt::connect(&format!("tcp://{}:{}", MQTT_HOSTNAME, mqtt_port))
                .await
                .expect("failed to connect MQTT publisher");

            let (client, mut stream) =
                mqtt::connect_and_receive(&format!("tcp://{}:{}", MQTT_HOSTNAME, mqtt_port))
                    .await
                    .expect("failed to connect MQTT subscriber");
            client.subscribe(&"z".to_owned(), 1).await.unwrap();

            // Verify the subscriber by publishing and receiving a test message.
            let conn_test_topic = "z_connection_test".to_owned();
            client.subscribe(&conn_test_topic, 1).await.unwrap();

            let test_msg =
                MqttMessage::new(conn_test_topic.clone(), "test_connection".to_owned(), 1);
            pub_client.publish(test_msg).await.unwrap();
            pub_client
                .disconnect()
                .await
                .expect("failed to disconnect MQTT publisher");

            // Wait for the test message to confirm connection is working
            let timeout = Timer::after(Duration::from_millis(50));
            let mut connection_verified = false;

            let mut next_msg = stream.next().fuse();
            futures::select! {
                msg_opt = next_msg => {
                    if let Some(msg) = msg_opt {
                        let msg = msg.expect("MQTT subscriber stream failed");
                        if msg.topic == conn_test_topic {
                            connection_verified = true;
                        }
                    }
                }
                _ = futures::FutureExt::fuse(timeout) => {}
            }

            assert!(
                connection_verified,
                "MQTT connection verification failed - subscriber didn't receive test message"
            );

            // Start CLI process with file input and MQTT output
            let args = vec![
                fixture_path("simple_add_typed.dsrv"),
                "--input-file".to_string(),
                fixture_path("simple_add_typed.input"),
                "--mqtt-output".to_string(),
                "--mqtt-port".to_string(),
                format!("{}", mqtt_port),
            ];

            let cli_task = executor.spawn(async move {
                let args_refs: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
                run_cli_streaming(&args_refs, cli_timeout).await
            });

            // Wait for CLI to complete
            let (_stdout, stderr, exit_status) =
                cli_task.await.expect("Failed to run CLI streaming");

            // Check that CLI completed successfully
            if let Some(status) = exit_status {
                if !(status.success() || status.signal().is_some()) {
                    panic!(
                        "CLI failed with exit status: {:?}, stderr: '{}'",
                        status, stderr
                    );
                }
            }

            // Capture output from MQTT with timeout
            let mut results = Vec::new();
            let mut retry_count = 0;
            const MAX_RETRIES: usize = 3;

            // Collect all expected messages with retries if needed
            let mut collection_done = false;

            while !collection_done && retry_count < MAX_RETRIES {
                let timeout = Timer::after(Duration::from_secs(15));
                let mut next_msg = stream.next().fuse();
                futures::select! {
                    msg_opt = next_msg => {
                        if let Some(msg) = msg_opt {
                            let msg = msg.expect("MQTT subscriber stream failed");
                            if msg.topic == "z" {  // Only process messages from our expected topic
                                let payload = msg.payload;

                                // Try to deserialize the JSON
                                match serde_json::from_str::<Value>(&payload) {
                                    Ok(val) => {
                                        println!("Received MQTT message: {}", payload);
                                        results.push(val);

                                        // Check if we've received all expected messages
                                        if results.len() >= 3 {
                                            collection_done = true;
                                        }
                                    }
                                    Err(e) => {
                                        println!("Error parsing MQTT message: {}, payload: {}", e, payload);
                                        // Skip malformed messages
                                    }
                                }
                            }
                        } else {
                            println!("MQTT stream ended");
                            collection_done = true;
                        }
                    }
                    _ = futures::FutureExt::fuse(timeout) => {
                        println!("Timeout waiting for MQTT messages. Received {} so far", results.len());
                        retry_count += 1;
                    }
                }
            }

            // Verify the expected results: x + y for each timestep
            // simple_add_typed.input has: (1,2), (3,4), (5,6) -> expected z: 3, 7, 11
            assert_eq!(
                results.len(),
                3,
                "Expected 3 output values, got {}",
                results.len()
            );
            let wrap = |val: Value| Value::Map(ValueMap::from([("value".into(), val)]));
            assert_eq!(results[0], wrap(Value::Int(3)), "First result should be 3");
            assert_eq!(results[1], wrap(Value::Int(7)), "Second result should be 7");
            assert_eq!(
                results[2],
                wrap(Value::Int(11)),
                "Third result should be 11"
            );
        }

        /// Test file input with MQTT output using output topic file mapping
        #[cfg(feature = "testcontainers")]
        #[apply(async_test)]
        async fn test_file_input_mqtt_output_with_topic_file(executor: Rc<LocalExecutor>) {
            let mqtt_server = start_mqtt().await;
            let mqtt_port = TokioCompat::new(mqtt_server.get_host_port_ipv4(1883))
                .await
                .expect("Failed to get host port for MQTT server");
            let cli_timeout = Duration::from_secs(5);

            let mut z_sub = with_timeout(
                get_mqtt_outputs(
                    "z_mqtt_file".to_string(),
                    "z_mqtt_file_subscriber".to_string(),
                    mqtt_port,
                ),
                5,
                "z_mqtt_file_subscriber",
            )
            .await
            .expect("Failed to subscribe to z_mqtt_file topic");

            let args = vec![
                fixture_path("simple_add_typed.dsrv"),
                "--input-file".to_string(),
                fixture_path("simple_add_typed.input"),
                "--output-mqtt-file".to_string(),
                fixture_path("mqtt_output_topics.json"),
                "--mqtt-port".to_string(),
                format!("{}", mqtt_port),
            ];

            let cli_task = executor.spawn(async move {
                let args_refs: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
                run_cli_streaming(&args_refs, cli_timeout).await
            });

            let (_stdout, stderr, exit_status) =
                cli_task.await.expect("Failed to run CLI streaming");

            if let Some(status) = exit_status {
                if !(status.success() || status.signal().is_some()) {
                    panic!(
                        "CLI failed with exit status: {:?}, stderr: '{}'",
                        status, stderr
                    );
                }
            }

            let mut results = Vec::new();
            for _ in 0..3 {
                let val = with_timeout(z_sub.next(), 5, "z_mqtt_file_subscriber.next()")
                    .await
                    .expect("Failed to get mqtt output value")
                    .expect("MQTT subscriber ended unexpectedly");
                results.push(val);
            }

            assert_eq!(results.len(), 3);
            assert_eq!(results[0], Value::Int(3));
            assert_eq!(results[1], Value::Int(7));
            assert_eq!(results[2], Value::Int(11));
        }

        /// Test file input with Redis output using output topic file mapping
        #[cfg(feature = "testcontainers")]
        #[apply(async_test)]
        async fn test_file_input_redis_output_with_topic_file(executor: Rc<LocalExecutor>) {
            let redis_server = start_redis().await;
            let redis_port = TokioCompat::new(redis_server.get_host_port_ipv4(6379))
                .await
                .expect("Failed to get host port for Redis server");
            let cli_timeout = Duration::from_secs(5);

            let ready_channel = oneshot::channel();
            let (ready_tx, ready_rx) = ready_channel.into_split();

            let mut receiver_outputs = dummy_redis_receiver(
                executor.clone(),
                REDIS_HOSTNAME,
                Some(redis_port),
                vec!["z_redis_file".to_string()],
                ready_tx,
            )
            .await
            .expect("Failed to create Redis receiver");

            ready_rx.await.unwrap();

            let args = vec![
                fixture_path("simple_add_typed.dsrv"),
                "--input-file".to_string(),
                fixture_path("simple_add_typed.input"),
                "--output-redis-file".to_string(),
                fixture_path("redis_output_topics.json"),
                "--redis-port".to_string(),
                format!("{}", redis_port),
            ];

            let cli_task = executor.spawn(async move {
                let args_refs: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
                run_cli_streaming(&args_refs, cli_timeout).await
            });

            let (_stdout, stderr, exit_status) =
                cli_task.await.expect("Failed to run CLI streaming");

            if let Some(status) = exit_status {
                if !(status.success() || status.signal().is_some()) {
                    panic!(
                        "CLI failed with exit status: {:?}, stderr: '{}'",
                        status, stderr
                    );
                }
            }

            if let Some(mut stream) = receiver_outputs.pop() {
                let mut results = Vec::new();
                for _ in 0..3 {
                    let timeout = Timer::after(Duration::from_millis(1000));
                    futures::select! {
                        value = stream.next().fuse() => {
                            if let Some(val) = value {
                                results.push(val);
                            }
                        }
                        _ = futures::FutureExt::fuse(timeout) => {
                            break;
                        }
                    }
                }

                assert_eq!(results.len(), 3);
                assert_eq!(results[0], Value::Int(3));
                assert_eq!(results[1], Value::Int(7));
                assert_eq!(results[2], Value::Int(11));
            } else {
                panic!("No Redis output stream found");
            }
        }

        /// Test distributed work mode with MQTT input and local node
        #[cfg(feature = "testcontainers")]
        #[apply(async_test)]
        async fn test_distributed_work_mqtt_input() {
            let mqtt_server = start_mqtt().await;
            let mqtt_port = TokioCompat::new(mqtt_server.get_host_port_ipv4(1883))
                .await
                .expect("Failed to get host port for MQTT server");

            // Use streaming version since --distributed-work waits indefinitely for work assignment
            let (_stdout, stderr, exit_status) = run_cli_streaming(
                &[
                    &fixture_path("simple_add_typed.dsrv"),
                    "--local-topics",
                    "z",
                    "--mqtt-input",
                    "--mqtt-port",
                    &format!("{}", mqtt_port),
                ],
                Duration::from_secs(1),
            )
            .await
            .expect("Failed to run CLI streaming");

            // Process should start successfully (no immediate error)
            // It will be terminated by timeout since it waits for work assignment

            if let Some(status) = exit_status {
                assert!(
                    status.signal().is_some(),
                    "Command failed:\nexit_status = {}\nstderr = {}",
                    status,
                    stderr
                );
            }
            // If no exit status, the process was terminated due to timeout (expected behaviour)
        }
    }

    #[cfg(feature = "ros")]
    #[apply(async_test)]
    /// Check that we are able to launch a monitor using ROS topics for both
    /// input and output. This test justs checks that the monitor launches
    /// correctly, and does not check the outputs since ROS communication
    /// has proved
    async fn test_ros_input_ros_output(ex: Rc<LocalExecutor>) {
        let x_topic = format!("/{}", qualified_ros_name(test_ros_input_ros_output, "x"));
        let y_topic = format!("/{}", qualified_ros_name(test_ros_input_ros_output, "y"));
        let z_topic = format!("/{}", qualified_ros_name(test_ros_input_ros_output, "z"));

        let tmp_id = qualified_ros_name(
            test_ros_input_ros_output,
            std::process::id().to_string().as_str(),
        );
        let input_map = format!("/tmp/tc_ros_input_map_{tmp_id}.json");
        let output_map = format!("/tmp/tc_ros_output_map_{tmp_id}.json");

        let input_map_content = render_template(
            &fixture_path("simple_add_mapping.template.json"),
            &[("{{X_TOPIC}}", &x_topic), ("{{Y_TOPIC}}", &y_topic)],
        );
        let output_map_content = render_template(
            &fixture_path("simple_add_output_mapping.template.json"),
            &[("{{Z_TOPIC}}", &z_topic)],
        );

        fs::write(&input_map, input_map_content)
            .expect("Failed to write temporary ROS input mapping");
        fs::write(&output_map, output_map_content)
            .expect("Failed to write temporary ROS output mapping");

        // Start CLI concurrently so it can subscribe before we publish ROS inputs.
        let cli_timeout = Duration::from_secs(6);
        let args = vec![
            fixture_path("simple_add_typed.dsrv"),
            "--input-ros-file".to_string(),
            input_map.clone(),
            "--output-ros-file".to_string(),
            output_map.clone(),
        ];
        let cli_task = ex.spawn(async move {
            let args_refs: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
            run_cli_streaming(&args_refs, cli_timeout).await
        });

        let (_stdout, stderr, exit_status) = cli_task.await.expect("Failed to run CLI streaming");

        if let Some(status) = exit_status {
            assert!(
                status.signal().is_some(),
                "Command failed:\nexit_status = {}\nstderr = {}",
                status,
                stderr
            );
        }

        cleanup_file(&input_map);
        cleanup_file(&output_map);
    }

    #[apply(async_test)]
    async fn lifecycle_synchronous_cli_corpus_preserves_complete_serialized_rows() {
        let cases = [
            (
                "counter",
                &[
                    "z[0] = 1", "z[1] = 2", "z[2] = 3", "z[3] = 4", "z[4] = 6", "z[5] = 9",
                ][..],
            ),
            (
                "lifecycle_equal_time",
                &["seen[0] = 7", "ticks[0] = 1", "seen[1] = 7", "ticks[1] = 2"][..],
            ),
            (
                "lifecycle_lazy_recursive",
                &[
                    "past[0] = ⊥",
                    "sum[0] = 10",
                    "branch[0] = ⊥",
                    "past[1] = ⊥",
                    "sum[1] = 30",
                    "branch[1] = -1",
                    "past[2] = 10",
                    "sum[2] = 60",
                    "branch[2] = 20",
                    "past[3] = 20",
                    "sum[3] = 100",
                    "branch[3] = 20",
                ][..],
            ),
            ("lifecycle_dynamic", &["z[0] = 2", "z[1] = 9"][..]),
        ];

        for (stem, expected_lines) in cases {
            let model = fixture_path(&format!("{stem}.dsrv"));
            let input = fixture_path(&format!("{stem}.input"));
            let output = run_cli(&[
                &model,
                "--input-file",
                &input,
                "--output-stdout",
                "--runtime",
                "dataflow",
                "--execution-policy",
                "synchronous",
            ])
            .await
            .unwrap_or_else(|error| panic!("failed to run {stem} CLI case: {error}"));
            assert!(
                output.status.success(),
                "{stem} failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let actual = String::from_utf8_lossy(&output.stdout);
            let actual_lines = actual.lines().collect::<Vec<_>>();
            assert_eq!(actual_lines, expected_lines, "serialized rows for {stem}");
            assert!(
                output.stderr.is_empty(),
                "{stem} wrote unexpected stderr: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }

    #[apply(async_test)]
    async fn lifecycle_synchronous_cli_pending_eof_has_no_synthetic_row() {
        let output = run_cli(&[
            &fixture_path("lifecycle_defer_pending.dsrv"),
            "--input-file",
            &fixture_path("lifecycle_defer_pending.input"),
            "--output-stdout",
            "--runtime",
            "dataflow",
            "--execution-policy",
            "synchronous",
        ])
        .await
        .expect("pending CLI case should run");
        assert!(output.status.success());
        assert!(
            output.stdout.is_empty(),
            "NoVal is omitted by the existing serializer, but EOF must not add a row"
        );
        assert!(output.stderr.is_empty());
    }

    #[apply(async_test)]
    async fn lifecycle_synchronous_cli_failure_keeps_only_successful_prefix() {
        let output = run_cli(&[
            &fixture_path("lifecycle_failure.dsrv"),
            "--input-file",
            &fixture_path("lifecycle_failure.input"),
            "--output-stdout",
            "--runtime",
            "dataflow",
            "--execution-policy",
            "synchronous",
        ])
        .await
        .expect("failure CLI case should run");
        assert_cli_error_contains(&output, &["invalid dynamic expression", "`(`"]);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert_eq!(
            stdout.lines().collect::<Vec<_>>(),
            vec!["z[0] = 2", "z[1] = 9"]
        );
        assert!(
            !stdout.contains("[2]"),
            "failed and suffix ticks must be absent"
        );
    }
}
