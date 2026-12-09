//! Structural and lexical invariants checked independently of type inference.

use crate::DsrvSpecification;
use test_log::test;

#[test]
fn validation_respects_lambda_bindings() {
    let specification: DsrvSpecification = "out z: Int\nz = (\\x: Int -> x)(1)".parse().unwrap();

    specification
        .validate()
        .expect("lambda parameter should be in scope");
}
