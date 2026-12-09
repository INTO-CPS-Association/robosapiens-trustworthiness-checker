#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
TEST_WORK="$(mktemp -d "${TMPDIR:-/tmp}/tc-fmu-modules.XXXXXXXX")"
trap 'rm -rf "$TEST_WORK"' EXIT
export UV_PROJECT_ENVIRONMENT="$TEST_WORK/venv"
mkdir -p "$TEST_WORK/sources/model/local" "$TEST_WORK/sources/library"
cat > "$TEST_WORK/sources/model/spec.dsrv" <<'SPEC'
use experimental::{modules, constants}
mod local
mod local::nested
use local
use local::nested
use remote
use spec
// @fmi value-reference=7 start=1.5 unit=m/s
in velocity: Float
in emergency_stop: Bool
// @fmi value-reference=9
out verdict: Bool = (velocity <= local::limit + remote::offset || emergency_stop) && spec::enabled && local::nested::active
SPEC
cat > "$TEST_WORK/sources/model/local.dsrv" <<'SPEC'
use experimental::{constants}
const limit: Float = 4.0
SPEC
cat > "$TEST_WORK/sources/model/local/nested.dsrv" <<'SPEC'
use experimental::{constants}
const active: Bool = true
SPEC
cat > "$TEST_WORK/sources/model/dsrv.toml" <<'SPEC'
search = ["../library"]
SPEC
cat > "$TEST_WORK/sources/library/remote.dsrv" <<'SPEC'
use experimental::{constants}
const offset: Float = 1.0
SPEC
cat > "$TEST_WORK/sources/library/spec.dsrv" <<'SPEC'
use experimental::{constants}
const enabled: Bool = true
SPEC
printf '%s\n' 'this must not be packaged' > "$TEST_WORK/sources/library/unrelated.dsrv"
run_case() {
    local semantics="$1"
    TC_FMU_BUILD_DIR="$TEST_WORK/build" TC_FMU_DIST_DIR="$TEST_WORK/dist" \
        "$ROOT/integrations/fmu/scripts/build.sh" --spec-dir "$TEST_WORK/sources/model"
    rm -rf "$TEST_WORK/sources"
    env -u PYTHONPATH -u VIRTUAL_ENV \
        TC_CAUSAL_SEMANTICS="$semantics" \
        TC_FMU_MODULE_PATH="$TEST_WORK/dist/trustworthiness_checker.fmu" \
        uv run --project "$ROOT/integrations/python" --locked --group dev --group fmu-dev \
        pytest -v "$ROOT/integrations/fmu/tests/test_module_fmu.py"
}
export UV_CACHE_DIR="${UV_CACHE_DIR:-${TMPDIR:-/tmp}/trustworthiness-checker-uv-cache}"
run_case causal-set

mkdir -p "$TEST_WORK/sources/model/local" "$TEST_WORK/sources/library"
cat > "$TEST_WORK/sources/model/spec.dsrv" <<'SPEC'
use experimental::{modules, functions, constants}
mod local
mod local::nested
use local
use local::nested
use remote
use spec
// @fmi value-reference=7 start=1.5 unit=m/s
in velocity: Float
in emergency_stop: Bool
// @fmi value-reference=9
out verdict: Bool = (remote::safe(local::adjust(velocity)) || emergency_stop) && spec::enabled && local::nested::active
SPEC
cat > "$TEST_WORK/sources/model/local.dsrv" <<'SPEC'
use experimental::{functions}
def adjust(x: Float) -> Float = x
SPEC
cat > "$TEST_WORK/sources/model/local/nested.dsrv" <<'SPEC'
use experimental::{constants}
const active: Bool = true
SPEC
cat > "$TEST_WORK/sources/model/dsrv.toml" <<'SPEC'
search = ["../library"]
SPEC
cat > "$TEST_WORK/sources/library/remote.dsrv" <<'SPEC'
use experimental::{functions}
def safe(x: Float) -> Bool = x <= 5.0
SPEC
cat > "$TEST_WORK/sources/library/spec.dsrv" <<'SPEC'
use experimental::{constants}
const enabled: Bool = true
SPEC
printf '%s\n' 'this must not be packaged' > "$TEST_WORK/sources/library/unrelated.dsrv"
run_case typed-untimed
