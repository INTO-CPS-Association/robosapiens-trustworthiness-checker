# Repository layout

- Every embedded DSRV library, `std` and `rpio`, keeps its sources under `language-libs/dsrv/<root>/`. Its owner compiles them in with `include_str!`: `src/lang/dsrv/modules/registry.rs` for `std`, and `src/io/rpio/library.rs` for `rpio`.

# Normal development

- Routine `cargo build`, `cargo check`, and `cargo test` commands use the fast default `dev` profile.
- Use `--profile debugger` when full debug information is needed by a debugger or profiler; do not use the default `dev` or compatibility `dev-fast` profiles for those tasks.
- Production release builds should enable jemalloc explicitly: `cargo build --release --features jemalloc`.

# Testing

- Default features cover everything except ROS and container-backed I/O:
  - `cargo test --lib` for the fast unit tests.
  - `cargo test` also runs `cli_tests`, `runtime_tests`, and `test_distributed`.
- Check a feature set with `cargo check --all-targets [--features ...]` before running its tests. A feature-gated suite reports `0 tests` rather than failing when its feature is off, so a green run proves nothing about the suites you did not enable.
- Match integration-test frequency to the change:
  - During ordinary iteration, run focused tests and the default-feature suite. Do not repeatedly run the complete container suite after small edits; its cold build and service startup are expensive.
  - If a change touches MQTT, Redis, distributed transport, input/output pipelines, network-facing CLI behavior, or their shared infrastructure, run the relevant `--features testcontainers` suites before considering the change complete.
  - If a change touches ROS adapters, ROS scheduler communication, `ros_interfaces/`, or code shared with those paths, run the relevant `--features ros` suites before considering the change complete. Rebuild the project image first when `ros_interfaces/` changed.
  - If both areas are touched, or shared runtime/I/O lifecycle changes could affect both, run `cargo test --all-features` in the project image.
  - Rootless Podman is sufficient for ordinary Testcontainers coverage, but it is not proof of Docker parity for container lifecycle behavior. If a change exercises container stop/start, automatic port publication, container networking, or volumes, avoid engine-specific assumptions and run the affected test against Docker before pushing when possible; CI uses Docker.
  - Before pushing changes, run the complete `cargo test --all-features` suite once from the final worktree state. It must pass even when the change did not directly touch networking or ROS code.
- The complete CI suite is available locally through the project `dev` image. Do not report ROS or container-backed tests as unavailable merely because the host environment lacks ROS or a Docker daemon; start the rootless Podman socket and run the all-feature suite in the image. The socket mount lets Testcontainers start sibling Mosquitto and Redis containers:

  ```sh
  systemctl --user start podman.socket
  podman run --rm --userns=keep-id --security-opt label=disable \
      --network host --privileged \
      -v "$PWD":/ws/tc -w /ws/tc \
      -v /run/user/$(id -u)/podman/podman.sock:/var/run/docker.sock \
      -e DOCKER_HOST=unix:///var/run/docker.sock \
      -e CARGO_TARGET_DIR=/ws/tc/target/all-features-container \
      -e CARGO_HOME=/ws/tc/target/all-features-cargo-home \
      trustworthiness-checker:dev \
      bash -c 'export PATH=$HOME/.cargo/bin:$PATH; cargo test --all-features'
  ```

  Build or rebuild `trustworthiness-checker:dev` using the command below if the image is absent or `ros_interfaces/` changed.
- `test_mqtt_io`, `test_redis_io`, and `test_distributed_mqtt` need `--features testcontainers` and a Docker-compatible socket. Rootless Podman works unchanged:
  - `systemctl --user start podman.socket`
  - `export DOCKER_HOST=unix:///run/user/$(id -u)/podman/podman.sock`
  - `cargo test --features testcontainers`
  - The suites start and remove their own Mosquitto and Redis containers.
- `test_ros_io` and the ROS-gated unit tests need `--features ros`, which requires a sourced ROS 2 environment plus a `ros_interfaces` overlay containing every message under `ros_interfaces/`:
  - With a local install, build the overlay once (`cd ros_interfaces && colcon build`), source `/opt/ros/<distro>/setup.bash` and `ros_interfaces/install/setup.bash`, then run `cargo test --features ros`.
  - Otherwise use the project image (`docker/docker-compose.yaml`, target `dev`), which prebuilds the overlay and sources both from its entrypoint:

    ```sh
    podman run --rm --userns=keep-id --security-opt label=disable \
        -v "$PWD":/ws/tc -w /ws/tc \
        -e CARGO_TARGET_DIR=/ws/tc/target/ros-container \
        -e CARGO_HOME=/ws/tc/target/ros-cargo-home \
        trustworthiness-checker:dev \
        bash -c 'export PATH=$HOME/.cargo/bin:$PATH; cargo test --features ros'
    ```

  - Keep a container-specific `CARGO_TARGET_DIR` so the container toolchain does not invalidate the host build cache, and use `--userns=keep-id` so the container user can write to the mounted worktree.
  - The image fixes the ROS overlay in at build time, so rebuild it after changing `ros_interfaces/`; otherwise ROS builds fail with missing message types. With Podman, build it as `podman build --format docker -f docker/Dockerfile --target dev --build-arg UID=$(id -u) --build-arg GID=$(id -g) -t trustworthiness-checker:dev .` — the default OCI format ignores the Dockerfile's `SHELL` directive, which breaks the `colcon build` layer.
  - If you are already inside a ROS devcontainer or a system with a functioning local ROS installation, do not launch additional nested ROS containers.
- Keep `*.proptest-regressions` files and commit them with the test. They record the shrunk failing cases that proptest replays before generating new ones, so they are what keeps a fixed bug from returning. Delete one only when the test's strategy or spec changes, which makes its seeds meaningless, or when the test itself is deleted.
- Finish with `cargo fmt --all -- --check` and `git diff --check`.

# Documentation

- Unless you have been explicitly asked by the user, do not automatically add standalone documentation for new features, or document new technical restrictions or caveats. Only automatically make corrections, update syntax/examples, or update reference-style tables, and keep any additions concise. Explicitly alert users if larger documentation changes seem necessary, rather than doing the changes autonomously. 
- The book lives in `docs/`; build it with `cd docs && mdbook build`.
- Figures are SVGs inlined with `{{#include ...svg}}`, which makes them raw HTML inside Markdown. Two CommonMark rules then decide whether a figure renders at all, and breaking either still builds a clean-looking page:
  - the `<svg ...>` open tag must sit on one line, or the figure is parsed as a paragraph and its labels spill onto the page as text;
  - a blank line must follow the include and none may appear inside the SVG, or the caption after it renders with its `**bold**` and `` `code` `` markup visible.
- Rust examples are not offered as runnable. Every one imports `trustworthiness_checker`, which play.rust-lang.org cannot resolve, so `[output.html.playground] runnable = false` removes the Run button; mdBook's own guard does not catch this because it only inspects `extern crate` statements, not `use` imports. Examples keep highlighting and the copy button.
- Rust examples are included from `tests/docs_examples.rs` by `{{#include ...rs:anchor}}`, so every block in the book is compiled and run by `cargo test --test docs_examples`. A missing anchor renders an *empty* code block and mdBook still exits 0, so do not rename a region without updating its include.
- `python3 scripts/validate_docs.py` checks the sources for all of the above, and `--book` re-checks the built HTML, where the failures are actually observable. Run the `--book` form after `mdbook build`; CI runs both.
- Mermaid diagrams take the same palette as the figures. `docs/theme/mermaid-theme.js` reads the `--fig-*` tokens from `theme/diagram-theme.css` and maps them onto Mermaid's theme variables, so the stylesheet is the only place a colour is defined. Do not write colours into a diagram's source: a literal colour cannot follow the theme, and the validator rejects it.
- `docs/mermaid-init.js` and `docs/mermaid.min.js` are gitignored and regenerated by `mdbook-mermaid install docs`, which also re-adds `mermaid-init.js` to `book.toml`. After running the installer, overwrite it with the tracked source, or diagrams fall back to Mermaid's own palette:

    ```sh
    mdbook-mermaid install docs
    cp docs/theme/mermaid-theme.js docs/mermaid-init.js
    ```

# Git safety

- Never force push to `origin/main`, including with `--force` or `--force-with-lease`.

## Delta worktree safety

- When operating through Delta, do not use `git stash --include-untracked`: removing and recreating untracked files can cause Delta to misidentify renames and corrupt file paths. Prefer a Delta-provided checkpoint/apply workflow when available; otherwise use a temporary checkpoint commit and squash it afterward.
- When operating through Delta, after a `HEAD`-moving operation, stop and inspect any Delta external-change report that infers unexpected renames before making further changes.

# Benchmarking

- Once benchmarking has started, consistently use `--profile bench-fast` for subsequent builds, checks, and benchmark runs so the benchmark cache stays warm.
- Always use the `bench-fast` profile and jemalloc: `cargo bench --profile bench-fast --features jemalloc ...`.
- Compile normally so Rust can use all cores: `cargo bench --profile bench-fast --features jemalloc --bench <name> --no-run`.
- Pin only the resulting benchmark executable to a P-core. Identify P-cores with `lscpu -e=CPU,CORE,MAXMHZ`; choose an otherwise-idle CPU with the highest `MAXMHZ`, then run `taskset -c <P_CORE> target/bench-fast/deps/<benchmark-binary> '<filter>' --bench`. Never pin `cargo` or `rustc` to one core.
- For comparisons with `main`, create once and reuse the named worktree `../robosapiens-trustworthiness-checker-main-bench` (for example, `git worktree add ../robosapiens-trustworthiness-checker-main-bench main`). Build and benchmark `main` there so its target cache remains warm; do not repeatedly switch the working branch or recreate the worktree.
- Compare equivalent benchmark binaries with the same P-core, filters, profile, and machine load. Avoid running benchmarks during backups or other sustained CPU activity.
