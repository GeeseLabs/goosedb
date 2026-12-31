#!/usr/bin/env bash
set -euo pipefail
rustup toolchain install 1.100.1 --profile minimal --component clippy --no-self-update
git worktree add --detach "$RUNNER_TEMP/version" "$BASE_REV"
cd "$RUNNER_TEMP/version"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 RUSTFLAGS="-D warnings"
file=crates/goose-exec/tests/unit/operators/hash_agg/scaling.rs
git show "$HEAD_REV:$file" >"$file"
echo "Mixed variable keys ablation on $BASE_REV"
rc=0
cargo test --locked -j3 -p goose-exec --features test-utils --test unit -- mixed_key_merges_preserve_external_views_across_split_and_probe --test-threads 1 > "$RUNNER_TEMP/old.log" 2>&1 || rc=$?
tail -55 "$RUNNER_TEMP/old.log" | cut -c1-400
if [[ "$rc" -ne 0 ]] && grep -q '0 passed; 1 failed;' "$RUNNER_TEMP/old.log"; then echo "Key capacity failure reproduced";else echo "Ablation inconclusive $rc";fi
git restore "$file"
git switch --detach "$HEAD_REV"
echo "Verifying $HEAD_REV"
failed=0
cargo check --locked -j3 -p goose-vector -p goose-exec --lib || failed=1
cargo check --locked -j3 -p goose-vector -p goose-exec --all-targets --all-features || failed=1
cargo clippy --locked -j3 -p goose-vector -p goose-exec --all-targets --all-features --no-deps -- -D warnings || failed=1
cargo test --locked -j3 -p goose-exec --features test-utils --test unit --test behavior --no-fail-fast -- --test-threads 2 || failed=1
cargo test --locked -j3 -p goose-vector --test it -- --test-threads 2 || failed=1
cargo x policy || failed=1
exit "$failed"
