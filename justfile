default: test

fmt:
    cargo +nightly fmt --all

lint:
    cargo clippy --all-targets -- -D warnings

# Fast tests. The E2E tests are `#[ignore]`d and skipped here.
test:
    cargo test

# Docker E2E suite. Needs Docker with the compose plugin.
e2e:
    cargo test --test e2e -- --ignored --test-threads=1 --nocapture

e2e-up:
    docker compose -p sccache-s3-lru-dev -f e2e/compose.yaml up -d --build --wait

e2e-down:
    docker compose -p sccache-s3-lru-dev -f e2e/compose.yaml down -v --remove-orphans
