use crate::support::s3;
use crate::support::stack::{Options, Stack};

fn outcome(run: &str, from: usize, to: usize) -> (usize, usize) {
    let mut hits = 0;
    let mut misses = 0;
    for line in run.lines() {
        let (hit, rest) = if let Some(rest) = line.strip_prefix("HIT f") {
            (true, rest)
        } else if let Some(rest) = line.strip_prefix("MISS f") {
            (false, rest)
        } else {
            continue;
        };
        let Ok(index) = rest.trim().parse::<usize>() else {
            continue;
        };
        if index < from || index > to {
            continue;
        }
        if hit {
            hits += 1;
        } else {
            misses += 1;
        }
    }
    (hits, misses)
}

#[tokio::test]
#[ignore = "needs Docker; run with `just e2e`"]
async fn e15_sccache_fills_and_then_hits_through_the_proxy() {
    let stack = Stack::start(Options::default()).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;

    let first = stack.run_sccache(&["compile", "0", "29"]);
    assert_eq!(outcome(&first, 0, 29), (0, 30), "first compile:\n{first}");
    assert_eq!(admin.status().await["objects"], 31);

    let second = stack.run_sccache(&["compile", "0", "29"]);
    assert_eq!(
        outcome(&second, 0, 29),
        (30, 0),
        "second compile:\n{second}"
    );
    let status = admin.status().await;
    assert!(
        status["counters"]["touches"]
            .as_u64()
            .is_some_and(|touches| touches >= 30)
    );
    s3::assert_index_matches_s3(&stack).await;
}

#[tokio::test]
#[ignore = "needs Docker; run with `just e2e`"]
async fn e14_eviction_keeps_what_sccache_just_used() {
    let stack = Stack::start(Options {
        interval: Some("3600s".into()),
        ..Options::default()
    })
    .await;
    let admin = stack.admin();
    admin.wait_reconciled().await;

    let first = stack.run_sccache(&["compile", "0", "29"]);
    assert_eq!(outcome(&first, 0, 29), (0, 30), "first compile:\n{first}");
    let total = admin.status().await["total_bytes"]
        .as_u64()
        .expect("total bytes");

    let warm = stack.run_sccache(&["compile", "0", "14"]);
    assert_eq!(outcome(&warm, 0, 14), (15, 0), "warm compile:\n{warm}");

    admin.evict(total * 6 / 10).await;

    let third = stack.run_sccache(&["compile", "0", "29"]);
    assert_eq!(
        outcome(&third, 0, 14),
        (15, 0),
        "recently used files must stay cached:\n{third}"
    );
    let (_, late_misses) = outcome(&third, 15, 29);
    assert!(
        late_misses >= 10,
        "expected at least 10 misses in f15..f29, got {late_misses}:\n{third}"
    );
    s3::assert_index_matches_s3(&stack).await;
}
