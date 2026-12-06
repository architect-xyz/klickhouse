use futures_util::StreamExt;
use klickhouse::RawRow;
use std::time::{Duration, Instant};

#[derive(klickhouse::Row, Debug, Clone, PartialEq)]
struct AbandonRow {
    id: u64,
}

/// Dropping an endless read cancels it on the server, so the same connection
/// answers the next query instead of streaming the old result forever.
#[tokio::test]
async fn dropping_an_executing_read_cancels_it() {
    let client = super::get_client().await;
    let mut rows = client
        .query_raw("SELECT number FROM system.numbers")
        .await
        .unwrap();
    rows.next().await.unwrap().unwrap();
    drop(rows);

    let started = Instant::now();
    let next = tokio::time::timeout(
        Duration::from_secs(10),
        client.query_collect::<RawRow>("SELECT 1"),
    )
    .await
    .expect("the next query waited behind the abandoned one")
    .unwrap();
    assert_eq!(next.len(), 1);
    assert!(!client.is_closed());
    assert!(started.elapsed() < Duration::from_secs(10));
}

/// `query_one` drops the rest of the result; the connection stays usable.
#[tokio::test]
async fn query_one_leaves_the_client_usable() {
    let client = super::get_client().await;
    for _ in 0..3 {
        let _: RawRow = client
            .query_one("SELECT number FROM system.numbers LIMIT 1000000")
            .await
            .unwrap();
    }
    let again: Vec<RawRow> = client.query_collect("SELECT 1").await.unwrap();
    assert_eq!(again.len(), 1);
    assert!(!client.is_closed());
}

/// An unconfirmed insert drops its receiver on purpose; it must not be cancelled.
#[tokio::test]
async fn an_unconfirmed_insert_still_lands() {
    let client = super::get_client().await;
    super::prepare_table("test_abandon_insert", "id UInt64", &client).await;
    let rows: Vec<AbandonRow> = (0..1000).map(|id| AbandonRow { id }).collect();
    client
        .insert_native_block("INSERT INTO test_abandon_insert FORMAT Native", rows)
        .await
        .unwrap();
    let count: Vec<RawRow> = client
        .query_collect("SELECT count() FROM test_abandon_insert")
        .await
        .unwrap();
    assert_eq!(count.len(), 1);
    let landed: Vec<AbandonRow> = client
        .query_collect("SELECT id FROM test_abandon_insert ORDER BY id")
        .await
        .unwrap();
    assert_eq!(landed.len(), 1000);
    assert!(!client.is_closed());
}
