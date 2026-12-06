use futures_util::StreamExt;
use klickhouse::RawRow;
use std::time::Duration;

/// A caller that drops an endless query must not leave the connection busy:
/// the client closes it, so a pool discards it and the server cancels the query.
#[tokio::test]
async fn dropping_an_executing_query_closes_the_client() {
    let client = super::get_client().await;
    let mut rows = client
        .query_raw("SELECT number FROM system.numbers")
        .await
        .unwrap();
    rows.next().await.unwrap().unwrap();
    drop(rows);

    for _ in 0..100 {
        if client.is_closed() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("client still open 5s after its executing query was dropped");
}

/// A query read to the end leaves the client open for the next one.
#[tokio::test]
async fn a_finished_query_keeps_the_client_open() {
    let client = super::get_client().await;
    let rows: Vec<RawRow> = client
        .query_collect("SELECT number FROM system.numbers LIMIT 100000")
        .await
        .unwrap();
    assert_eq!(rows.len(), 100000);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!client.is_closed());
    let again: Vec<RawRow> = client.query_collect("SELECT 1").await.unwrap();
    assert_eq!(again.len(), 1);
}
