use aresadb::{Database, DistanceMetric, QueryEngine};
use serde_json::json;

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::create(dir.path(), "myapp").await?;

    let user = db
        .insert_node("user", json!({"name": "Alice", "age": 30}))
        .await?;
    let users = db.get_all_by_type("user", Some(100)).await?;
    assert_eq!(users.len(), 1);
    assert_eq!(users[0].id, user.id);

    let rows = QueryEngine::new(db.clone())
        .execute_sql("SELECT * FROM user WHERE age > 25", None)
        .await?;
    assert_eq!(rows.rows.len(), 1);

    let document = db
        .insert_with_embedding(
            "document",
            json!({"body": "Embedded Rust database"}),
            "embedding",
            vec![1.0, 0.0],
        )
        .await?;
    let results = db
        .similarity_search(
            &[1.0, 0.0],
            "document",
            "embedding",
            1,
            DistanceMetric::Cosine,
        )
        .await?;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].node_id, document.id);

    db.create_fulltext_index("document", "body").await?;
    let hits = db.fulltext_search("document", "body", "Rust", 1).await?;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].0.id, document.id);

    println!("users={}, matches={}", users.len(), results.len());
    Ok(())
}
