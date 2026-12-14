use turso::{Builder, Error};

#[tokio::test]
async fn limits_follow_the_connection_and_reject_expansion() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    let other = db.connect()?;
    conn.set_sql_limits(64, 96, 256)?;
    for sql in [
        "SELECT length(zeroblob(65))",
        "SELECT length(randomblob(65))",
        "SELECT length(zeroblob(40) || zeroblob(30))",
        "SELECT length(hex(zeroblob(33)))",
        "SELECT length(CAST(x'FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF' AS TEXT))",
        "SELECT length(substr(zeroblob(65),1,1))",
        "SELECT length(quote(zeroblob(31)))",
        "SELECT length(printf('%1000000s', 'x'))",
        "SELECT length(replace('xxxx','x',hex(zeroblob(10))))",
        "SELECT length(concat(zeroblob(48),zeroblob(48)))",
        "SELECT length(group_concat(x)) FROM (SELECT hex(zeroblob(16)) x UNION ALL SELECT hex(zeroblob(16)))",
        "SELECT zeroblob(64), zeroblob(33)",
    ] {
        let result = conn.query(sql, ()).await?.next().await;
        assert!(matches!(result, Err(Error::TooBig(_))), "{sql}: {result:?}");
    }
    assert!(matches!(
        conn.query("SELECT ?", [vec![0u8; 65]]).await,
        Err(Error::TooBig(_))
    ));
    assert!(conn
        .query("SELECT zeroblob(64)", ())
        .await?
        .next()
        .await?
        .is_some());
    assert!(other
        .query("SELECT zeroblob(65)", ())
        .await?
        .next()
        .await?
        .is_some());
    Ok(())
}

#[tokio::test]
async fn foreign_key_check_reads_current_transaction() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    for stmt in [
        "PRAGMA foreign_keys=OFF",
        "CREATE TABLE parent(a, b, PRIMARY KEY(a,b))",
        "CREATE TABLE child(a,b,FOREIGN KEY(a,b) REFERENCES parent)",
        "INSERT INTO parent VALUES (1,2)",
        "BEGIN IMMEDIATE",
        "INSERT INTO child VALUES (1,2), (NULL,4), (1,3)",
    ] {
        conn.execute(stmt, ()).await?;
    }
    for query in [
        "PRAGMA foreign_key_check",
        "PRAGMA main.foreign_key_check(child)",
    ] {
        let mut rows = conn.query(query, ()).await?;
        let violation = rows.next().await?.unwrap();
        assert_eq!(violation.get::<String>(0)?, "child");
        assert_eq!(violation.get::<i64>(1)?, 3);
        assert_eq!(violation.get::<String>(2)?, "parent");
        assert_eq!(violation.get::<i64>(3)?, 0);
        assert!(rows.next().await?.is_none());
    }
    conn.execute("ROLLBACK", ()).await?;
    assert!(conn
        .query("PRAGMA foreign_key_check", ())
        .await?
        .next()
        .await?
        .is_none());
    Ok(())
}

#[tokio::test]
async fn a_row_wait_is_optional_and_reset_restores_the_default() -> turso::Result<()> {
    use std::time::Duration;
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.set_query_timeout(Duration::from_millis(150))?;
    let mut stmt = conn
        .prepare(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<500)
         SELECT 1 UNION ALL SELECT sum(i) FROM n",
        )
        .await?;
    let mut rows = stmt.query(()).await?;
    rows.pause_timeout_between_rows()?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 125250);
    drop(rows);

    let mut rows = stmt.query(()).await?;
    assert!(rows.next().await?.is_some());
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(matches!(rows.next().await, Err(Error::Interrupt(_))));
    Ok(())
}
