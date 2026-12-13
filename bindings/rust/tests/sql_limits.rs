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
