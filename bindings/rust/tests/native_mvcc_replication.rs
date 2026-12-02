use anyhow::{Context, Result};
use std::{fs, io::Write, path::Path};
use turso::{core::mvcc::replication::MvccLogRead, Builder, Connection, Database, EncryptionOpts};

#[tokio::test]
async fn encrypted_checkpoint_and_log_restore_rows_and_receipts() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source.db");
    let db = open(&source).await?;
    let writer = db.connect()?;
    for sql in [
        "PRAGMA fullfsync=1",
        "PRAGMA journal_mode=mvcc",
        "PRAGMA synchronous=FULL",
        "PRAGMA mvcc_checkpoint_threshold=-1",
    ] {
        run_pragma(&writer, sql).await?;
    }
    writer
        .execute("CREATE TABLE orders(id INTEGER PRIMARY KEY, note TEXT)", ())
        .await?;
    run_pragma(&writer, "PRAGMA wal_checkpoint(TRUNCATE)").await?;

    let destination = temp.path().join("receiver");
    fs::create_dir(&destination)?;
    let image = destination.join("orders.db");
    let cursor = writer.with_mvcc_replication_snapshot(|cursor| {
        fs::copy(&source, &image)
            .map_err(|e| turso::core::LimboError::InternalError(e.to_string()))?;
        Ok(cursor.clone())
    })?;
    let mut log = fs::File::create_new(destination.join("orders.db-log"))?;
    assert_eq!(cursor.offset, cursor.header.len() as u64);
    log.write_all(&cursor.header)?;

    writer.execute("BEGIN CONCURRENT", ()).await?;
    writer
        .execute("INSERT INTO orders VALUES (1, 'paid private order')", ())
        .await?;
    writer.stage_mvcc_commit_receipt(1, [7; 16])?;
    writer.execute("COMMIT", ()).await?;
    let MvccLogRead::Batch { end, bytes } = writer.read_mvcc_replication_log(&cursor, 64 * 1024)?
    else {
        anyhow::bail!("expected a complete transaction after the checkpoint")
    };
    assert!(!bytes.is_empty());
    let plaintext = b"paid private order";
    assert!(!bytes.windows(plaintext.len()).any(|w| w == plaintext));
    assert_eq!(end.header, cursor.header);
    assert_eq!(end.checkpoint_txid, cursor.checkpoint_txid);
    assert_eq!(end.offset - cursor.offset, bytes.len() as u64);
    log.write_all(&bytes)?;
    log.sync_all()?;
    drop(log);
    fs::OpenOptions::new()
        .write(true)
        .open(&image)?
        .sync_all()?;

    let restored = open(&image).await?;
    let reader = restored.connect()?;
    let mut rows = reader.query("SELECT id, note FROM orders", ()).await?;
    let row = rows.next().await?.context("missing restored order")?;
    assert_eq!(row.get::<i64>(0)?, 1);
    assert_eq!(row.get::<String>(1)?, "paid private order");
    assert!(rows.next().await?.is_none());
    assert_eq!(reader.mvcc_commit_receipt(1)?, Some([7; 16]));

    assert!(matches!(
        writer.read_mvcc_replication_log(&end, 64 * 1024)?,
        MvccLogRead::Batch { end: current, bytes } if current == end && bytes.is_empty()
    ));
    run_pragma(&writer, "PRAGMA wal_checkpoint(TRUNCATE)").await?;
    assert!(matches!(
        writer.read_mvcc_replication_log(&end, 64 * 1024)?,
        MvccLogRead::SnapshotRequired
    ));
    Ok(())
}

async fn open(path: &Path) -> Result<Database> {
    Ok(Builder::new_local(path.to_str().context("invalid path")?)
        .experimental_encryption(true)
        .with_encryption(EncryptionOpts {
            cipher: "aes256gcm".into(),
            hexkey: "3f".repeat(32),
        })
        .build()
        .await?)
}

async fn run_pragma(conn: &Connection, sql: &str) -> Result<()> {
    let mut rows = conn.query(sql, ()).await?;
    while rows.next().await?.is_some() {}
    Ok(())
}
