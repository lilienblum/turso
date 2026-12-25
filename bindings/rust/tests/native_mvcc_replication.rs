use anyhow::{Context, Result};
use std::{fs, io::Write, path::Path};
use turso::{Builder, EncryptionOpts, core::mvcc::replication::MvccLogRead, local};

#[tokio::test]
async fn encrypted_checkpoint_and_log_restore_rows_and_receipts() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source.db");
    let db = local::open_for_replication(encrypted(&source)?).await?;
    let writer = local::connect(&db)?;
    assert_eq!(
        writer.pragma_query("journal_mode")?[0][0].to_text(),
        Some("mvcc")
    );
    for sql in [
        "PRAGMA fullfsync=1",
        "PRAGMA synchronous=FULL",
        "PRAGMA mvcc_checkpoint_threshold=-1",
        "CREATE TABLE orders(id INTEGER PRIMARY KEY, note TEXT)",
        "PRAGMA wal_checkpoint(TRUNCATE)",
    ] {
        writer.execute(sql)?;
    }

    let destination = temp.path().join("receiver");
    fs::create_dir(&destination)?;
    let image = destination.join("orders.db");
    let start = writer.with_mvcc_replication_snapshot(|cursor| {
        fs::copy(&source, &image)
            .map_err(|error| turso::core::LimboError::InternalError(error.to_string()))?;
        Ok(cursor.clone())
    })?;
    let mut log = fs::File::create_new(destination.join("orders.db-log"))?;
    assert_eq!(start.offset, start.header.len() as u64);
    log.write_all(&start.header)?;

    let observer = local::connect(&db)?;
    writer.execute("BEGIN CONCURRENT")?;
    writer.execute("INSERT INTO orders VALUES (1, 'paid private order')")?;
    writer.stage_mvcc_commit_receipt(1, [7; 16])?;
    assert_eq!(observer.mvcc_commit_receipt(1)?, None);
    writer.execute("COMMIT")?;
    writer.sync_mvcc_commit_log()?;
    let MvccLogRead::Batch { end, bytes } = writer.read_mvcc_replication_log(&start, 64 * 1024)?
    else {
        anyhow::bail!("expected a complete transaction after the checkpoint")
    };
    let plaintext = b"paid private order";
    assert!(!bytes.is_empty());
    assert!(!bytes.windows(plaintext.len()).any(|w| w == plaintext));
    assert_eq!(end.offset - start.offset, bytes.len() as u64);
    log.write_all(&bytes)?;
    log.sync_all()?;
    drop(log);
    fs::File::options().write(true).open(&image)?.sync_all()?;

    let restored = encrypted(&image)?.build().await?;
    let reader = local::connect(&restored)?;
    assert_eq!(reader.latest_mvcc_commit_receipt()?, Some((1, [7; 16])));
    let mut rows = restored
        .connect()?
        .query("SELECT id, note FROM orders", ())
        .await?;
    let row = rows.next().await?.context("missing restored order")?;
    assert_eq!(row.get::<i64>(0)?, 1);
    assert_eq!(row.get::<String>(1)?, "paid private order");
    assert!(rows.next().await?.is_none());
    assert!(matches!(
        writer.read_mvcc_replication_log(&end, 64 * 1024)?,
        MvccLogRead::Batch { end: tip, bytes } if tip == end && bytes.is_empty()
    ));
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    assert_eq!(
        writer.read_mvcc_replication_log(&end, 64 * 1024)?,
        MvccLogRead::SnapshotRequired
    );
    Ok(())
}

fn encrypted(path: &Path) -> Result<Builder> {
    Ok(Builder::new_local(path.to_str().context("invalid path")?)
        .experimental_encryption(true)
        .with_encryption(EncryptionOpts {
            cipher: "aes256gcm".into(),
            hexkey: "3f".repeat(32),
        }))
}

#[tokio::test]
async fn async_writer_stages_receipts_in_its_own_transaction() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let db = local::open_for_replication(encrypted(&temp.path().join("writer.db"))?).await?;
    let writer = db.connect()?;
    let reader = db.connect()?;
    writer
        .execute("CREATE TABLE orders(id INTEGER PRIMARY KEY)", ())
        .await?;
    for commit in [false, true] {
        writer.execute("BEGIN CONCURRENT", ()).await?;
        writer.execute("INSERT INTO orders VALUES (1)", ()).await?;
        let rows = writer.query("SELECT id FROM orders", ()).await?;
        assert!(matches!(
            writer.stage_mvcc_commit_receipt(1, [7; 16]),
            Err(turso::Error::Misuse(_))
        ));
        drop(rows);
        writer.stage_mvcc_commit_receipt(1, [7; 16])?;
        assert_eq!(reader.mvcc_commit_receipt(1)?, None);
        writer
            .execute(if commit { "COMMIT" } else { "ROLLBACK" }, ())
            .await?;
        assert_eq!(
            reader.latest_mvcc_commit_receipt()?,
            commit.then_some((1, [7; 16]))
        );
        let mut rows = reader.query("SELECT id FROM orders", ()).await?;
        assert_eq!(rows.next().await?.is_some(), commit);
    }
    Ok(())
}

#[tokio::test]
async fn checkpoint_pin_allows_commits_and_rejects_stale_handoffs() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source.db");
    let db = local::open_for_replication(encrypted(&source)?).await?;
    let writer = local::connect(&db)?;
    for sql in [
        "PRAGMA fullfsync=1",
        "PRAGMA synchronous=FULL",
        "PRAGMA mvcc_checkpoint_threshold=-1",
        "CREATE TABLE items(id INTEGER PRIMARY KEY)",
        "PRAGMA wal_checkpoint(TRUNCATE)",
    ] {
        writer.execute(sql)?;
    }
    let base = writer.with_mvcc_replication_snapshot(|c| Ok(c.clone()))?;
    let mut wrong = base.clone();
    wrong.header[0] ^= 1;
    assert!(writer.pin_mvcc_replication_snapshot(&wrong).is_err());
    let pin = writer.pin_mvcc_replication_snapshot(&base)?;
    let image = fs::read(&source)?;
    writer.execute("INSERT INTO items VALUES(1)")?;
    writer.sync_mvcc_commit_log()?;
    assert!(writer.with_mvcc_replication_snapshot(|_| Ok(())).is_err());
    let _ = writer.execute("PRAGMA wal_checkpoint(TRUNCATE)");
    assert_eq!(fs::read(&source)?, image);
    assert!(matches!(
        writer.read_mvcc_replication_log(&base, 65536)?,
        MvccLogRead::Batch { .. }
    ));
    drop(pin);
    assert!(writer.pin_mvcc_replication_snapshot(&base).is_err());
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    let next = writer.with_mvcc_replication_snapshot(|c| Ok(c.clone()))?;
    assert!(writer.pin_mvcc_replication_snapshot(&base).is_err());
    drop(writer.pin_mvcc_replication_snapshot(&next)?);
    Ok(())
}

#[tokio::test]
async fn receipt_prefix_is_transactional_and_requires_a_retained_anchor() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let db = local::open_for_replication(encrypted(&temp.path().join("queue.db"))?).await?;
    let conn = local::connect(&db)?;
    conn.execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY)")?;
    for revision in 1..=4 {
        conn.execute("BEGIN CONCURRENT")?;
        conn.stage_mvcc_commit_receipt(revision, [revision as u8; 16])?;
        conn.execute("COMMIT")?;
    }
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    assert!(
        conn.execute("DELETE FROM main.__turso_internal_mvcc_meta")
            .is_err()
    );
    assert!(conn.stage_mvcc_receipt_prune(1, 3, [3; 16]).is_err());
    conn.execute("BEGIN CONCURRENT")?;
    assert!(conn.stage_mvcc_receipt_prune(1, 3, [9; 16]).is_err());
    assert!(conn.stage_mvcc_receipt_prune(2, 3, [3; 16]).is_err());
    conn.stage_mvcc_receipt_prune(1, 3, [3; 16])?;
    assert_eq!(conn.oldest_mvcc_commit_receipt()?, Some((3, [3; 16])));
    assert_eq!(local::connect(&db)?.mvcc_commit_receipt(1)?, Some([1; 16]));
    conn.execute("ROLLBACK")?;
    assert_eq!(conn.mvcc_commit_receipt(1)?, Some([1; 16]));
    conn.execute("BEGIN CONCURRENT")?;
    conn.stage_mvcc_receipt_prune(1, 3, [3; 16])?;
    conn.stage_mvcc_commit_receipt(5, [5; 16])?;
    conn.execute("COMMIT")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    assert_eq!(conn.oldest_mvcc_commit_receipt()?, Some((3, [3; 16])));
    assert_eq!(conn.latest_mvcc_commit_receipt()?, Some((5, [5; 16])));
    Ok(())
}

#[tokio::test]
async fn incremental_images_survive_missed_uploads_and_replay_encrypted_frames() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let source = dir.path().join("source.db");
    let db = local::open_for_replication(encrypted(&source)?).await?;
    let writer = local::connect(&db)?;
    let reader = local::connect(&db)?;
    for sql in [
        "PRAGMA synchronous=FULL",
        "PRAGMA mvcc_checkpoint_threshold=-1",
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)",
        "INSERT INTO t WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<128) SELECT i, randomblob(8192) FROM n",
        "PRAGMA wal_checkpoint(TRUNCATE)",
    ] {
        writer.execute(sql)?;
    }
    let cursor = reader.with_mvcc_replication_snapshot(|c| Ok(c.clone()))?;
    let pin = reader.pin_mvcc_replication_snapshot(&cursor)?;
    let base = pin.track_page_changes()?;
    let original = fs::read(&source)?;
    writer.execute("UPDATE t SET v=randomblob(8192) WHERE id=17")?;
    assert_eq!(pin.changes_since(&base)?.unwrap().pages().count(), 0);
    drop(pin);

    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    let middle = reader.with_mvcc_replication_snapshot(|c| Ok(c.clone()))?;
    let pin = reader.pin_mvcc_replication_snapshot(&middle)?;
    let pending = pin.track_page_changes()?;
    let first = pin.changes_since(&base)?.unwrap();
    assert_eq!(first.base, &cursor);
    assert_eq!(first.target, &middle);
    assert!(first.pages().count() > 0);
    assert!(first.pages().count() * (first.page_size as usize) < original.len() / 2);
    let intermediate = fs::read(&source)?;
    assert!(apply_changes(original.clone(), &intermediate, &first) == intermediate);
    drop(pin);

    // No confirmation for the first upload. Checkpoint twice more on a
    // different connection before retrying from the original image.
    for sql in [
        "DELETE FROM t WHERE id BETWEEN 90 AND 104",
        "CREATE INDEX idx ON t(length(v))",
        "PRAGMA wal_checkpoint(TRUNCATE)",
        "INSERT INTO t VALUES(222,randomblob(262144))",
        "PRAGMA wal_checkpoint(TRUNCATE)",
    ] {
        writer.execute(sql)?;
    }
    let next = reader.with_mvcc_replication_snapshot(|c| Ok(c.clone()))?;
    let pin = reader.pin_mvcc_replication_snapshot(&next)?;
    let target = fs::read(&source)?;
    assert!(target.len() > original.len());
    let delta = pin.changes_since(&base)?.unwrap();
    assert_eq!(delta.base, &cursor);
    assert_eq!(delta.target, &next);
    let rebuilt = apply_changes(original, &target, &delta);
    assert!(
        rebuilt == target,
        "restored bytes differ from the pinned image"
    );
    let recent = pin.changes_since(&pending)?.unwrap();
    assert_eq!(recent.base, &middle);
    assert!(apply_changes(intermediate, &target, &recent) == target);
    assert_eq!(
        delta.pages().collect::<Vec<_>>(),
        pin.changes_since(&base)?
            .unwrap()
            .pages()
            .collect::<Vec<_>>()
    );
    drop(pin);

    writer.execute("BEGIN CONCURRENT")?;
    writer.execute("INSERT INTO t VALUES(333,randomblob(33))")?;
    writer.stage_mvcc_commit_receipt(1, [9; 16])?;
    writer.execute("COMMIT")?;
    writer.sync_mvcc_commit_log()?;
    let MvccLogRead::Batch { bytes, end } = reader.read_mvcc_replication_log(&next, 64 * 1024)?
    else {
        anyhow::bail!("missing transaction after delta")
    };
    let dest = dir.path().join("restore.db");
    fs::write(&dest, rebuilt)?;
    fs::write(
        dir.path().join("restore.db-log"),
        [next.header.as_slice(), &bytes].concat(),
    )?;
    let restored = local::open_for_replication(encrypted(&dest)?).await?;
    let conn = local::connect(&restored)?;
    assert_eq!(conn.latest_mvcc_commit_receipt()?, Some((1, [9; 16])));
    assert!(
        matches!(conn.read_mvcc_replication_log(&end,0)?,MvccLogRead::Batch{end:c,bytes} if c==end && bytes.is_empty())
    );
    let mut rows = restored
        .connect()?
        .query(
            "SELECT count(*) FROM t INDEXED BY idx WHERE length(v)=33 AND id=333",
            (),
        )
        .await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
    Ok(())
}

fn apply_changes(
    mut image: Vec<u8>,
    source: &[u8],
    delta: &turso::core::mvcc::replication::MvccCheckpointDelta<'_>,
) -> Vec<u8> {
    image.resize(delta.file_size as usize, 0);
    let n = delta.page_size as usize;
    let mut previous = 0;
    for page in delta.pages() {
        assert!(page > previous);
        previous = page;
        let offset = (page as usize - 1) * n;
        image[offset..offset + n].copy_from_slice(&source[offset..offset + n]);
    }
    image
}

#[tokio::test]
async fn checkpoint_anchors_reject_another_database_vacuum_and_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("a.db");
    let other = dir.path().join("b.db");
    let db = local::open_for_replication(encrypted(&path)?.experimental_vacuum(true)).await?;
    let writer = local::connect(&db)?;
    writer.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")?;
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    let cursor = writer.with_mvcc_replication_snapshot(|c| Ok(c.clone()))?;
    let pin = writer.pin_mvcc_replication_snapshot(&cursor)?;
    let base = pin.track_page_changes()?;
    fs::copy(&path, &other)?;
    fs::write(dir.path().join("b.db-log"), cursor.header)?;
    drop(pin);
    let clone = local::open_for_replication(encrypted(&other)?).await?;
    let reader = local::connect(&clone)?;
    let other_pin = reader.pin_mvcc_replication_snapshot(
        &reader.with_mvcc_replication_snapshot(|c| Ok(c.clone()))?,
    )?;
    let _own = other_pin.track_page_changes()?;
    assert!(other_pin.changes_since(&base)?.is_none());
    writer.execute("VACUUM")?;
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    let after = writer.with_mvcc_replication_snapshot(|c| Ok(c.clone()))?;
    let pin = writer.pin_mvcc_replication_snapshot(&after)?;
    assert!(pin.changes_since(&base)?.is_none());
    let before_close = pin.track_page_changes()?;
    drop((pin, writer, db));
    let reopened = local::open_for_replication(encrypted(&path)?).await?;
    let reader = local::connect(&reopened)?;
    let cursor = reader.with_mvcc_replication_snapshot(|c| Ok(c.clone()))?;
    let pin = reader.pin_mvcc_replication_snapshot(&cursor)?;
    assert!(pin.changes_since(&before_close)?.is_none());
    Ok(())
}
