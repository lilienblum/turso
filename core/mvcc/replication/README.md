# Replicating an encrypted MVCC database

A backup starts with a copy of the main database file and the native log header from the same checkpoint. Subsequent batches contain complete committed transactions. With native encryption enabled, the copied pages and transaction payloads remain encrypted. The receiver needs the database key to open the restored files.

The embedded replication API, its saved cursor format, and the internal storage format for commit receipts are experimental. If an upgrade cannot decode a saved cursor, capture a new checkpoint.

## Prepare the source

Open the source with `turso::local::open_for_replication(builder).await` in the embedded Rust SDK, or `DatabaseOpts::with_mvcc_replication(true)` in core. Use `turso::local::connect(&db)` for a dedicated synchronous connection. Its SQL transaction can include both application writes and a receipt. Use a file-backed database with the native logical log, one process owning its files, blocking checkpoints, and a VFS that implements durable file sync. The source stays in MVCC mode for the lifetime of this open database. Other connections cannot attach the source as a secondary database. The stream covers only the main file, even if the source connection has attached other databases. To switch to WAL, close its handles and reopen without the replication option. Close all source handles before replacing its files or restoring externally. When transferring a file from a previous owner, finish its outstanding I/O before opening the source. This includes any pending journal-mode operation submitted through the nonblocking core API. The export connection needs a superuser role because the stream can contain changes to any table in the main database. Configure the export connection with `PRAGMA synchronous=FULL`. For independently durable writes, configure each writer with `synchronous=FULL` and enable `fullfsync=1` on Apple platforms. Finish external file operations, such as WAL injection, before starting a capture.

If the application explicitly groups weaker commits behind `sync_mvcc_commit_log()`, finish the group's transactions before issuing that flush on the FULL connection. Coordinate readers and checkpointing so an acknowledged revision corresponds to the flushed prefix. A failed or interrupted commit or flush can leave the outcome indeterminate. Reopen and reconcile the saved application receipt or operation ID before resubmitting a write. An empty export after an error is insufficient evidence that the write rolled back.

An in-place VACUUM can assign new root pages to tables. It starts a new log generation, so the next export needs a fresh checkpoint.

## Capture and publish a checkpoint

1. Complete a blocking `PRAGMA wal_checkpoint(TRUNCATE)` on an initialized database. Call `with_mvcc_replication_snapshot` on a dedicated connection. If an intervening transaction makes the capture busy, retry the checkpoint and capture.
2. Within the callback, copy the main file into a private staging directory or create an independent copy-on-write clone there. Save the entire supplied `MvccLogCursor`. A hard link or an open descriptor to the source retains the same mutable inode. A copy-on-write clone preserves the bytes at capture time.
3. Return from the callback as soon as the copy or clone is complete. The engine excludes new transactions and checkpoints during the callback. A full byte copy can pause a large database for the duration of local disk I/O. Reflinks shorten this interval on supported filesystems. Hash the private file and do all network transfers **after** returning.
4. Publish the complete staged image, followed by an authenticated manifest binding its digest and length, the source identity, and the result of `MvccLogCursor::to_bytes()`. Restore the cursor with `MvccLogCursor::from_bytes()` and retain all four fields (`checkpoint_txid`, `header`, `offset`, and `crc32c`). Bind any application receipt to this same boundary. Use an authenticated channel or signed manifest for each transfer. Native checksums detect damaged or mismatched bytes.

### Allow writes during a byte copy

On filesystems without cloning, the callback may return the cursor instead. Keep application commits behind a short admission barrier until the shared pin succeeds. The engine rechecks the exact confirmed cursor, checkpoint timestamp, WAL position and empty log under the shared gate. A raced handoff may return Busy. Discard that attempt and retry from a fresh checkpoint.

```rust
let base = connection.with_mvcc_replication_snapshot(|cursor| Ok(cursor.clone()))?;
let pin = connection.pin_mvcc_replication_snapshot(&base)?;
// Resume application commits. Finish all reads from main.db before drop.
std::fs::copy(&source, &private_image)?;
drop(pin);
// Hash and publish the private image with base.
```

While pinned, MVCC transactions may append frames but a blocking checkpoint or VACUUM cannot rewrite the main file. Limit the duration and retained log bytes. If a copy is cancelled, discard the incomplete image. Keep the database open until the guard drops and exclude external restore, file replacement and raw WAL injection throughout.

### Copy only pages written since a pinned image

The source can keep a process-local change tracker for a confirmed image.
Call `pin.track_page_changes()?` before releasing the pin on the first
full image. Store that anchor with the exact base cursor and the identifier
of the authenticated image. The anchor holds no locks or database handles.

On each later capture, acquire a new pin as above. While the pin is live,
register a candidate anchor and ask for the pages since the confirmed one.

```rust
let candidate = pin.track_page_changes()?;
match pin.changes_since(&confirmed)? {
    Some(delta) => {
        // Check both cursor bindings. Read the source's encrypted pages.
        for page in delta.pages() {
            let offset = u64::from(page - 1) * u64::from(delta.page_size);
            stage_range(offset, delta.page_size)?;
        }
        stage_metadata(delta.base, delta.target, delta.file_size)?;
    }
    None => stage_full_image(&cursor)?,
}
drop(pin);
// Confirm the staged image before replacing the previous anchor.
publish_and_confirm()?;
confirmed = candidate;
```

A page number names a position in the main file. It can contain a different
row on every capture. Copy each page exactly as stored. Apply those ranges
to a private copy of the original checkpoint **before** log replay, set its
length to `file_size`, and start the new log with `target.header`. Even an
empty page list can have a new header. Never apply the delta to a receiver
that has already checkpointed a replayed log. A manifest that references
unchanged ranges of older objects can represent the same image.

Keep the old anchor until publication succeeds. On failure, discard the
candidate and retry from the old anchor. Keep only the anchors you need.
Each active anchor tracks a bitmap of distinct page numbers across all
connections and intermediate checkpoints. A write that later fails can
add extra pages. The next successful pin supplies their final bytes.

A new database instance has no history. Never reconstruct an anchor from
a serialized cursor. Start with a new full image on restart, after loss of
tracking, or when `changes_since` returns `None`. A pin or I/O error aborts
the attempt. Keep the previous confirmed image. Exclude external file
writes, replacement, and raw WAL operations for the entire tracking period.

This mechanism gives recovery at captured checkpoints plus the log suffix
that belongs to each one. For recovery inside the previous interval, save
the required log frames before the source truncates them. A delta cannot
recreate intermediate transactions.

### Expire application receipts

Use an exclusive maintenance publisher. Choose the oldest receipt still needed to verify any replica, retained backup or uncertain client outcome. When a consumer's position is unknown, keep its history. Start an explicit write transaction. Use `oldest_mvcc_commit_receipt` to find the current start and pass the exact first surviving revision and ID to `stage_mvcc_receipt_prune`. One transaction can stage a contiguous prefix of up to 512 rows per call. Roll back on any error. Record a fresh receipt for the maintenance transaction if your protocol assigns one to each commit. Commit and flush before advertising the new position.

This operation changes replicated metadata. It preserves the anchor and all later receipts. After pruning, an absent older identifier cannot establish either an aborted transaction or common ancestry. Keep the previous installation until a safe rebootstrap can be completed. Ordinary SQL cannot delete these rows.

## Follow the committed log

Call `read_mvcc_replication_log(&after, max_bytes)` with the cursor from that checkpoint or the last durably installed batch. Run this synchronous I/O off an asynchronous request loop. Keep one trusted source for each continuation, including after restart.

| Result | Consumer action |
| --- | --- |
| `Batch { end, bytes }` with data | Record both `after` and `end` with the batch length and digest. Authenticate that metadata, install the bytes at `after.offset`, and advance the saved cursor after durable installation. |
| Empty `Batch` | The consumer has reached the confirmed prefix. Keep the cursor and wait for a publication notification or poll with a delay. |
| `Unsynced { tail_bytes }` | The source has additional bytes beyond its confirmed prefix. Keep the cursor, wait for a durable writer flush, then poll again. A source controlling its own group-commit policy may explicitly call `sync_mvcc_commit_log()` on its FULL connection. |
| `LimitExceeded { required_bytes }` | The next whole transaction exceeds the budget. Retry the same cursor with the required capacity, or obtain a fresh checkpoint if it exceeds the receiver's limit. |
| `SnapshotRequired` | The source cannot continue from that exact predecessor. Obtain a new matching checkpoint and cursor. Verify the source identity and any previously served application receipt before switching a warm replica to the new generation. |
| I/O or integrity error | Keep the last confirmed cursor. Retry transient I/O. Investigate an integrity failure before serving any bytes from that transfer. |

The result enum may grow. Keep the confirmed cursor on an unrecognized result and report the unsupported response.

## Restore on a fresh disk

1. Verify the manifest and the digest of the checkpoint image in a private directory. Write the main file (for example, `orders.db`). Start its matching `orders.db-log` with the **exact bytes of `cursor.header`**, even for a checkpoint with zero transactions. Check that the cursor offset equals the header length.
2. For each batch, verify its authenticated digest and exact predecessor cursor. Check that the generation header and checkpoint transaction ID match and that the byte count ends at `end.offset`. Append the bytes in order. After an interrupted transfer, restart from the last confirmed cursor and discard any unconfirmed suffix.
3. Sync the files and staging directory. Open the isolated generation with the original encryption settings and verify the expected SQL data or application receipt. For publication, install the complete directory under a new name, atomically switch the active generation, and sync its parent directory. Keep the prior generation available while existing readers use it.
4. A restored copy can serve reads immediately after opening and recovering its log. This API exports from one source and restores into a closed database. Appending bytes to an already-open receiver does not update its in-memory rows. The bootstrap recovery routine rebuilds the MVCC clock and schema, so running it against a live database can change an existing read transaction's results. An online receiver needs a separate generation or an engine operation that preserves active readers' snapshots.

The Rust SDK recovery test opens a fresh encrypted receiver from a captured image and log, checks its SQL data and receipt, and verifies log rotation. The core tests cover short reads, torn frames and failed device syncs. [Rust SDK recovery test](../../../bindings/rust/tests/native_mvcc_replication.rs) · [Core durability tests](../../../tests/integration/mvcc/replication.rs)
