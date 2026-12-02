# Replicating an encrypted MVCC database

A backup starts with a copy of the main database file and the native log header from the same checkpoint. Subsequent batches contain complete committed transactions. With native encryption enabled, the copied pages and transaction payloads remain encrypted. The receiver needs the database key to open the restored files.

## Prepare the source

Use a file-backed MVCC database with one process owning its files, blocking checkpoints, and a VFS that implements durable file sync. Configure the export connection with `PRAGMA synchronous=FULL`. For independently durable writes, configure each writer with `synchronous=FULL` and enable `fullfsync=1` on Apple platforms. Finish external file operations, such as WAL injection, before starting a capture.

If the application explicitly groups weaker commits behind `sync_mvcc_commit_log()`, finish the group's transactions before issuing that flush on the FULL connection. Coordinate readers and checkpointing so an acknowledged revision corresponds to the flushed prefix. A failed or interrupted commit or flush can leave the outcome indeterminate. Reopen and reconcile the saved application receipt or operation ID before resubmitting a write. An empty export after an error is insufficient evidence that the write rolled back.

A busy journal-mode switch or checkpoint may be retried after the other operation finishes. `Error::JournalModeUncertain` requires dropping every statement, connection, pool and database handle for that file. Reopen, check `PRAGMA journal_mode`, and reacquire the matching checkpoint and cursor. [Journal-mode recovery](../../../docs/agent-guides/mvcc.md)

## Capture and publish a checkpoint

1. Complete a blocking `PRAGMA wal_checkpoint(TRUNCATE)` on an initialized database. Call `with_mvcc_replication_snapshot` on a dedicated connection. If an intervening transaction makes the capture busy, retry the checkpoint and capture.
2. Within the callback, copy the main file into a private staging directory or create an independent copy-on-write clone there. Save the entire supplied `MvccLogCursor`. A hard link or an open descriptor to the source retains the same mutable inode. A copy-on-write clone preserves the bytes at capture time.
3. Return from the callback as soon as the copy or clone is complete. The engine excludes new transactions and checkpoints during the callback. A full byte copy can pause a large database for the duration of local disk I/O. Reflinks shorten this interval on supported filesystems. Hash the private file and do all network transfers **after** returning.
4. Publish the complete staged image, followed by an authenticated manifest binding its digest and length, the source identity, and the result of `MvccLogCursor::to_bytes()`. Restore the cursor with `MvccLogCursor::from_bytes()` and retain all four fields (`checkpoint_txid`, `header`, `offset`, and `crc32c`). Bind any application receipt to this same boundary. Use an authenticated channel or signed manifest for each transfer. Native checksums detect damaged or mismatched bytes.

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

The Rust SDK test opens a fresh encrypted receiver from a captured image and log, checks SQL and the application receipt, and verifies rotation. The downstream recovery test also exercises a header-only restore, bounded reads, schema changes, overlapping writers, and process exit immediately after acknowledgment. [Rust SDK recovery test](../../../bindings/rust/tests/native_mvcc_replication.rs) · [Downstream encrypted recovery test](https://github.com/lilienblum/limebase/blob/aded98f4a8f48e936d9f8754c5c1e6db71efa67e/limebase/tests/native_commit_stream.rs) · [Core durability tests](../database/group_commit_sync_mode_tests.rs)
