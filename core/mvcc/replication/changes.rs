//! Physical page changes between two pinned native checkpoints.
use super::{MvccCheckpointPin, MvccLogCursor};
use crate::sync::{Arc, Mutex, OnceLock, Weak};
use crate::{LimboError, Result};
use roaring::RoaringBitmap;

/// Tracks writes to the main image after a pinned checkpoint. This does not
/// keep the checkpoint pinned or hold the database open. Drop it when no
/// further backups will refer to that image. It cannot survive a reopen.
pub struct MvccCheckpointAnchor {
    cursor: MvccLogCursor,
    file_size: u64,
    page_size: u32,
    pages: Arc<PageSet>,
}

/// The main-file pages to copy over the exact base image, in page order.
/// Capture the bytes before releasing the target pin. Install the target
/// cursor's log header with the result before applying any later frames.
pub struct MvccCheckpointDelta<'a> {
    /// Cursor of the original pinned image, before any log replay.
    pub base: &'a MvccLogCursor,
    /// Cursor of the resulting pinned image.
    pub target: &'a MvccLogCursor,
    /// Size of each physical page in bytes.
    pub page_size: u32,
    /// Final length of the main file in bytes.
    pub file_size: u64,
    pages: RoaringBitmap,
}

impl MvccCheckpointDelta<'_> {
    /// One-based page numbers. Copy the raw bytes, including encryption
    /// metadata. A failed or repeated write can include unchanged pages.
    pub fn pages(&self) -> impl Iterator<Item = u32> + '_ {
        self.pages.iter()
    }
}

impl MvccCheckpointPin {
    /// Start tracking at this exact image. Keep the prior anchor until the
    /// new image is durable. Each live anchor owns a separate page bitmap.
    pub fn track_page_changes(&self) -> Result<MvccCheckpointAnchor> {
        let (file_size, page_size) = self.image_geometry()?;
        let pages = Arc::new(Mutex::new(RoaringBitmap::new()));
        let mut active = self
            .pager
            .checkpoint_pages()
            .active
            .get_or_init(|| Mutex::new(Vec::new()))
            .lock();
        active.retain(|entry| entry.strong_count() > 0);
        active.push(Arc::downgrade(&pages));
        Ok(MvccCheckpointAnchor {
            cursor: self.cursor.clone(),
            file_size,
            page_size,
            pages,
        })
    }

    /// Return all main-file changes since the base. Reading a delta does not
    /// consume the anchor. None requires a new full image, for example after
    /// VACUUM, a file shrink, a reopen or a different source database.
    pub fn changes_since<'a>(
        &'a self,
        base: &'a MvccCheckpointAnchor,
    ) -> Result<Option<MvccCheckpointDelta<'a>>> {
        let Some(active) = self.pager.checkpoint_pages().active.get() else {
            return Ok(None);
        };
        let tracked = Arc::downgrade(&base.pages);
        if !active.lock().iter().any(|entry| entry.ptr_eq(&tracked)) {
            return Ok(None);
        }
        let (file_size, page_size) = self.image_geometry()?;
        if page_size != base.page_size || file_size < base.file_size {
            return Ok(None);
        }
        let mut pages = base.pages.lock().clone();
        let count = (file_size / u64::from(page_size)) as u32;
        if let Some(first) = count.checked_add(1) {
            pages.remove_range(first..);
        }
        // A file can grow across holes. The receiver needs the whole new extent.
        if file_size > base.file_size {
            let old_count = (base.file_size / u64::from(page_size)) as u32;
            pages.insert_range(old_count + 1..=count);
        }
        Ok(Some(MvccCheckpointDelta {
            base: &base.cursor,
            target: &self.cursor,
            page_size,
            file_size,
            pages,
        }))
    }

    fn image_geometry(&self) -> Result<(u64, u32)> {
        let size = self.pager.db_file.size()?;
        let page_size = self.pager.get_page_size().ok_or(LimboError::Busy)?.get();
        if size == 0
            || !size.is_multiple_of(u64::from(page_size))
            || size / u64::from(page_size) > u64::from(u32::MAX)
        {
            return Err(LimboError::Corrupt(
                "invalid checkpoint image length".into(),
            ));
        }
        Ok((size, page_size))
    }
}

/// The pager state is shared by all connections to one open database.
/// Ordinary databases never allocate the registry or take its lock.
#[derive(Default)]
pub(crate) struct CheckpointPages {
    active: OnceLock<Mutex<Vec<Weak<PageSet>>>>,
}

type PageSet = Mutex<RoaringBitmap>;

impl CheckpointPages {
    pub(crate) fn record(&self, frames: &[(u64, u64)]) {
        let Some(active) = self.active.get() else {
            return;
        };
        active.lock().retain(|entry| {
            let Some(pages) = entry.upgrade() else {
                return false;
            };
            let mut pages = pages.lock();
            for &(page, _) in frames {
                // Never let an invalid page identifier alias a tracked page.
                let Ok(page) = u32::try_from(page) else {
                    return false;
                };
                if page == 0 {
                    return false;
                }
                pages.insert(page);
            }
            true
        });
    }

    pub(crate) fn invalidate(&self) {
        if let Some(active) = self.active.get() {
            active.lock().clear();
        }
    }
}
