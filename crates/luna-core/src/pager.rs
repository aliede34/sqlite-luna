use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

pub const PAGE_SIZE: usize = 4096;
pub const PAGE_MAGIC: [u8; 4] = *b"LUNA";
pub const PAGE_HEADER_SIZE: usize = 17;
const SLOT_SIZE: usize = 4;

// Header byte offsets:
// 0..4   : magic ("LUNA")
// 4..8   : page_id (u32 LE)
// 8      : page_type (u8: 0 = Free, 1 = Data, 2 = Index)
// 9..11  : slot_count (u16 LE)
// 11..13 : free_offset (u16 LE)
// 13..17 : checksum (u32 LE, IEEE CRC32 with checksum field zeroed)
const MAGIC_OFFSET: usize = 0;
const PAGE_ID_OFFSET: usize = 4;
const PAGE_TYPE_OFFSET: usize = 8;
const SLOT_COUNT_OFFSET: usize = 9;
const FREE_OFFSET_OFFSET: usize = 11;
const CHECKSUM_OFFSET: usize = 13;

pub const PAGE_TYPE_FREE: u8 = 0;
pub const PAGE_TYPE_DATA: u8 = 1;
pub const PAGE_TYPE_INDEX: u8 = 2;

fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    pub data: [u8; PAGE_SIZE],
}

impl Page {
    pub fn new(page_id: u32, page_type: u8) -> Self {
        let mut page = Self {
            data: [0u8; PAGE_SIZE],
        };
        page.data[MAGIC_OFFSET..MAGIC_OFFSET + 4].copy_from_slice(&PAGE_MAGIC);
        page.set_page_id(page_id);
        page.set_page_type(page_type);
        page.set_slot_count(0);
        page.set_free_offset(PAGE_SIZE as u16);
        page.seal_checksum();
        page
    }

    pub fn magic(&self) -> &[u8] {
        &self.data[MAGIC_OFFSET..MAGIC_OFFSET + 4]
    }

    pub fn page_id(&self) -> u32 {
        u32::from_le_bytes(
            self.data[PAGE_ID_OFFSET..PAGE_ID_OFFSET + 4]
                .try_into()
                .unwrap(),
        )
    }

    pub fn set_page_id(&mut self, page_id: u32) {
        self.data[PAGE_ID_OFFSET..PAGE_ID_OFFSET + 4].copy_from_slice(&page_id.to_le_bytes());
    }

    pub fn page_type(&self) -> u8 {
        self.data[PAGE_TYPE_OFFSET]
    }

    pub fn set_page_type(&mut self, page_type: u8) {
        self.data[PAGE_TYPE_OFFSET] = page_type;
    }

    pub fn slot_count(&self) -> u16 {
        u16::from_le_bytes(
            self.data[SLOT_COUNT_OFFSET..SLOT_COUNT_OFFSET + 2]
                .try_into()
                .unwrap(),
        )
    }

    fn set_slot_count(&mut self, count: u16) {
        self.data[SLOT_COUNT_OFFSET..SLOT_COUNT_OFFSET + 2].copy_from_slice(&count.to_le_bytes());
    }

    pub fn free_offset(&self) -> u16 {
        u16::from_le_bytes(
            self.data[FREE_OFFSET_OFFSET..FREE_OFFSET_OFFSET + 2]
                .try_into()
                .unwrap(),
        )
    }

    fn set_free_offset(&mut self, offset: u16) {
        self.data[FREE_OFFSET_OFFSET..FREE_OFFSET_OFFSET + 2]
            .copy_from_slice(&offset.to_le_bytes());
    }

    pub fn checksum(&self) -> u32 {
        u32::from_le_bytes(
            self.data[CHECKSUM_OFFSET..CHECKSUM_OFFSET + 4]
                .try_into()
                .unwrap(),
        )
    }

    fn read_slot(&self, slot_id: u16) -> Option<(u16, u16)> {
        if slot_id >= self.slot_count() {
            return None;
        }
        let pos = PAGE_HEADER_SIZE.checked_add((slot_id as usize).checked_mul(SLOT_SIZE)?)?;
        if pos.checked_add(SLOT_SIZE)? > PAGE_SIZE {
            return None;
        }
        let offset = u16::from_le_bytes(self.data[pos..pos + 2].try_into().unwrap());
        let len = u16::from_le_bytes(self.data[pos + 2..pos + 4].try_into().unwrap());
        Some((offset, len))
    }

    fn write_slot(&mut self, slot_id: u16, offset: u16, len: u16) {
        let pos = PAGE_HEADER_SIZE + (slot_id as usize) * SLOT_SIZE;
        if pos + SLOT_SIZE > PAGE_SIZE {
            return;
        }
        self.data[pos..pos + 2].copy_from_slice(&offset.to_le_bytes());
        self.data[pos + 2..pos + 4].copy_from_slice(&len.to_le_bytes());
    }

    pub fn free_space(&self) -> usize {
        let dir_end = PAGE_HEADER_SIZE + (self.slot_count() as usize) * SLOT_SIZE;
        let free_off = self.free_offset() as usize;
        free_off.saturating_sub(dir_end)
    }

    pub fn insert_tuple(&mut self, data: &[u8]) -> Result<u16, String> {
        if data.len() > PAGE_SIZE - PAGE_HEADER_SIZE - SLOT_SIZE {
            return Err(format!(
                "Tuple size {} exceeds maximum page payload",
                data.len()
            ));
        }

        let slot_count = self.slot_count();
        let free_off = self.free_offset() as usize;
        let dir_end = PAGE_HEADER_SIZE + (slot_count as usize) * SLOT_SIZE;

        if free_off < dir_end || free_off > PAGE_SIZE {
            return Err("Corrupted page free_offset".into());
        }

        // Reuse a deleted tombstone slot if one exists.
        let mut reuse_slot = None;
        for sid in 0..slot_count {
            if let Some((off, _)) = self.read_slot(sid) {
                if off == 0 {
                    reuse_slot = Some(sid);
                    break;
                }
            }
        }

        let needed = if reuse_slot.is_some() {
            data.len()
        } else {
            SLOT_SIZE + data.len()
        };

        if free_off - dir_end < needed {
            return Err(format!(
                "Not enough free space on page {} (needed {}, available {})",
                self.page_id(),
                needed,
                free_off - dir_end
            ));
        }

        let new_free = free_off - data.len();
        self.data[new_free..free_off].copy_from_slice(data);
        self.set_free_offset(new_free as u16);

        let slot_id = match reuse_slot {
            Some(sid) => {
                self.write_slot(sid, new_free as u16, data.len() as u16);
                sid
            }
            None => {
                let sid = slot_count;
                self.set_slot_count(slot_count + 1);
                self.write_slot(sid, new_free as u16, data.len() as u16);
                sid
            }
        };

        Ok(slot_id)
    }

    pub fn get_tuple(&self, slot_id: u16) -> Option<&[u8]> {
        let (offset, len) = self.read_slot(slot_id)?;
        if offset == 0 {
            return None;
        }
        let start = offset as usize;
        let end = start.checked_add(len as usize)?;
        if start < PAGE_HEADER_SIZE || end > PAGE_SIZE {
            return None;
        }
        Some(&self.data[start..end])
    }

    pub fn delete_tuple(&mut self, slot_id: u16) -> bool {
        let Some((offset, _len)) = self.read_slot(slot_id) else {
            return false;
        };
        if offset == 0 {
            return false;
        }
        self.write_slot(slot_id, 0, 0);
        true
    }

    pub fn seal_checksum(&mut self) {
        self.data[CHECKSUM_OFFSET..CHECKSUM_OFFSET + 4].copy_from_slice(&[0u8; 4]);
        let crc = crc32_ieee(&self.data);
        self.data[CHECKSUM_OFFSET..CHECKSUM_OFFSET + 4].copy_from_slice(&crc.to_le_bytes());
    }

    pub fn verify_checksum(&self) -> Result<(), String> {
        if self.magic() != PAGE_MAGIC {
            return Err(format!(
                "Invalid page magic on page {}: {:?}",
                self.page_id(),
                self.magic()
            ));
        }
        let expected = self.checksum();
        let mut buf = self.data;
        buf[CHECKSUM_OFFSET..CHECKSUM_OFFSET + 4].copy_from_slice(&[0u8; 4]);
        let actual = crc32_ieee(&buf);
        if expected != actual {
            return Err(format!(
                "Page {} checksum mismatch: expected {:08x}, got {:08x}",
                self.page_id(),
                expected,
                actual
            ));
        }
        Ok(())
    }
}

pub struct Pager {
    file: File,
    num_pages: u32,
}

impl Pager {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, String> {
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let file = opts
            .open(path.as_ref())
            .map_err(|e| format!("Failed to open pager file: {}", e))?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if let Ok(meta) = file.metadata() {
                let mut perms = meta.permissions();
                perms.set_mode(0o600);
                let _ = std::fs::set_permissions(path.as_ref(), perms);
            }
        }

        let len = file
            .metadata()
            .map_err(|e| format!("Failed to stat pager file: {}", e))?
            .len();
        if len % (PAGE_SIZE as u64) != 0 {
            return Err(format!(
                "Corrupted database file: length {} is not a multiple of PAGE_SIZE ({})",
                len, PAGE_SIZE
            ));
        }
        let num_pages = u32::try_from(len / (PAGE_SIZE as u64))
            .map_err(|_| "Database exceeds u32 page limit".to_string())?;

        Ok(Self { file, num_pages })
    }

    pub fn page_count(&self) -> u32 {
        self.num_pages
    }

    pub fn allocate_page(&mut self) -> Result<u32, String> {
        let page_id = self.num_pages;
        let mut page = Page::new(page_id, PAGE_TYPE_DATA);
        self.write_page(&mut page)?;
        Ok(page_id)
    }

    pub fn read_page(&mut self, page_id: u32) -> Result<Page, String> {
        if page_id >= self.num_pages {
            return Err(format!(
                "Page {} out of bounds (page_count = {})",
                page_id, self.num_pages
            ));
        }
        let offset = (page_id as u64) * (PAGE_SIZE as u64);
        self.file
            .seek(SeekFrom::Start(offset))
            .map_err(|e| format!("Seek failed for page {}: {}", page_id, e))?;

        let mut page = Page {
            data: [0u8; PAGE_SIZE],
        };
        self.file
            .read_exact(&mut page.data)
            .map_err(|e| format!("Read failed for page {}: {}", page_id, e))?;

        page.verify_checksum()?;
        if page.page_id() != page_id {
            return Err(format!(
                "Page ID mismatch: expected {}, got {}",
                page_id,
                page.page_id()
            ));
        }
        Ok(page)
    }

    pub fn write_page(&mut self, page: &mut Page) -> Result<(), String> {
        let page_id = page.page_id();
        if page_id > self.num_pages {
            return Err(format!(
                "Cannot write non-contiguous page {} (page_count = {})",
                page_id, self.num_pages
            ));
        }
        page.seal_checksum();
        let offset = (page_id as u64) * (PAGE_SIZE as u64);
        self.file
            .seek(SeekFrom::Start(offset))
            .map_err(|e| format!("Seek failed for page {}: {}", page_id, e))?;
        self.file
            .write_all(&page.data)
            .map_err(|e| format!("Write failed for page {}: {}", page_id, e))?;
        self.file
            .sync_data()
            .map_err(|e| format!("sync_data failed for page {}: {}", page_id, e))?;

        if page_id == self.num_pages {
            self.num_pages += 1;
        }
        Ok(())
    }
}

struct BufferFrame {
    page: Page,
    dirty: bool,
}

pub struct BufferPool {
    pager: Pager,
    capacity: usize,
    frames: HashMap<u32, BufferFrame>,
    lru: VecDeque<u32>,
}

impl BufferPool {
    pub fn new(pager: Pager, capacity: usize) -> Self {
        Self {
            pager,
            capacity: capacity.max(1),
            frames: HashMap::new(),
            lru: VecDeque::new(),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn cached_count(&self) -> usize {
        self.frames.len()
    }

    pub fn contains_page(&self, page_id: u32) -> bool {
        self.frames.contains_key(&page_id)
    }

    pub fn page_count(&self) -> u32 {
        self.pager.page_count()
    }

    pub fn allocate_page(&mut self) -> Result<u32, String> {
        self.pager.allocate_page()
    }

    fn touch_lru(&mut self, page_id: u32) {
        if let Some(pos) = self.lru.iter().position(|&id| id == page_id) {
            self.lru.remove(pos);
        }
        self.lru.push_back(page_id);
    }

    pub fn fetch_page(&mut self, page_id: u32) -> Result<&mut Page, String> {
        if self.frames.contains_key(&page_id) {
            self.touch_lru(page_id);
            return Ok(&mut self.frames.get_mut(&page_id).unwrap().page);
        }

        if self.frames.len() >= self.capacity {
            let victim_id = self
                .lru
                .front()
                .copied()
                .ok_or_else(|| "BufferPool LRU queue empty during eviction".to_string())?;
            if let Some(victim) = self.frames.get_mut(&victim_id) {
                if victim.dirty {
                    self.pager.write_page(&mut victim.page)?;
                    victim.dirty = false;
                }
            }
            self.lru.pop_front();
            self.frames.remove(&victim_id);
        }

        let page = self.pager.read_page(page_id)?;
        self.frames
            .insert(page_id, BufferFrame { page, dirty: false });
        self.lru.push_back(page_id);
        Ok(&mut self.frames.get_mut(&page_id).unwrap().page)
    }

    pub fn mark_dirty(&mut self, page_id: u32) {
        if let Some(frame) = self.frames.get_mut(&page_id) {
            frame.dirty = true;
        }
    }

    pub fn flush_all(&mut self) -> Result<(), String> {
        let mut dirty_ids: Vec<u32> = self
            .frames
            .iter()
            .filter_map(|(&id, f)| if f.dirty { Some(id) } else { None })
            .collect();
        dirty_ids.sort_unstable();
        for id in dirty_ids {
            if let Some(frame) = self.frames.get_mut(&id) {
                self.pager.write_page(&mut frame.page)?;
                frame.dirty = false;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_db_path(name: &str) -> PathBuf {
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "luna_pager_{}_{}_{}.db",
            name,
            std::process::id(),
            seq
        ))
    }

    #[test]
    fn test_page_slotted_tuples_insert_get_delete_and_full() {
        assert_eq!(std::mem::size_of::<Page>(), PAGE_SIZE);
        let mut page = Page::new(0, PAGE_TYPE_DATA);
        assert_eq!(page.magic(), b"LUNA");
        assert_eq!(page.page_id(), 0);
        assert_eq!(page.page_type(), PAGE_TYPE_DATA);
        assert_eq!(page.slot_count(), 0);
        assert_eq!(page.free_offset(), PAGE_SIZE as u16);
        assert!(page.verify_checksum().is_ok());

        let s0 = page.insert_tuple(b"hello").expect("insert 0");
        let s1 = page.insert_tuple(b"world!").expect("insert 1");
        let s2 = page.insert_tuple(b"").expect("insert empty");
        assert_eq!(s0, 0);
        assert_eq!(s1, 1);
        assert_eq!(s2, 2);
        assert_eq!(page.slot_count(), 3);

        assert_eq!(page.get_tuple(s0), Some(b"hello".as_slice()));
        assert_eq!(page.get_tuple(s1), Some(b"world!".as_slice()));
        assert_eq!(page.get_tuple(s2), Some(b"".as_slice()));
        assert_eq!(page.get_tuple(99), None);

        assert!(page.delete_tuple(s1));
        assert!(!page.delete_tuple(s1));
        assert_eq!(page.get_tuple(s1), None);

        // Reusing deleted slot 1
        let s_reused = page.insert_tuple(b"reused_slot").expect("reuse slot");
        assert_eq!(s_reused, s1);
        assert_eq!(page.slot_count(), 3);
        assert_eq!(page.get_tuple(s1), Some(b"reused_slot".as_slice()));

        // Oversized tuple rejected
        let big = vec![0xABu8; PAGE_SIZE];
        assert!(page.insert_tuple(&big).is_err());

        // Fill remaining space until full
        let chunk = [0x42u8; 500];
        let mut inserted = 0;
        while page.insert_tuple(&chunk).is_ok() {
            inserted += 1;
        }
        assert!(inserted > 0);
        assert!(page.free_space() < 500 + SLOT_SIZE);
    }

    #[test]
    fn test_page_crc32_corruption_detection() {
        let mut page = Page::new(7, PAGE_TYPE_INDEX);
        page.insert_tuple(b"index_entry_1").unwrap();
        page.seal_checksum();
        assert!(page.verify_checksum().is_ok());

        // Flip a single bit in payload
        page.data[PAGE_SIZE - 1] ^= 0x01;
        let err = page.verify_checksum().unwrap_err();
        assert!(err.contains("checksum mismatch"));

        // Restore bit, corrupt magic
        page.data[PAGE_SIZE - 1] ^= 0x01;
        assert!(page.verify_checksum().is_ok());
        page.data[0] = b'X';
        let err_magic = page.verify_checksum().unwrap_err();
        assert!(err_magic.contains("Invalid page magic"));
    }

    #[test]
    fn test_pager_persistence_and_corruption_across_reopen() {
        let path = temp_db_path("persist");
        let _ = std::fs::remove_file(&path);

        {
            let mut pager = Pager::open(&path).expect("open pager");
            assert_eq!(pager.page_count(), 0);
            let p0 = pager.allocate_page().unwrap();
            let p1 = pager.allocate_page().unwrap();
            assert_eq!(p0, 0);
            assert_eq!(p1, 1);
            assert_eq!(pager.page_count(), 2);

            let mut page1 = pager.read_page(p1).unwrap();
            page1.insert_tuple(b"persisted_row_1").unwrap();
            page1.insert_tuple(b"persisted_row_2").unwrap();
            pager.write_page(&mut page1).unwrap();
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Reopen and verify persisted data
        {
            let mut pager = Pager::open(&path).expect("reopen pager");
            assert_eq!(pager.page_count(), 2);
            let page1 = pager.read_page(1).unwrap();
            assert_eq!(page1.get_tuple(0), Some(b"persisted_row_1".as_slice()));
            assert_eq!(page1.get_tuple(1), Some(b"persisted_row_2".as_slice()));
        }

        // Corrupt a byte on disk in page 1 and verify read_page rejects it
        {
            let mut bytes = std::fs::read(&path).unwrap();
            bytes[PAGE_SIZE + 100] ^= 0xFF;
            std::fs::write(&path, &bytes).unwrap();

            let mut pager = Pager::open(&path).expect("reopen corrupted");
            assert!(pager.read_page(0).is_ok());
            assert!(pager.read_page(1).is_err());
        }

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn test_buffer_pool_lru_eviction_and_dirty_flush() {
        let path = temp_db_path("lru");
        let _ = std::fs::remove_file(&path);

        {
            let pager = Pager::open(&path).unwrap();
            let mut pool = BufferPool::new(pager, 2);

            let p0 = pool.allocate_page().unwrap();
            let p1 = pool.allocate_page().unwrap();
            let p2 = pool.allocate_page().unwrap();
            assert_eq!(pool.page_count(), 3);

            // Fetch p0 and p1, mark p0 dirty
            {
                let page0 = pool.fetch_page(p0).unwrap();
                page0.insert_tuple(b"val_0").unwrap();
            }
            pool.mark_dirty(p0);

            {
                let page1 = pool.fetch_page(p1).unwrap();
                page1.insert_tuple(b"val_1").unwrap();
            }
            pool.mark_dirty(p1);

            assert_eq!(pool.cached_count(), 2);

            // Touch p0 so p1 becomes LRU
            pool.fetch_page(p0).unwrap();

            // Fetch p2 -> should evict p1 (and flush p1's dirty data to disk!)
            {
                let page2 = pool.fetch_page(p2).unwrap();
                page2.insert_tuple(b"val_2").unwrap();
            }
            pool.mark_dirty(p2);

            assert_eq!(pool.cached_count(), 2);
            assert!(pool.contains_page(p0));
            assert!(!pool.contains_page(p1));
            assert!(pool.contains_page(p2));

            pool.flush_all().unwrap();
        }

        // Reopen and verify all 3 pages (both evicted-dirty p1 and flushed p0, p2) persisted
        {
            let mut pager = Pager::open(&path).unwrap();
            assert_eq!(
                pager.read_page(0).unwrap().get_tuple(0),
                Some(b"val_0".as_slice())
            );
            assert_eq!(
                pager.read_page(1).unwrap().get_tuple(0),
                Some(b"val_1".as_slice())
            );
            assert_eq!(
                pager.read_page(2).unwrap().get_tuple(0),
                Some(b"val_2".as_slice())
            );
        }

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn test_corrupted_slot_count_does_not_panic() {
        let mut page = Page::new(0, PAGE_TYPE_DATA);
        page.set_slot_count(u16::MAX);
        assert_eq!(page.get_tuple(2000), None);
        assert!(!page.delete_tuple(2000));
    }
}
