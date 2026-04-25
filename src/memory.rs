use dashmap::DashMap;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;

use crate::types::*;

macro_rules! log_debug {
    ($($arg:tt)*) => {
        #[cfg(debug_assertions)]
        println!("[DEBUG] {}", format!($($arg)*));
    };
}

macro_rules! log_warn {
    ($($arg:tt)*) => {
        println!("[WARN] {}", format!($($arg)*));
    };
}

#[derive(Clone)]
pub struct SharedMemory {
    pages: Arc<DashMap<PageId, Arc<RwLock<MemoryPage>>>>,
    local_node_id: NodeId,
    stats: Arc<RwLock<Stats>>,
    max_pages: Option<u64>,
}

impl SharedMemory {
    pub fn new(local_node_id: NodeId, max_pages: Option<u64>) -> Self {
        SharedMemory {
            pages: Arc::new(DashMap::new()),
            local_node_id,
            stats: Arc::new(RwLock::new(Stats::default())),
            max_pages,
        }
    }

    pub fn allocate_page(&self, page_id: PageId) -> Result<Arc<RwLock<MemoryPage>>> {
        if let Some(max) = self.max_pages {
            if self.pages.len() as u64 >= max {
                return Err(GlobMemError::Other("Maximum page limit reached".to_string()));
            }
        }

        let page = Arc::new(RwLock::new(MemoryPage::new(page_id)));
        self.pages.insert(page_id, page.clone());

        {
            let mut stats = self.stats.write();
            stats.total_pages = self.pages.len();
        }

        log_debug!("Allocated page {}", page_id);
        Ok(page)
    }

    pub fn get_page(&self, page_id: PageId) -> Option<Arc<RwLock<MemoryPage>>> {
        self.pages.get(&page_id).map(|entry| entry.value().clone())
    }

    pub fn get_or_create_page(&self, page_id: PageId) -> Result<Arc<RwLock<MemoryPage>>> {
        if let Some(page) = self.get_page(page_id) {
            return Ok(page);
        }
        self.allocate_page(page_id)
    }

    pub fn read_bytes(&self, addr: usize, len: usize) -> Result<Vec<u8>> {
        let start_page = PageId::from_addr(addr);
        let end_page = PageId::from_addr(addr + len - 1);
        let pages_count = end_page.as_u64() - start_page.as_u64() + 1;

        let mut result = Vec::with_capacity(len);
        let mut remaining = len;
        let mut current_addr = addr;

        for page_num in start_page.as_u64()..=end_page.as_u64() {
            let page_id = PageId::new(page_num);
            let page = self
                .get_page(page_id)
                .ok_or_else(|| GlobMemError::PageNotFound(page_id))?;

            let page_guard = page.read();

            if !page_guard.is_valid() {
                return Err(GlobMemError::PageNotFound(page_id));
            }

            let offset = current_addr % PAGE_SIZE;
            let bytes_to_read = std::cmp::min(remaining, PAGE_SIZE - offset);

            let data = page_guard
                .read(offset, bytes_to_read)
                .ok_or_else(|| GlobMemError::InvalidAddress(current_addr))?;

            result.extend_from_slice(data);
            remaining -= bytes_to_read;
            current_addr += bytes_to_read;
        }

        {
            let mut stats = self.stats.write();
            stats.pages_read += pages_count;
        }

        log_debug!("Read {} bytes at address 0x{:x}", len, addr);
        Ok(result)
    }

    pub fn write_bytes(&self, addr: usize, data: &[u8]) -> Result<()> {
        let len = data.len();
        let start_page = PageId::from_addr(addr);
        let end_page = PageId::from_addr(addr + len - 1);
        let pages_count = end_page.as_u64() - start_page.as_u64() + 1;

        let mut offset_in_data = 0;
        let mut current_addr = addr;

        for page_num in start_page.as_u64()..=end_page.as_u64() {
            let page_id = PageId::new(page_num);
            let page = self.get_or_create_page(page_id)?;

            let mut page_guard = page.write();

            let page_offset = current_addr % PAGE_SIZE;
            let bytes_to_write = std::cmp::min(len - offset_in_data, PAGE_SIZE - page_offset);

            if page_guard.state == PageState::Invalid {
                page_guard.state = PageState::Exclusive;
                page_guard.owner = Some(self.local_node_id);
            }

            let success = page_guard.write(
                page_offset,
                &data[offset_in_data..offset_in_data + bytes_to_write],
            );

            if !success {
                return Err(GlobMemError::InvalidAddress(current_addr));
            }

            page_guard.state = PageState::Modified;

            offset_in_data += bytes_to_write;
            current_addr += bytes_to_write;
        }

        {
            let mut stats = self.stats.write();
            stats.pages_written += pages_count;
        }

        log_debug!("Wrote {} bytes at address 0x{:x}", len, addr);
        Ok(())
    }

    pub fn update_page_from_remote(
        &self,
        page_id: PageId,
        data: &[u8],
        version: u64,
        state: PageState,
        owner: NodeId,
    ) -> Result<()> {
        let page = self.get_or_create_page(page_id)?;
        let mut page_guard = page.write();

        if version < page_guard.version {
            log_warn!(
                "Received outdated version {} for page {} (current: {})",
                version, page_id, page_guard.version
            );
            return Err(GlobMemError::Conflict(page_id));
        }

        if data.len() != PAGE_SIZE {
            return Err(GlobMemError::Other(format!(
                "Invalid page size: expected {}, got {}",
                PAGE_SIZE,
                data.len()
            )));
        }

        page_guard.data.copy_from_slice(data);
        page_guard.version = version;
        page_guard.state = state;
        page_guard.owner = Some(owner);
        page_guard.last_modified = std::time::SystemTime::now();

        log_debug!(
            "Updated page {} from remote (version: {}, state: {})",
            page_id, version, state
        );

        Ok(())
    }

    pub fn mark_page_shared(&self, page_id: PageId, sharer: NodeId) -> Result<()> {
        let page = self
            .get_page(page_id)
            .ok_or_else(|| GlobMemError::PageNotFound(page_id))?;

        let mut page_guard = page.write();

        if !page_guard.sharers.contains(&sharer) {
            page_guard.sharers.push(sharer);
        }

        if page_guard.state == PageState::Exclusive || page_guard.state == PageState::Modified {
            page_guard.state = PageState::Shared;
        }

        log_debug!("Marked page {} as shared with {}", page_id, sharer);
        Ok(())
    }

    pub fn invalidate_page(&self, page_id: PageId) -> Result<()> {
        let page = self
            .get_page(page_id)
            .ok_or_else(|| GlobMemError::PageNotFound(page_id))?;

        let mut page_guard = page.write();
        page_guard.state = PageState::Invalid;
        page_guard.sharers.clear();

        log_debug!("Invalidated page {}", page_id);
        Ok(())
    }

    pub fn get_page_version(&self, page_id: PageId) -> Option<u64> {
        self.get_page(page_id).map(|page| page.read().version)
    }

    pub fn get_all_pages(&self) -> HashMap<PageId, u64> {
        let mut result = HashMap::new();
        for entry in self.pages.iter() {
            let page_id = entry.key();
            let page = entry.value().read();
            if page.is_valid() {
                result.insert(*page_id, page.version);
            }
        }
        result
    }

    pub fn get_stats(&self) -> Stats {
        let stats = self.stats.read();
        Stats {
            pages_read: stats.pages_read,
            pages_written: stats.pages_written,
            pages_transferred: stats.pages_transferred,
            conflicts_resolved: stats.conflicts_resolved,
            messages_sent: stats.messages_sent,
            messages_received: stats.messages_received,
            connected_nodes: stats.connected_nodes,
            total_pages: self.pages.len(),
        }
    }

    pub fn increment_transferred(&self) {
        let mut stats = self.stats.write();
        stats.pages_transferred += 1;
    }

    pub fn increment_conflicts_resolved(&self) {
        let mut stats = self.stats.write();
        stats.conflicts_resolved += 1;
    }

    pub fn update_message_stats(&self, sent: u64, received: u64) {
        let mut stats = self.stats.write();
        stats.messages_sent += sent;
        stats.messages_received += received;
    }

    pub fn update_connected_nodes(&self, count: usize) {
        let mut stats = self.stats.write();
        stats.connected_nodes = count;
    }

    pub fn local_node_id(&self) -> NodeId {
        self.local_node_id
    }

    pub fn pages_count(&self) -> usize {
        self.pages.len()
    }
}

pub struct MemoryAddress {
    page_id: PageId,
    offset: usize,
}

impl MemoryAddress {
    pub fn from_raw(addr: usize) -> Self {
        MemoryAddress {
            page_id: PageId::from_addr(addr),
            offset: addr % PAGE_SIZE,
        }
    }

    pub fn page_id(&self) -> PageId {
        self.page_id
    }

    pub fn offset(&self) -> usize {
        self.offset
    }

    pub fn to_raw(&self) -> usize {
        self.page_id.base_addr() + self.offset
    }
}

pub fn align_up(addr: usize) -> usize {
    ((addr + PAGE_SIZE - 1) / PAGE_SIZE) * PAGE_SIZE
}

pub fn align_down(addr: usize) -> usize {
    (addr / PAGE_SIZE) * PAGE_SIZE
}

pub fn is_aligned(addr: usize) -> bool {
    addr % PAGE_SIZE == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_page_id_from_addr() {
        let page_id = PageId::from_addr(0);
        assert_eq!(page_id.as_u64(), 0);

        let page_id = PageId::from_addr(PAGE_SIZE);
        assert_eq!(page_id.as_u64(), 1);

        let page_id = PageId::from_addr(PAGE_SIZE + 100);
        assert_eq!(page_id.as_u64(), 1);
    }

    #[test]
    fn test_memory_page_read_write() {
        let mut page = MemoryPage::new(PageId::new(0));
        page.state = PageState::Exclusive;

        let data = b"Hello, World!";
        assert!(page.write(0, data));

        let read_data = page.read(0, data.len()).unwrap();
        assert_eq!(read_data, data);

        assert_eq!(page.version, 1);
    }

    #[test]
    fn test_shared_memory_allocate() {
        let node_id = NodeId::new();
        let mem = SharedMemory::new(node_id, None);

        let page_id = PageId::new(42);
        let page = mem.allocate_page(page_id).unwrap();

        assert!(mem.get_page(page_id).is_some());
        assert_eq!(mem.pages_count(), 1);
    }

    #[test]
    fn test_shared_memory_read_write() {
        let node_id = NodeId::new();
        let mem = SharedMemory::new(node_id, None);

        let addr = 100;
        let data = b"Test data for shared memory";

        mem.write_bytes(addr, data).unwrap();
        let read_back = mem.read_bytes(addr, data.len()).unwrap();

        assert_eq!(read_back, data);
    }

    #[test]
    fn test_alignment() {
        assert_eq!(align_down(0), 0);
        assert_eq!(align_down(PAGE_SIZE + 100), PAGE_SIZE);
        assert_eq!(align_up(100), PAGE_SIZE);
        assert_eq!(align_up(PAGE_SIZE), PAGE_SIZE);
        assert!(is_aligned(PAGE_SIZE));
        assert!(!is_aligned(100));
    }
}
