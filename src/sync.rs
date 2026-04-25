use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::timeout;

use crate::memory::SharedMemory;
use crate::network::{MessageReceiver, NetworkManager};
use crate::types::*;

macro_rules! log_debug {
    ($($arg:tt)*) => {
        #[cfg(debug_assertions)]
        println!("[DEBUG] {}", format!($($arg)*));
    };
}

macro_rules! log_info {
    ($($arg:tt)*) => {
        println!("[INFO] {}", format!($($arg)*));
    };
}

macro_rules! log_warn {
    ($($arg:tt)*) => {
        println!("[WARN] {}", format!($($arg)*));
    };
}

macro_rules! log_error {
    ($($arg:tt)*) => {
        eprintln!("[ERROR] {}", format!($($arg)*));
    };
}

pub struct SyncManager {
    shared_memory: SharedMemory,
    network: NetworkManager,
    message_rx: Option<MessageReceiver>,
    config: Config,
    pending_reads: Arc<RwLock<HashMap<PageId, Vec<mpsc::UnboundedSender<Result<Vec<u8>>>>>>>,
    pending_writes: Arc<RwLock<HashMap<PageId, Vec<mpsc::UnboundedSender<Result<()>>>>>>,
}

impl SyncManager {
    pub fn new(
        shared_memory: SharedMemory,
        network: NetworkManager,
        message_rx: MessageReceiver,
        config: Config,
    ) -> Self {
        SyncManager {
            shared_memory,
            network,
            message_rx: Some(message_rx),
            config,
            pending_reads: Arc::new(RwLock::new(HashMap::new())),
            pending_writes: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn start(&mut self) -> Result<()> {
        log_info!("Starting sync manager");

        let message_rx = self.message_rx.take().ok_or_else(|| {
            GlobMemError::Other("Message receiver already taken".to_string())
        })?;

        self.start_background_tasks();

        self.process_messages(message_rx).await?;

        Ok(())
    }

    fn start_background_tasks(&self) {
        let network_clone = self.network.clone();
        let heartbeat_interval = self.config.heartbeat_interval_ms;
        tokio::spawn(async move {
            crate::network::start_heartbeat_sender(network_clone, heartbeat_interval).await;
        });

        let network_clone = self.network.clone();
        let timeout_ms = self.config.timeout_ms * 3;
        let check_interval = self.config.heartbeat_interval_ms * 2;
        tokio::spawn(async move {
            crate::network::start_dead_node_detector(network_clone, timeout_ms, check_interval)
                .await;
        });

        let sync_manager_clone = self.clone();
        let sync_interval = self.config.sync_interval_ms;
        tokio::spawn(async move {
            sync_manager_clone.periodic_sync(sync_interval).await;
        });
    }

    async fn process_messages(&mut self, mut message_rx: MessageReceiver) -> Result<()> {
        log_info!("Starting message processing loop");

        while let Some((from_node_id, message)) = message_rx.recv().await {
            log_debug!("Received message from {}: {:?}", from_node_id, message);

            match message {
                Message::Hello(node_info) => {
                    self.handle_hello(from_node_id, node_info).await?;
                }
                Message::Heartbeat(_) => {}
                Message::ReadRequest { requester, page_id } => {
                    self.handle_read_request(requester, page_id).await?;
                }
                Message::ReadResponse {
                    page_id,
                    data,
                    version,
                    owner,
                } => {
                    self.handle_read_response(page_id, data, version, owner).await?;
                }
                Message::WriteRequest {
                    requester,
                    page_id,
                    data,
                    version,
                } => {
                    self.handle_write_request(requester, page_id, data, version)
                        .await?;
                }
                Message::WriteAck {
                    page_id,
                    success,
                    new_version,
                } => {
                    self.handle_write_ack(page_id, success, new_version).await?;
                }
                Message::InvalidateRequest { page_id, from_node } => {
                    self.handle_invalidate_request(page_id, from_node).await?;
                }
                Message::InvalidateAck { page_id, from_node } => {
                    self.handle_invalidate_ack(page_id, from_node).await?;
                }
                Message::PageTransfer {
                    page_id,
                    data,
                    version,
                    state,
                    from_node,
                } => {
                    self.handle_page_transfer(page_id, data, version, state, from_node)
                        .await?;
                }
                Message::PageRequest {
                    requester,
                    page_id,
                    want_exclusive,
                } => {
                    self.handle_page_request(requester, page_id, want_exclusive)
                        .await?;
                }
                Message::SyncRequest {
                    from_node,
                    known_pages,
                } => {
                    self.handle_sync_request(from_node, known_pages).await?;
                }
                Message::SyncResponse {
                    from_node,
                    updated_pages,
                    missing_pages,
                } => {
                    self.handle_sync_response(from_node, updated_pages, missing_pages)
                        .await?;
                }
                Message::Goodbye(node_id) => {
                    self.handle_goodbye(node_id).await?;
                }
            }
        }

        log_info!("Message processing loop ended");
        Ok(())
    }

    async fn handle_hello(&self, _from_node_id: NodeId, node_info: NodeInfo) -> Result<()> {
        log_info!("New node joined: {}", node_info.id);

        let my_info = NodeInfo::new(
            self.network.local_node_id(),
            self.config.listen_address.clone(),
            self.config.listen_port,
        );

        let hello_response = Message::Hello(my_info);
        if let Err(e) = self.network.send_to_node(node_info.id, hello_response) {
            log_warn!("Failed to send hello response: {}", e);
        }

        self.request_full_sync(node_info.id).await?;

        Ok(())
    }

    async fn handle_read_request(&self, requester: NodeId, page_id: PageId) -> Result<()> {
        log_debug!("Received read request for {} from {}", page_id, requester);

        if let Some(page) = self.shared_memory.get_page(page_id) {
            let page_guard = page.read();

            if page_guard.is_valid() {
                let response = Message::ReadResponse {
                    page_id,
                    data: page_guard.data.clone(),
                    version: page_guard.version,
                    owner: self.network.local_node_id(),
                };

                self.network.send_to_node(requester, response)?;

                self.shared_memory.mark_page_shared(page_id, requester)?;
            }
        }

        Ok(())
    }

    async fn handle_read_response(
        &self,
        page_id: PageId,
        data: Vec<u8>,
        version: u64,
        owner: NodeId,
    ) -> Result<()> {
        log_debug!(
            "Received read response for {} (version: {}) from {}",
            page_id, version, owner
        );

        self.shared_memory.update_page_from_remote(
            page_id,
            &data,
            version,
            PageState::Shared,
            owner,
        )?;

        self.shared_memory.increment_transferred();

        let pending_reads = self.pending_reads.write();
        if let Some(senders) = pending_reads.get(&page_id) {
            for sender in senders {
                let _ = sender.send(Ok(data.clone()));
            }
        }

        Ok(())
    }

    async fn handle_write_request(
        &self,
        requester: NodeId,
        page_id: PageId,
        data: Vec<u8>,
        version: u64,
    ) -> Result<()> {
        log_debug!(
            "Received write request for {} from {}",
            page_id, requester
        );

        let page_exists = self.shared_memory.get_page(page_id).is_some();
        let current_version = if page_exists {
            self.shared_memory.get_page_version(page_id).unwrap_or(0)
        } else {
            0
        };

        if page_exists {
            if version >= current_version {
                self.invalidate_other_copies(page_id, requester).await?;

                self.shared_memory.update_page_from_remote(
                    page_id,
                    &data,
                    version,
                    PageState::Modified,
                    requester,
                )?;

                let ack = Message::WriteAck {
                    page_id,
                    success: true,
                    new_version: version,
                };
                self.network.send_to_node(requester, ack)?;
            } else {
                log_warn!(
                    "Conflict on page {}: received version {}, current is {}",
                    page_id, version, current_version
                );

                let ack = Message::WriteAck {
                    page_id,
                    success: false,
                    new_version: current_version,
                };
                self.network.send_to_node(requester, ack)?;

                self.shared_memory.increment_conflicts_resolved();
            }
        } else {
            let page = self.shared_memory.allocate_page(page_id)?;
            let mut page_guard = page.write();
            page_guard.data = data;
            page_guard.version = version;
            page_guard.state = PageState::Modified;
            page_guard.owner = Some(requester);

            let ack = Message::WriteAck {
                page_id,
                success: true,
                new_version: version,
            };
            self.network.send_to_node(requester, ack)?;
        }

        Ok(())
    }

    async fn handle_write_ack(
        &self,
        page_id: PageId,
        success: bool,
        new_version: u64,
    ) -> Result<()> {
        log_debug!(
            "Received write ack for {}: success={}, version={}",
            page_id, success, new_version
        );

        let pending_writes = self.pending_writes.write();
        if let Some(senders) = pending_writes.get(&page_id) {
            for sender in senders {
                if success {
                    let _ = sender.send(Ok(()));
                } else {
                    let _ = sender.send(Err(GlobMemError::Conflict(page_id)));
                }
            }
        }

        Ok(())
    }

    async fn handle_invalidate_request(
        &self,
        page_id: PageId,
        from_node: NodeId,
    ) -> Result<()> {
        log_debug!("Received invalidate request for {} from {}", page_id, from_node);

        self.shared_memory.invalidate_page(page_id)?;

        let ack = Message::InvalidateAck {
            page_id,
            from_node: self.network.local_node_id(),
        };
        self.network.send_to_node(from_node, ack)?;

        Ok(())
    }

    async fn handle_invalidate_ack(&self, _page_id: PageId, _from_node: NodeId) -> Result<()> {
        log_debug!("Received invalidate ack from {}", _from_node);
        Ok(())
    }

    async fn handle_page_transfer(
        &self,
        page_id: PageId,
        data: Vec<u8>,
        version: u64,
        state: PageState,
        from_node: NodeId,
    ) -> Result<()> {
        log_debug!(
            "Received page transfer for {} from {}",
            page_id, from_node
        );

        self.shared_memory.update_page_from_remote(
            page_id,
            &data,
            version,
            state,
            from_node,
        )?;

        self.shared_memory.increment_transferred();

        Ok(())
    }

    async fn handle_page_request(
        &self,
        requester: NodeId,
        page_id: PageId,
        want_exclusive: bool,
    ) -> Result<()> {
        log_debug!(
            "Received page request for {} from {} (exclusive={})",
            page_id, requester, want_exclusive
        );

        if let Some(page) = self.shared_memory.get_page(page_id) {
            let page_guard = page.read();

            if page_guard.is_valid() {
                let new_state = if want_exclusive {
                    PageState::Exclusive
                } else {
                    PageState::Shared
                };

                let transfer = Message::PageTransfer {
                    page_id,
                    data: page_guard.data.clone(),
                    version: page_guard.version,
                    state: new_state,
                    from_node: self.network.local_node_id(),
                };

                self.network.send_to_node(requester, transfer)?;

                if want_exclusive {
                    self.shared_memory.invalidate_page(page_id)?;
                } else {
                    self.shared_memory.mark_page_shared(page_id, requester)?;
                }
            }
        }

        Ok(())
    }

    async fn handle_sync_request(
        &self,
        from_node: NodeId,
        known_pages: HashMap<PageId, u64>,
    ) -> Result<()> {
        log_debug!("Received sync request from {}", from_node);

        let my_pages = self.shared_memory.get_all_pages();

        let mut updated_pages = Vec::new();
        let mut missing_pages = Vec::new();

        for (page_id, &my_version) in &my_pages {
            match known_pages.get(page_id) {
                Some(&their_version) => {
                    if my_version > their_version {
                        if let Some(page) = self.shared_memory.get_page(*page_id) {
                            let page_guard = page.read();
                            updated_pages.push((
                                *page_id,
                                page_guard.data.clone(),
                                page_guard.version,
                            ));
                        }
                    } else if my_version < their_version {
                        missing_pages.push(*page_id);
                    }
                }
                None => {
                    if let Some(page) = self.shared_memory.get_page(*page_id) {
                        let page_guard = page.read();
                        updated_pages.push((
                            *page_id,
                            page_guard.data.clone(),
                            page_guard.version,
                        ));
                    }
                }
            }
        }

        for (page_id, _) in &known_pages {
            if !my_pages.contains_key(page_id) {
                missing_pages.push(*page_id);
            }
        }

        let response = Message::SyncResponse {
            from_node: self.network.local_node_id(),
            updated_pages,
            missing_pages,
        };

        self.network.send_to_node(from_node, response)?;

        Ok(())
    }

    async fn handle_sync_response(
        &self,
        from_node: NodeId,
        updated_pages: Vec<(PageId, Vec<u8>, u64)>,
        missing_pages: Vec<PageId>,
    ) -> Result<()> {
        log_debug!(
            "Received sync response from {}: {} updated, {} missing",
            from_node,
            updated_pages.len(),
            missing_pages.len()
        );

        for (page_id, data, version) in updated_pages {
            if let Err(e) = self.shared_memory.update_page_from_remote(
                page_id,
                &data,
                version,
                PageState::Shared,
                from_node,
            ) {
                log_warn!("Failed to update page {} from sync: {}", page_id, e);
            }
        }

        for page_id in missing_pages {
            if let Some(page) = self.shared_memory.get_page(page_id) {
                let page_guard = page.read();
                if page_guard.is_valid() {
                    let transfer = Message::PageTransfer {
                        page_id,
                        data: page_guard.data.clone(),
                        version: page_guard.version,
                        state: PageState::Shared,
                        from_node: self.network.local_node_id(),
                    };

                    if let Err(e) = self.network.send_to_node(from_node, transfer) {
                        log_warn!("Failed to transfer missing page {}: {}", page_id, e);
                    }
                }
            }
        }

        Ok(())
    }

    async fn handle_goodbye(&self, node_id: NodeId) -> Result<()> {
        log_info!("Node {} is leaving", node_id);
        self.network.remove_node(node_id);
        Ok(())
    }

    async fn invalidate_other_copies(
        &self,
        page_id: PageId,
        exclude_node: NodeId,
    ) -> Result<()> {
        if let Some(page) = self.shared_memory.get_page(page_id) {
            let page_guard = page.read();
            let sharers: Vec<NodeId> = page_guard
                .sharers
                .iter()
                .filter(|&&node| node != exclude_node)
                .cloned()
                .collect();

            drop(page_guard);

            for sharer in sharers {
                let invalidate = Message::InvalidateRequest {
                    page_id,
                    from_node: self.network.local_node_id(),
                };

                if let Err(e) = self.network.send_to_node(sharer, invalidate) {
                    log_warn!("Failed to send invalidate to {}: {}", sharer, e);
                }
            }
        }

        Ok(())
    }

    async fn request_full_sync(&self, node_id: NodeId) -> Result<()> {
        log_debug!("Requesting full sync from {}", node_id);

        let known_pages = self.shared_memory.get_all_pages();

        let request = Message::SyncRequest {
            from_node: self.network.local_node_id(),
            known_pages,
        };

        self.network.send_to_node(node_id, request)?;

        Ok(())
    }

    async fn periodic_sync(&self, interval_ms: u64) {
        let mut interval = tokio::time::interval(Duration::from_millis(interval_ms));

        loop {
            interval.tick().await;

            let nodes = self.network.get_connected_nodes();
            for node in nodes {
                if node.status == NodeStatus::Online {
                    if let Err(e) = self.request_full_sync(node.id).await {
                        log_debug!("Failed to sync with node {}: {}", node.id, e);
                    }
                }
            }

            let connected_nodes = self.network.get_connected_nodes().len();
            self.shared_memory.update_connected_nodes(connected_nodes);
        }
    }

    pub async fn read_remote(&self, addr: usize, len: usize) -> Result<Vec<u8>> {
        let start_page = PageId::from_addr(addr);
        let end_page = PageId::from_addr(addr + len - 1);

        let nodes = self.network.get_connected_nodes();
        if nodes.is_empty() {
            return Err(GlobMemError::Other("No connected nodes".to_string()));
        }

        let mut result = Vec::with_capacity(len);
        let mut remaining = len;
        let mut current_addr = addr;

        for page_num in start_page.as_u64()..=end_page.as_u64() {
            let page_id = PageId::new(page_num);

            if let Some(local_page) = self.shared_memory.get_page(page_id) {
                let page_guard = local_page.read();
                if page_guard.is_valid() {
                    let offset = current_addr % PAGE_SIZE;
                    let bytes_to_read = std::cmp::min(remaining, PAGE_SIZE - offset);

                    if let Some(data) = page_guard.read(offset, bytes_to_read) {
                        result.extend_from_slice(data);
                        remaining -= bytes_to_read;
                        current_addr += bytes_to_read;
                        continue;
                    }
                }
            }

            let (tx, mut rx) = mpsc::unbounded_channel();
            {
                let mut pending_reads = self.pending_reads.write();
                pending_reads.entry(page_id).or_insert_with(Vec::new).push(tx);
            }

            let request = Message::ReadRequest {
                requester: self.network.local_node_id(),
                page_id,
            };

            let mut success = false;
            for node in &nodes {
                if self.network.send_to_node(node.id, request.clone()).is_ok() {
                    match timeout(
                        Duration::from_millis(self.config.timeout_ms),
                        rx.recv(),
                    )
                    .await
                    {
                        Ok(Some(Ok(data))) => {
                            let offset = current_addr % PAGE_SIZE;
                            let bytes_to_read = std::cmp::min(remaining, PAGE_SIZE - offset);

                            if offset + bytes_to_read <= data.len() {
                                result.extend_from_slice(&data[offset..offset + bytes_to_read]);
                                remaining -= bytes_to_read;
                                current_addr += bytes_to_read;
                                success = true;
                                break;
                            }
                        }
                        Ok(Some(Err(e))) => {
                            log_warn!("Read error: {}", e);
                        }
                        Ok(None) => {
                            log_warn!("Read channel closed");
                        }
                        Err(_) => {
                            log_debug!("Timeout reading from node {}", node.id);
                        }
                    }
                }
            }

            {
                let mut pending_reads = self.pending_reads.write();
                pending_reads.remove(&page_id);
            }

            if !success {
                return Err(GlobMemError::PageNotFound(page_id));
            }
        }

        Ok(result)
    }

    pub async fn write_remote(&self, addr: usize, data: &[u8]) -> Result<()> {
        let len = data.len();
        let start_page = PageId::from_addr(addr);
        let end_page = PageId::from_addr(addr + len - 1);

        let nodes = self.network.get_connected_nodes();
        if nodes.is_empty() {
            return self.shared_memory.write_bytes(addr, data);
        }

        let mut offset_in_data = 0;
        let mut current_addr = addr;

        for page_num in start_page.as_u64()..=end_page.as_u64() {
            let page_id = PageId::new(page_num);
            let page_offset = current_addr % PAGE_SIZE;
            let bytes_to_write = std::cmp::min(len - offset_in_data, PAGE_SIZE - page_offset);

            let mut page_data = vec![0u8; PAGE_SIZE];

            if let Some(local_page) = self.shared_memory.get_page(page_id) {
                let page_guard = local_page.read();
                if page_guard.is_valid() {
                    page_data.copy_from_slice(&page_guard.data);
                }
            }

            page_data[page_offset..page_offset + bytes_to_write]
                .copy_from_slice(&data[offset_in_data..offset_in_data + bytes_to_write]);

            let current_version = self
                .shared_memory
                .get_page_version(page_id)
                .unwrap_or(0);

            let (tx, mut rx) = mpsc::unbounded_channel();
            {
                let mut pending_writes = self.pending_writes.write();
                pending_writes.entry(page_id).or_insert_with(Vec::new).push(tx);
            }

            let request = Message::WriteRequest {
                requester: self.network.local_node_id(),
                page_id,
                data: page_data,
                version: current_version + 1,
            };

            let mut success = false;
            for node in &nodes {
                if self.network.send_to_node(node.id, request.clone()).is_ok() {
                    match timeout(
                        Duration::from_millis(self.config.timeout_ms),
                        rx.recv(),
                    )
                    .await
                    {
                        Ok(Some(Ok(()))) => {
                            success = true;
                            break;
                        }
                        Ok(Some(Err(GlobMemError::Conflict(page_id)))) => {
                            log_warn!("Conflict on page {}, retrying", page_id);
                            continue;
                        }
                        Ok(Some(Err(e))) => {
                            log_warn!("Write error: {}", e);
                        }
                        Ok(None) => {
                            log_warn!("Write channel closed");
                        }
                        Err(_) => {
                            log_debug!("Timeout writing to node {}", node.id);
                        }
                    }
                }
            }

            {
                let mut pending_writes = self.pending_writes.write();
                pending_writes.remove(&page_id);
            }

            if !success {
                self.shared_memory
                    .write_bytes(current_addr, &data[offset_in_data..offset_in_data + bytes_to_write])?;
            }

            offset_in_data += bytes_to_write;
            current_addr += bytes_to_write;
        }

        Ok(())
    }

    pub fn shared_memory(&self) -> &SharedMemory {
        &self.shared_memory
    }

    pub fn network(&self) -> &NetworkManager {
        &self.network
    }
}

impl Clone for SyncManager {
    fn clone(&self) -> Self {
        SyncManager {
            shared_memory: self.shared_memory.clone(),
            network: self.network.clone(),
            message_rx: None,
            config: self.config.clone(),
            pending_reads: self.pending_reads.clone(),
            pending_writes: self.pending_writes.clone(),
        }
    }
}
