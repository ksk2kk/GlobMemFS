use parking_lot::RwLock;
use std::sync::Arc;
use tokio::runtime::Handle;

use crate::memory::SharedMemory;
use crate::network::NetworkManager;
use crate::sync::SyncManager;
use crate::types::*;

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

pub struct GlobMemNode {
    config: Config,
    shared_memory: SharedMemory,
    network: Option<NetworkManager>,
    sync_manager: Option<SyncManager>,
    runtime_handle: Handle,
    is_running: Arc<RwLock<bool>>,
}

impl GlobMemNode {
    pub fn new(config: Config) -> Self {
        let shared_memory =
            SharedMemory::new(config.node_id, config.max_pages);

        GlobMemNode {
            config,
            shared_memory,
            network: None,
            sync_manager: None,
            runtime_handle: Handle::current(),
            is_running: Arc::new(RwLock::new(false)),
        }
    }

    pub async fn start(&mut self) -> Result<()> {
        log_info!("Starting GlobMem node: {}", self.config.node_id);

        let (network, message_rx) = NetworkManager::new(
            self.config.node_id,
            self.config.listen_address.clone(),
            self.config.listen_port,
            self.config.timeout_ms,
        );

        network.start().await?;

        let sync_manager = SyncManager::new(
            self.shared_memory.clone(),
            network.clone(),
            message_rx,
            self.config.clone(),
        );

        self.network = Some(network);
        self.sync_manager = Some(sync_manager);

        for bootstrap in &self.config.bootstrap_nodes {
            log_info!("Connecting to bootstrap node: {}", bootstrap);
            if let Err(e) = self.network.as_ref().unwrap().connect_to_node(bootstrap).await {
                log_warn!("Failed to connect to bootstrap node {}: {}", bootstrap, e);
            }
        }

        let mut sync_manager_clone = self.sync_manager.clone().unwrap();
        tokio::spawn(async move {
            if let Err(e) = sync_manager_clone.start().await {
                log_warn!("Sync manager error: {}", e);
            }
        });

        *self.is_running.write() = true;

        log_info!("GlobMem node started successfully");
        Ok(())
    }

    pub fn stop(&mut self) {
        log_info!("Stopping GlobMem node");
        *self.is_running.write() = false;

        if let Some(network) = &self.network {
            let nodes = network.get_connected_nodes();
            for node in nodes {
                let goodbye = Message::Goodbye(self.config.node_id);
                let _ = network.send_to_node(node.id, goodbye);
            }
        }
    }

    pub fn is_running(&self) -> bool {
        *self.is_running.read()
    }

    pub fn read(&self, addr: usize, len: usize) -> Result<Vec<u8>> {
        if let Some(sync_manager) = &self.sync_manager {
            self.runtime_handle.block_on(async {
                sync_manager.read_remote(addr, len).await
            })
        } else {
            self.shared_memory.read_bytes(addr, len)
        }
    }

    pub fn write(&self, addr: usize, data: &[u8]) -> Result<()> {
        if let Some(sync_manager) = &self.sync_manager {
            self.runtime_handle.block_on(async {
                sync_manager.write_remote(addr, data).await
            })
        } else {
            self.shared_memory.write_bytes(addr, data)
        }
    }

    pub fn read_local(&self, addr: usize, len: usize) -> Result<Vec<u8>> {
        self.shared_memory.read_bytes(addr, len)
    }

    pub fn write_local(&self, addr: usize, data: &[u8]) -> Result<()> {
        self.shared_memory.write_bytes(addr, data)
    }

    pub fn connect_to(&self, addr: &str) -> Result<NodeId> {
        if let Some(network) = &self.network {
            self.runtime_handle.block_on(async {
                network.connect_to_node(addr).await
            })
        } else {
            Err(GlobMemError::Other("Network not initialized".to_string()))
        }
    }

    pub fn get_connected_nodes(&self) -> Vec<NodeInfo> {
        if let Some(network) = &self.network {
            network.get_connected_nodes()
        } else {
            Vec::new()
        }
    }

    pub fn get_stats(&self) -> Stats {
        self.shared_memory.get_stats()
    }

    pub fn node_id(&self) -> NodeId {
        self.config.node_id
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn shared_memory(&self) -> &SharedMemory {
        &self.shared_memory
    }

    pub fn network(&self) -> Option<&NetworkManager> {
        self.network.as_ref()
    }
}

pub struct GlobMemNodeBuilder {
    config: Config,
}

impl GlobMemNodeBuilder {
    pub fn new() -> Self {
        GlobMemNodeBuilder {
            config: Config::default(),
        }
    }

    pub fn node_id(mut self, node_id: NodeId) -> Self {
        self.config.node_id = node_id;
        self
    }

    pub fn listen_address(mut self, address: String) -> Self {
        self.config.listen_address = address;
        self
    }

    pub fn listen_port(mut self, port: u16) -> Self {
        self.config.listen_port = port;
        self
    }

    pub fn bootstrap_nodes(mut self, nodes: Vec<String>) -> Self {
        self.config.bootstrap_nodes = nodes;
        self
    }

    pub fn add_bootstrap_node(mut self, node: String) -> Self {
        self.config.bootstrap_nodes.push(node);
        self
    }

    pub fn heartbeat_interval_ms(mut self, interval: u64) -> Self {
        self.config.heartbeat_interval_ms = interval;
        self
    }

    pub fn sync_interval_ms(mut self, interval: u64) -> Self {
        self.config.sync_interval_ms = interval;
        self
    }

    pub fn timeout_ms(mut self, timeout: u64) -> Self {
        self.config.timeout_ms = timeout;
        self
    }

    pub fn max_pages(mut self, max: u64) -> Self {
        self.config.max_pages = Some(max);
        self
    }

    pub fn build(self) -> GlobMemNode {
        GlobMemNode::new(self.config)
    }
}

impl Default for GlobMemNodeBuilder {
    fn default() -> Self {
        Self::new()
    }
}
