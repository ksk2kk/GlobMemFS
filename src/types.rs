use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use uuid::Uuid;

pub const PAGE_SIZE: usize = 4096;
pub const DEFAULT_PORT: u16 = 8765;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct NodeId(Uuid);

impl NodeId {
    pub fn new() -> Self {
        NodeId(Uuid::new_v4())
    }

    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        NodeId(Uuid::from_bytes(bytes))
    }

    pub fn as_bytes(&self) -> &[u8; 16] {
        self.0.as_bytes()
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.to_string().split('-').next().unwrap())
    }
}

impl Default for NodeId {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PageId(u64);

impl PageId {
    pub fn new(id: u64) -> Self {
        PageId(id)
    }

    pub fn from_addr(addr: usize) -> Self {
        PageId((addr / PAGE_SIZE) as u64)
    }

    pub fn as_u64(&self) -> u64 {
        self.0
    }

    pub fn base_addr(&self) -> usize {
        (self.0 as usize) * PAGE_SIZE
    }
}

impl fmt::Display for PageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Page#{:08x}", self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PageState {
    Invalid,
    Shared,
    Exclusive,
    Modified,
}

impl fmt::Display for PageState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PageState::Invalid => write!(f, "Invalid"),
            PageState::Shared => write!(f, "Shared"),
            PageState::Exclusive => write!(f, "Exclusive"),
            PageState::Modified => write!(f, "Modified"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryPage {
    pub id: PageId,
    pub data: Vec<u8>,
    pub version: u64,
    pub state: PageState,
    pub owner: Option<NodeId>,
    pub sharers: Vec<NodeId>,
    pub last_modified: std::time::SystemTime,
}

impl MemoryPage {
    pub fn new(id: PageId) -> Self {
        MemoryPage {
            id,
            data: vec![0u8; PAGE_SIZE],
            version: 0,
            state: PageState::Invalid,
            owner: None,
            sharers: Vec::new(),
            last_modified: std::time::SystemTime::now(),
        }
    }

    pub fn read(&self, offset: usize, len: usize) -> Option<&[u8]> {
        if offset + len > self.data.len() {
            return None;
        }
        Some(&self.data[offset..offset + len])
    }

    pub fn write(&mut self, offset: usize, data: &[u8]) -> bool {
        if offset + data.len() > self.data.len() {
            return false;
        }
        self.data[offset..offset + data.len()].copy_from_slice(data);
        self.version += 1;
        self.last_modified = std::time::SystemTime::now();
        true
    }

    pub fn is_valid(&self) -> bool {
        self.state != PageState::Invalid
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInfo {
    pub id: NodeId,
    pub address: String,
    pub port: u16,
    pub last_heartbeat: std::time::SystemTime,
    pub status: NodeStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeStatus {
    Online,
    Offline,
    Connecting,
}

impl fmt::Display for NodeStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NodeStatus::Online => write!(f, "Online"),
            NodeStatus::Offline => write!(f, "Offline"),
            NodeStatus::Connecting => write!(f, "Connecting"),
        }
    }
}

impl NodeInfo {
    pub fn new(id: NodeId, address: String, port: u16) -> Self {
        NodeInfo {
            id,
            address,
            port,
            last_heartbeat: std::time::SystemTime::now(),
            status: NodeStatus::Connecting,
        }
    }

    pub fn addr_string(&self) -> String {
        format!("{}:{}", self.address, self.port)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Message {
    Hello(NodeInfo),
    Heartbeat(NodeId),
    ReadRequest {
        requester: NodeId,
        page_id: PageId,
    },
    ReadResponse {
        page_id: PageId,
        data: Vec<u8>,
        version: u64,
        owner: NodeId,
    },
    WriteRequest {
        requester: NodeId,
        page_id: PageId,
        data: Vec<u8>,
        version: u64,
    },
    WriteAck {
        page_id: PageId,
        success: bool,
        new_version: u64,
    },
    InvalidateRequest {
        page_id: PageId,
        from_node: NodeId,
    },
    InvalidateAck {
        page_id: PageId,
        from_node: NodeId,
    },
    PageTransfer {
        page_id: PageId,
        data: Vec<u8>,
        version: u64,
        state: PageState,
        from_node: NodeId,
    },
    PageRequest {
        requester: NodeId,
        page_id: PageId,
        want_exclusive: bool,
    },
    SyncRequest {
        from_node: NodeId,
        known_pages: HashMap<PageId, u64>,
    },
    SyncResponse {
        from_node: NodeId,
        updated_pages: Vec<(PageId, Vec<u8>, u64)>,
        missing_pages: Vec<PageId>,
    },
    Goodbye(NodeId),
}

#[derive(Debug, thiserror::Error)]
pub enum GlobMemError {
    #[error("Network error: {0}")]
    Network(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("Page not found: {0}")]
    PageNotFound(PageId),

    #[error("Invalid address: {0}")]
    InvalidAddress(usize),

    #[error("Node not found: {0}")]
    NodeNotFound(NodeId),

    #[error("Timeout: {0}")]
    Timeout(String),

    #[error("Conflict detected on page {0}")]
    Conflict(PageId),

    #[error("Permission denied: {0}")]
    PermissionDenied(String),

    #[error("Other error: {0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, GlobMemError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub node_id: NodeId,
    pub listen_address: String,
    pub listen_port: u16,
    pub bootstrap_nodes: Vec<String>,
    pub heartbeat_interval_ms: u64,
    pub sync_interval_ms: u64,
    pub timeout_ms: u64,
    pub max_pages: Option<u64>,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            node_id: NodeId::new(),
            listen_address: "0.0.0.0".to_string(),
            listen_port: DEFAULT_PORT,
            bootstrap_nodes: Vec::new(),
            heartbeat_interval_ms: 1000,
            sync_interval_ms: 5000,
            timeout_ms: 5000,
            max_pages: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Stats {
    pub pages_read: u64,
    pub pages_written: u64,
    pub pages_transferred: u64,
    pub conflicts_resolved: u64,
    pub messages_sent: u64,
    pub messages_received: u64,
    pub connected_nodes: usize,
    pub total_pages: usize,
}

impl Default for Stats {
    fn default() -> Self {
        Stats {
            pages_read: 0,
            pages_written: 0,
            pages_transferred: 0,
            conflicts_resolved: 0,
            messages_sent: 0,
            messages_received: 0,
            connected_nodes: 0,
            total_pages: 0,
        }
    }
}
