use dashmap::DashMap;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;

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

pub type MessageSender = mpsc::UnboundedSender<(NodeId, Message)>;
pub type MessageReceiver = mpsc::UnboundedReceiver<(NodeId, Message)>;

pub type ResponseSender = oneshot::Sender<Message>;
pub type PendingResponses = Arc<DashMap<(NodeId, u64), ResponseSender>>;

#[derive(Clone)]
pub struct NetworkManager {
    local_node_id: NodeId,
    listen_address: String,
    listen_port: u16,
    nodes: Arc<DashMap<NodeId, Arc<RwLock<NodeInfo>>>>,
    connections: Arc<DashMap<NodeId, MessageSender>>,
    message_tx: MessageSender,
    pending_responses: PendingResponses,
    request_id_counter: Arc<RwLock<u64>>,
    timeout_ms: u64,
}

impl NetworkManager {
    pub fn new(
        local_node_id: NodeId,
        listen_address: String,
        listen_port: u16,
        timeout_ms: u64,
    ) -> (Self, MessageReceiver) {
        let (message_tx, message_rx) = mpsc::unbounded_channel();

        let network = NetworkManager {
            local_node_id,
            listen_address,
            listen_port,
            nodes: Arc::new(DashMap::new()),
            connections: Arc::new(DashMap::new()),
            message_tx,
            pending_responses: Arc::new(DashMap::new()),
            request_id_counter: Arc::new(RwLock::new(0)),
            timeout_ms,
        };

        (network, message_rx)
    }

    pub async fn start(&self) -> Result<()> {
        let addr = format!("{}:{}", self.listen_address, self.listen_port);
        log_info!("Starting network manager on {}", addr);

        let listener = TcpListener::bind(&addr).await?;
        log_info!("Listening for connections on {}", addr);

        let network_clone = self.clone();

        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((socket, peer_addr)) => {
                        log_debug!("New incoming connection from {}", peer_addr);
                        let network = network_clone.clone();
                        tokio::spawn(async move {
                            if let Err(e) = network.handle_incoming_connection(socket).await {
                                log_error!("Error handling incoming connection: {}", e);
                            }
                        });
                    }
                    Err(e) => {
                        log_error!("Error accepting connection: {}", e);
                    }
                }
            }
        });

        Ok(())
    }

    async fn handle_incoming_connection(&self, socket: TcpStream) -> Result<()> {
        let peer_addr = socket.peer_addr()?;
        log_debug!("Handling incoming connection from {}", peer_addr);

        let (reader, writer) = socket.into_split();
        let (tx, rx) = mpsc::unbounded_channel();

        let network_clone = self.clone();
        let read_task = tokio::spawn(async move {
            network_clone.read_messages(reader, tx).await
        });

        let network_clone = self.clone();
        let write_task = tokio::spawn(async move {
            network_clone.write_messages(writer, rx).await
        });

        let _ = tokio::try_join!(read_task, write_task);

        Ok(())
    }

    async fn read_messages(
        &self,
        mut reader: tokio::net::tcp::OwnedReadHalf,
        tx: MessageSender,
    ) -> Result<()> {
        use tokio::io::AsyncReadExt;

        let mut length_buf = [0u8; 4];

        loop {
            match reader.read_exact(&mut length_buf).await {
                Ok(_) => {
                    let length = u32::from_be_bytes(length_buf) as usize;

                    let mut message_buf = vec![0u8; length];
                    match reader.read_exact(&mut message_buf).await {
                        Ok(_) => {
                            match serde_json::from_slice::<Message>(&message_buf) {
                                Ok(message) => {
                                    self.handle_message(message, tx.clone()).await?;
                                }
                                Err(e) => {
                                    log_warn!("Failed to deserialize message: {}", e);
                                }
                            }
                        }
                        Err(e) => {
                            log_error!("Failed to read message body: {}", e);
                            break;
                        }
                    }
                }
                Err(e) => {
                    log_debug!("Connection closed: {}", e);
                    break;
                }
            }
        }

        Ok(())
    }

    async fn write_messages(
        &self,
        mut writer: tokio::net::tcp::OwnedWriteHalf,
        mut rx: mpsc::UnboundedReceiver<(NodeId, Message)>,
    ) -> Result<()> {
        use tokio::io::AsyncWriteExt;

        while let Some((_node_id, message)) = rx.recv().await {
            match serde_json::to_vec(&message) {
                Ok(serialized) => {
                    let length = serialized.len() as u32;
                    let length_bytes = length.to_be_bytes();

                    if writer.write_all(&length_bytes).await.is_err() {
                        break;
                    }
                    if writer.write_all(&serialized).await.is_err() {
                        break;
                    }
                    if writer.flush().await.is_err() {
                        break;
                    }

                    log_debug!("Sent message: {:?}", message);
                }
                Err(e) => {
                    log_error!("Failed to serialize message: {}", e);
                }
            }
        }

        Ok(())
    }

    async fn handle_message(&self, message: Message, tx: MessageSender) -> Result<()> {
        match &message {
            Message::Hello(node_info) => {
                log_info!("Received hello from node {}", node_info.id);
                self.nodes.insert(
                    node_info.id,
                    Arc::new(RwLock::new(node_info.clone())),
                );
                self.connections.insert(node_info.id, tx.clone());

                self.message_tx
                    .send((node_info.id, message.clone()))
                    .map_err(|e| GlobMemError::Other(format!("Failed to forward message: {}", e)))?;
            }
            Message::Heartbeat(node_id) => {
                if let Some(node_entry) = self.nodes.get(node_id) {
                    let mut node = node_entry.value().write();
                    node.last_heartbeat = std::time::SystemTime::now();
                    node.status = NodeStatus::Online;
                }
            }
            _ => {
                if let Some(sender_node_id) = self.extract_sender_node_id(&message) {
                    self.message_tx
                        .send((sender_node_id, message))
                        .map_err(|e| {
                            GlobMemError::Other(format!("Failed to forward message: {}", e))
                        })?;
                }
            }
        }

        Ok(())
    }

    fn extract_sender_node_id(&self, message: &Message) -> Option<NodeId> {
        match message {
            Message::ReadRequest { requester, .. } => Some(*requester),
            Message::WriteRequest { requester, .. } => Some(*requester),
            Message::PageRequest { requester, .. } => Some(*requester),
            Message::InvalidateRequest { from_node, .. } => Some(*from_node),
            Message::InvalidateAck { from_node, .. } => Some(*from_node),
            Message::PageTransfer { from_node, .. } => Some(*from_node),
            Message::SyncRequest { from_node, .. } => Some(*from_node),
            Message::SyncResponse { from_node, .. } => Some(*from_node),
            Message::Goodbye(node_id) => Some(*node_id),
            _ => None,
        }
    }

    pub async fn connect_to_node(&self, addr: &str) -> Result<NodeId> {
        log_info!("Connecting to node at {}", addr);

        let stream = timeout(
            Duration::from_millis(self.timeout_ms),
            TcpStream::connect(addr),
        )
        .await
        .map_err(|_| GlobMemError::Timeout(format!("Connection to {} timed out", addr)))??;

        let peer_addr = stream.peer_addr()?;
        log_debug!("Connected to {}", peer_addr);

        let (reader, writer) = stream.into_split();
        let (tx, rx) = mpsc::unbounded_channel();

        let my_info = NodeInfo::new(
            self.local_node_id,
            self.listen_address.clone(),
            self.listen_port,
        );

        tx.send((NodeId::default(), Message::Hello(my_info.clone())))
            .map_err(|e| GlobMemError::Other(format!("Failed to send hello: {}", e)))?;

        let network_clone = self.clone();
        let read_task = tokio::spawn(async move {
            network_clone.read_messages(reader, tx).await
        });

        let network_clone = self.clone();
        let write_task = tokio::spawn(async move {
            network_clone.write_messages(writer, rx).await
        });

        tokio::spawn(async move {
            let _ = tokio::try_join!(read_task, write_task);
        });

        let parts: Vec<&str> = addr.split(':').collect();
        let address = parts[0].to_string();
        let port = parts.get(1).and_then(|p| p.parse().ok()).unwrap_or(DEFAULT_PORT);

        let temp_node_id = NodeId::new();
        self.nodes.insert(
            temp_node_id,
            Arc::new(RwLock::new(NodeInfo::new(temp_node_id, address, port))),
        );

        Ok(temp_node_id)
    }

    pub fn send_to_node(&self, node_id: NodeId, message: Message) -> Result<()> {
        if let Some(conn) = self.connections.get(&node_id) {
            conn.value()
                .send((node_id, message))
                .map_err(|e| GlobMemError::Other(format!("Failed to send message: {}", e)))?;
            Ok(())
        } else {
            Err(GlobMemError::NodeNotFound(node_id))
        }
    }

    pub async fn send_to_node_with_response(
        &self,
        node_id: NodeId,
        message: Message,
    ) -> Result<Message> {
        let request_id = {
            let mut counter = self.request_id_counter.write();
            *counter += 1;
            *counter
        };

        let (response_tx, response_rx) = oneshot::channel();
        self.pending_responses
            .insert((node_id, request_id), response_tx);

        self.send_to_node(node_id, message)?;

        match timeout(
            Duration::from_millis(self.timeout_ms),
            response_rx,
        )
        .await
        {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(_)) => Err(GlobMemError::Other("Response channel closed".to_string())),
            Err(_) => {
                self.pending_responses.remove(&(node_id, request_id));
                Err(GlobMemError::Timeout(format!(
                    "Timeout waiting for response from node {}",
                    node_id
                )))
            }
        }
    }

    pub fn broadcast(&self, message: Message) -> Result<usize> {
        let mut count = 0;
        for conn in self.connections.iter() {
            let node_id = conn.key();
            if let Err(e) = self.send_to_node(*node_id, message.clone()) {
                log_warn!("Failed to broadcast to node {}: {}", node_id, e);
            } else {
                count += 1;
            }
        }
        Ok(count)
    }

    pub fn get_connected_nodes(&self) -> Vec<NodeInfo> {
        let mut nodes = Vec::new();
        for entry in self.nodes.iter() {
            let node = entry.value().read();
            nodes.push(node.clone());
        }
        nodes
    }

    pub fn get_node(&self, node_id: NodeId) -> Option<NodeInfo> {
        self.nodes.get(&node_id).map(|entry| entry.value().read().clone())
    }

    pub fn update_node_status(&self, node_id: NodeId, status: NodeStatus) {
        if let Some(entry) = self.nodes.get_mut(&node_id) {
            let mut node = entry.value().write();
            node.status = status;
        }
    }

    pub fn remove_node(&self, node_id: NodeId) {
        self.nodes.remove(&node_id);
        self.connections.remove(&node_id);
        log_info!("Removed node {}", node_id);
    }

    pub fn local_node_id(&self) -> NodeId {
        self.local_node_id
    }
}

pub async fn start_heartbeat_sender(
    network: NetworkManager,
    interval_ms: u64,
) {
    let mut interval = tokio::time::interval(Duration::from_millis(interval_ms));

    loop {
        interval.tick().await;

        let message = Message::Heartbeat(network.local_node_id());
        if let Err(e) = network.broadcast(message) {
            log_debug!("Failed to send heartbeat: {}", e);
        }
    }
}

pub async fn start_dead_node_detector(
    network: NetworkManager,
    timeout_ms: u64,
    check_interval_ms: u64,
) {
    let mut interval = tokio::time::interval(Duration::from_millis(check_interval_ms));
    let timeout_duration = Duration::from_millis(timeout_ms);

    loop {
        interval.tick().await;

        let now = std::time::SystemTime::now();
        let nodes_to_remove: Vec<NodeId> = network
            .get_connected_nodes()
            .into_iter()
            .filter(|node| {
                if let Ok(duration) = now.duration_since(node.last_heartbeat) {
                    duration > timeout_duration
                } else {
                    false
                }
            })
            .map(|node| node.id)
            .collect();

        for node_id in nodes_to_remove {
            log_warn!("Node {} timed out, removing", node_id);
            network.remove_node(node_id);
        }
    }
}
