use std::env;

use crate::node::GlobMemNode;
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

macro_rules! log_error {
    ($($arg:tt)*) => {
        eprintln!("[ERROR] {}", format!($($arg)*));
    };
}

#[derive(Debug, Clone)]
pub enum CliCommand {
    Start {
        address: String,
        port: u16,
        bootstrap: Vec<String>,
        node_id: Option<String>,
        heartbeat: u64,
        sync_interval: u64,
        timeout: u64,
        max_pages: Option<u64>,
    },
    Demo {
        address: String,
        port: u16,
        connect_to: Option<String>,
        iterations: u32,
    },
    Test {
        test_type: String,
    },
    Help,
}

impl Default for CliCommand {
    fn default() -> Self {
        CliCommand::Help
    }
}

pub fn parse_args() -> Result<CliCommand> {
    let args: Vec<String> = env::args().collect();
    
    if args.len() < 2 {
        return Ok(CliCommand::Help);
    }

    match args[1].as_str() {
        "start" => parse_start_command(&args[2..]),
        "demo" => parse_demo_command(&args[2..]),
        "test" => parse_test_command(&args[2..]),
        "help" | "--help" | "-h" => Ok(CliCommand::Help),
        cmd => Err(GlobMemError::Other(format!(
            "Unknown command: {}. Use 'start', 'demo', 'test', or 'help'",
            cmd
        ))),
    }
}

fn parse_start_command(args: &[String]) -> Result<CliCommand> {
    let mut address = "0.0.0.0".to_string();
    let mut port = DEFAULT_PORT;
    let mut bootstrap = Vec::new();
    let mut node_id = None;
    let mut heartbeat = 1000;
    let mut sync_interval = 5000;
    let mut timeout = 5000;
    let mut max_pages = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--address" | "-a" => {
                i += 1;
                if i < args.len() {
                    address = args[i].clone();
                }
            }
            "--port" | "-p" => {
                i += 1;
                if i < args.len() {
                    port = args[i].parse().unwrap_or(DEFAULT_PORT);
                }
            }
            "--bootstrap" | "-b" => {
                i += 1;
                if i < args.len() {
                    bootstrap.push(args[i].clone());
                }
            }
            "--node-id" => {
                i += 1;
                if i < args.len() {
                    node_id = Some(args[i].clone());
                }
            }
            "--heartbeat" => {
                i += 1;
                if i < args.len() {
                    heartbeat = args[i].parse().unwrap_or(1000);
                }
            }
            "--sync-interval" => {
                i += 1;
                if i < args.len() {
                    sync_interval = args[i].parse().unwrap_or(5000);
                }
            }
            "--timeout" => {
                i += 1;
                if i < args.len() {
                    timeout = args[i].parse().unwrap_or(5000);
                }
            }
            "--max-pages" => {
                i += 1;
                if i < args.len() {
                    max_pages = Some(args[i].parse().unwrap_or(1000000));
                }
            }
            _ => {}
        }
        i += 1;
    }

    Ok(CliCommand::Start {
        address,
        port,
        bootstrap,
        node_id,
        heartbeat,
        sync_interval,
        timeout,
        max_pages,
    })
}

fn parse_demo_command(args: &[String]) -> Result<CliCommand> {
    let mut address = "0.0.0.0".to_string();
    let mut port = DEFAULT_PORT;
    let mut connect_to = None;
    let mut iterations = 5;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--address" | "-a" => {
                i += 1;
                if i < args.len() {
                    address = args[i].clone();
                }
            }
            "--port" | "-p" => {
                i += 1;
                if i < args.len() {
                    port = args[i].parse().unwrap_or(DEFAULT_PORT);
                }
            }
            "--connect-to" | "-c" => {
                i += 1;
                if i < args.len() {
                    connect_to = Some(args[i].clone());
                }
            }
            "--iterations" | "-n" => {
                i += 1;
                if i < args.len() {
                    iterations = args[i].parse().unwrap_or(5);
                }
            }
            _ => {}
        }
        i += 1;
    }

    Ok(CliCommand::Demo {
        address,
        port,
        connect_to,
        iterations,
    })
}

fn parse_test_command(args: &[String]) -> Result<CliCommand> {
    let test_type = if args.is_empty() {
        "all".to_string()
    } else {
        args[0].clone()
    };

    Ok(CliCommand::Test { test_type })
}

pub fn print_help() {
    println!();
    println!("╔══════════════════════════════════════════════════════════════╗");
    println!("║                    GlobMemFS - 分布式共享内存系统              ║");
    println!("╚══════════════════════════════════════════════════════════════╝");
    println!();
    println!("用法:");
    println!("  globmemfs <command> [options]");
    println!();
    println!("命令:");
    println!("  start    启动一个 GlobMemFS 节点");
    println!("  demo     运行演示模式");
    println!("  test     运行测试");
    println!("  help     显示帮助信息");
    println!();
    println!("────────────────────────────────────────────────────────────────");
    println!();
    println!("【 start 命令选项 】");
    println!("  --address, -a <地址>    监听地址 (默认: 0.0.0.0)");
    println!("  --port, -p <端口>       监听端口 (默认: 8765)");
    println!("  --bootstrap, -b <节点>  引导节点地址 (可多次使用)");
    println!("  --node-id <UUID>        自定义节点 ID");
    println!("  --heartbeat <ms>        心跳间隔 (默认: 1000ms)");
    println!("  --sync-interval <ms>    同步间隔 (默认: 5000ms)");
    println!("  --timeout <ms>          超时时间 (默认: 5000ms)");
    println!("  --max-pages <数量>      最大页数限制");
    println!();
    println!("示例:");
    println!("  # 启动第一个节点");
    println!("  globmemfs start --port 8765");
    println!();
    println!("  # 启动第二个节点，连接到第一个节点");
    println!("  globmemfs start --port 8766 --bootstrap 127.0.0.1:8765");
    println!();
    println!("────────────────────────────────────────────────────────────────");
    println!();
    println!("【 demo 命令选项 】");
    println!("  --address, -a <地址>    监听地址 (默认: 0.0.0.0)");
    println!("  --port, -p <端口>       监听端口 (默认: 8765)");
    println!("  --connect-to, -c <地址> 连接到的对等节点");
    println!("  --iterations, -n <次数> 测试迭代次数 (默认: 5)");
    println!();
    println!("示例:");
    println!("  # 运行单机演示");
    println!("  globmemfs demo");
    println!();
    println!("  # 运行分布式演示 (节点1)");
    println!("  globmemfs demo --port 8765");
    println!();
    println!("  # 运行分布式演示 (节点2，连接到节点1)");
    println!("  globmemfs demo --port 8766 --connect-to 127.0.0.1:8765");
    println!();
    println!("────────────────────────────────────────────────────────────────");
    println!();
    println!("【 test 命令选项 】");
    println!("  unit        运行单元测试");
    println!("  integration 运行集成测试");
    println!("  all         运行所有测试 (默认)");
    println!();
    println!("示例:");
    println!("  globmemfs test unit");
    println!("  globmemfs test all");
    println!();
}

pub async fn run_cli() -> Result<()> {
    let command = parse_args()?;

    match command {
        CliCommand::Help => {
            print_help();
            Ok(())
        }
        CliCommand::Start {
            address,
            port,
            bootstrap,
            node_id,
            heartbeat,
            sync_interval,
            timeout,
            max_pages,
        } => {
            let node_id = if let Some(id_str) = node_id {
                let bytes = parse_node_id(&id_str)?;
                NodeId::from_bytes(bytes)
            } else {
                NodeId::new()
            };

            let config = Config {
                node_id,
                listen_address: address,
                listen_port: port,
                bootstrap_nodes: bootstrap,
                heartbeat_interval_ms: heartbeat,
                sync_interval_ms: sync_interval,
                timeout_ms: timeout,
                max_pages,
            };

            run_node(config).await?;
            Ok(())
        }
        CliCommand::Demo {
            address,
            port,
            connect_to,
            iterations,
        } => {
            run_demo(address, port, connect_to, iterations).await?;
            Ok(())
        }
        CliCommand::Test { test_type } => {
            run_test(&test_type).await?;
            Ok(())
        }
    }
}

async fn run_node(config: Config) -> Result<()> {
    log_info!("Starting GlobMemFS node...");
    log_info!("Node ID: {}", config.node_id);
    log_info!("Listening on {}:{}", config.listen_address, config.listen_port);

    if !config.bootstrap_nodes.is_empty() {
        log_info!("Bootstrap nodes: {:?}", config.bootstrap_nodes);
    }

    let mut node = GlobMemNode::new(config);
    node.start().await?;

    log_info!("Node running. Press Ctrl+C to stop.");

    tokio::signal::ctrl_c().await?;

    log_info!("Shutting down...");
    node.stop();

    log_info!("Goodbye!");
    Ok(())
}

async fn run_demo(
    address: String,
    port: u16,
    connect_to: Option<String>,
    iterations: u32,
) -> Result<()> {
    println!();
    println!("╔══════════════════════════════════════════════════════════════╗");
    println!("║                    GlobMemFS Demo 演示                        ║");
    println!("╚══════════════════════════════════════════════════════════════╝");
    println!();

    let node_id = NodeId::new();
    log_info!("Demo Node ID: {}", node_id);

    let config = Config {
        node_id,
        listen_address: address,
        listen_port: port,
        bootstrap_nodes: Vec::new(),
        ..Default::default()
    };

    let mut node = GlobMemNode::new(config);
    node.start().await?;

    if let Some(peer_addr) = connect_to {
        log_info!("Connecting to peer: {}", peer_addr);
        match node.connect_to(&peer_addr).await {
            Ok(peer_id) => {
                log_info!("Connected to peer: {}", peer_id);
            }
            Err(e) => {
                log_warn!("Failed to connect to peer: {}", e);
                log_info!("Running in standalone mode...");
            }
        }
    }

    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;

    let test_addr = 0x1000;
    let test_data = b"Hello from GlobMemFS!";

    println!();
    log_info!("=== Test 1: Local Write ===");
    log_info!("Writing to address 0x{:x}: {}", test_addr, String::from_utf8_lossy(test_data));
    node.write(test_addr, test_data).await?;
    log_info!("Write successful!");

    println!();
    log_info!("=== Test 2: Local Read ===");
    let read_back = node.read(test_addr, test_data.len()).await?;
    log_info!("Read from address 0x{:x}: {}", test_addr, String::from_utf8_lossy(&read_back));
    assert_eq!(read_back, test_data);
    log_info!("Read successful! Data matches.");

    println!();
    log_info!("=== Test 3: Multiple Writes ===");
    for i in 0..iterations {
        let addr = 0x2000 + (i as usize) * 256;
        let data = format!("Iteration #{}", i);
        log_info!("  Writing to 0x{:x}: {}", addr, data);
        node.write(addr, data.as_bytes()).await?;

        let read_back = node.read(addr, data.len()).await?;
        assert_eq!(read_back, data.as_bytes());
        log_info!("  Read back: {:?}", String::from_utf8_lossy(&read_back));
    }
    log_info!("All iterations successful!");

    println!();
    log_info!("=== Test 4: Cross-page Write ===");
    let large_data = vec![0xABu8; PAGE_SIZE + 100];
    let cross_page_addr = PAGE_SIZE - 50;
    log_info!("Writing {} bytes across page boundary at 0x{:x}", large_data.len(), cross_page_addr);
    node.write(cross_page_addr, &large_data).await?;

    let read_back = node.read(cross_page_addr, large_data.len()).await?;
    assert_eq!(read_back, large_data);
    log_info!("Cross-page write successful!");

    println!();
    log_info!("=== Stats ===");
    let stats = node.get_stats();
    log_info!("Pages read: {}", stats.pages_read);
    log_info!("Pages written: {}", stats.pages_written);
    log_info!("Pages transferred: {}", stats.pages_transferred);
    log_info!("Conflicts resolved: {}", stats.conflicts_resolved);
    log_info!("Connected nodes: {}", stats.connected_nodes);
    log_info!("Total pages: {}", stats.total_pages);

    let connected_nodes = node.get_connected_nodes();
    if !connected_nodes.is_empty() {
        println!();
        log_info!("=== Connected Nodes ===");
        for node_info in connected_nodes {
            log_info!("  - {}: {}:{} ({})", 
                node_info.id, node_info.address, node_info.port, node_info.status);
        }
    }

    println!();
    println!("╔══════════════════════════════════════════════════════════════╗");
    println!("║                      Demo Complete!                            ║");
    println!("╚══════════════════════════════════════════════════════════════╝");
    println!();
    log_info!("Node will continue running. Press Ctrl+C to exit.");

    tokio::signal::ctrl_c().await?;

    log_info!("Shutting down...");
    node.stop();

    Ok(())
}

async fn run_test(test_type: &str) -> Result<()> {
    println!();
    println!("╔══════════════════════════════════════════════════════════════╗");
    println!("║                    GlobMemFS Tests                            ║");
    println!("╚══════════════════════════════════════════════════════════════╝");
    println!();

    match test_type {
        "unit" => {
            log_info!("Running unit tests...");
            run_unit_tests()?;
        }
        "integration" => {
            log_info!("Running integration tests...");
            run_integration_tests().await?;
        }
        "all" => {
            log_info!("Running all tests...");
            run_unit_tests()?;
            run_integration_tests().await?;
        }
        _ => {
            return Err(GlobMemError::Other(format!(
                "Unknown test type: {}. Use 'unit', 'integration', or 'all'",
                test_type
            )));
        }
    }
    Ok(())
}

fn run_unit_tests() -> Result<()> {
    log_info!("Testing PageId...");
    {
        use crate::memory::{align_down, align_up, is_aligned};
        use crate::types::PageId;

        let page_id = PageId::from_addr(0);
        assert_eq!(page_id.as_u64(), 0);

        let page_id = PageId::from_addr(PAGE_SIZE);
        assert_eq!(page_id.as_u64(), 1);

        let page_id = PageId::from_addr(PAGE_SIZE + 100);
        assert_eq!(page_id.as_u64(), 1);

        assert_eq!(align_down(0), 0);
        assert_eq!(align_down(PAGE_SIZE + 100), PAGE_SIZE);
        assert_eq!(align_up(100), PAGE_SIZE);
        assert_eq!(align_up(PAGE_SIZE), PAGE_SIZE);
        assert!(is_aligned(PAGE_SIZE));
        assert!(!is_aligned(100));
    }
    log_info!("✓ PageId tests passed");

    log_info!("Testing MemoryPage...");
    {
        use crate::types::{MemoryPage, PageId, PageState};

        let mut page = MemoryPage::new(PageId::new(0));
        page.state = PageState::Exclusive;

        let data = b"Hello, World!";
        assert!(page.write(0, data));

        let read_data = page.read(0, data.len()).unwrap();
        assert_eq!(read_data, data);
        assert_eq!(page.version, 1);
    }
    log_info!("✓ MemoryPage tests passed");

    log_info!("Testing SharedMemory...");
    {
        use crate::memory::SharedMemory;
        use crate::types::NodeId;

        let node_id = NodeId::new();
        let mem = SharedMemory::new(node_id, None);

        let addr = 100;
        let data = b"Test data for shared memory";

        mem.write_bytes(addr, data).unwrap();
        let read_back = mem.read_bytes(addr, data.len()).unwrap();

        assert_eq!(read_back, data);
    }
    log_info!("✓ SharedMemory tests passed");

    println!();
    log_info!("═══════════════════════════════════════");
    log_info!("      ✅ All unit tests passed!");
    log_info!("═══════════════════════════════════════");
    println!();
    Ok(())
}

async fn run_integration_tests() -> Result<()> {
    log_info!("Running integration tests (single node mode)...");

    let node_id = NodeId::new();
    let config = Config {
        node_id,
        listen_address: "127.0.0.1".to_string(),
        listen_port: 18765,
        ..Default::default()
    };

    let mut node = GlobMemNode::new(config);
    node.start().await?;

    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    log_info!("Test: Basic read/write");
    {
        let addr = 0x1000;
        let data = b"Integration test data";
        node.write(addr, data).await?;
        let read_back = node.read(addr, data.len()).await?;
        assert_eq!(read_back, data);
    }
    log_info!("✓ Basic read/write passed");

    log_info!("Test: Large data");
    {
        let addr = 0x2000;
        let data = vec![0x5Au8; 10000];
        node.write(addr, &data).await?;
        let read_back = node.read(addr, data.len()).await?;
        assert_eq!(read_back, data);
    }
    log_info!("✓ Large data passed");

    log_info!("Test: Multiple pages");
    {
        for i in 0..10 {
            let addr = 0x3000 + (i * PAGE_SIZE);
            let data = format!("Page #{}", i);
            node.write(addr, data.as_bytes()).await?;
            let read_back = node.read(addr, data.len()).await?;
            assert_eq!(read_back, data.as_bytes());
        }
    }
    log_info!("✓ Multiple pages passed");

    let stats = node.get_stats();
    assert!(stats.pages_written > 0);
    assert!(stats.pages_read > 0);
    log_info!("✓ Stats tracking passed");

    node.stop();

    println!();
    log_info!("═══════════════════════════════════════");
    log_info!("   ✅ All integration tests passed!");
    log_info!("═══════════════════════════════════════");
    println!();
    Ok(())
}

fn parse_node_id(s: &str) -> Result<[u8; 16]> {
    let s = s.replace('-', "");
    if s.len() != 32 {
        return Err(GlobMemError::Other(
            "Node ID must be 32 hex characters (UUID format)".to_string(),
        ));
    }

    let mut bytes = [0u8; 16];
    for i in 0..16 {
        let byte_str = &s[i * 2..i * 2 + 2];
        bytes[i] = u8::from_str_radix(byte_str, 16)
            .map_err(|_| GlobMemError::Other("Invalid hex in node ID".to_string()))?;
    }

    Ok(bytes)
}
