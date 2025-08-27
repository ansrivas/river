use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio_wireguard::{TcpListener, TcpStream, config::*, x25519};

#[tokio::main]
async fn main() {
    let (server_secret, server_public) = x25519::keypair();
    let (client_secret, client_public) = x25519::keypair();

    let server_config = Config {
        interface: Interface {
            address: "100.64.0.1/32".parse().unwrap(),
            private_key: server_secret,
            listen_port: Some(51820),
            mtu: Some(1500),                // Optimized MTU for performance
            buffer_size: Some(1024 * 1024), // 1MB buffer for high throughput
        },
        peers: vec![Peer {
            allowed_ips: vec!["100.64.0.2/32".parse().unwrap()],
            public_key: client_public,
            endpoint: None,
            persistent_keepalive: Some(15), // Keep connection alive for better performance
        }],
    };

    let client_config = Config {
        interface: Interface {
            address: "100.64.0.2/32".parse().unwrap(),
            private_key: client_secret,
            listen_port: None,
            mtu: Some(1500),                // Optimized MTU for performance
            buffer_size: Some(1024 * 1024), // 1MB buffer for high throughput
        },
        peers: vec![Peer {
            endpoint: "127.0.0.1:51820".parse().ok(),
            allowed_ips: vec!["100.64.0.1/32".parse().unwrap()],
            public_key: server_public,
            persistent_keepalive: Some(15), // Keep connection alive for better performance
        }],
    };

    tokio::spawn(async move {
        let server = TcpListener::bind("0.0.0.0:8080", server_config)
            .await
            .unwrap();

        println!(
            "High-performance server listening on {} (.exit to quit)",
            server.local_addr().unwrap()
        );
        println!("Performance optimizations enabled:");
        println!("- 1MB send/receive buffers");
        println!("- 1500 byte MTU");
        println!("- 15s keepalive intervals");

        while let Ok((stream, addr)) = server.accept().await {
            tokio::spawn(async move {
                let mut stream = BufReader::with_capacity(64 * 1024, stream).lines(); // Large read buffer
                while let Some(line) = stream.next_line().await.unwrap() {
                    println!("[{addr}] {line}");
                }
            });
        }
    });

    let mut client = TcpStream::connect("100.64.0.1:8080", client_config)
        .await
        .unwrap();

    // Enable TCP optimizations
    let _ = client.set_nodelay(true); // Disable Nagle's algorithm for lower latency
    let _ = client.set_ttl(64); // Set reasonable TTL

    println!("Connected with performance optimizations!");
    println!("TCP Nodelay: enabled (Nagle's algorithm disabled)");
    println!("Type messages to send, '.exit' to quit");

    let mut stdin = BufReader::new(tokio::io::stdin()).lines();
    while let Some(mut message) = stdin.next_line().await.unwrap() {
        if message == ".exit" {
            break;
        }

        message.push('\n');
        client.write_all(message.as_bytes()).await.unwrap();
        client.flush().await.unwrap(); // Ensure immediate send for better responsiveness
    }
}
