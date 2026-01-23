use std::error::Error;
use std::time::Duration;
use std::thread;

use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::broadcast;
use tokio_tungstenite::accept_async;
use futures_util::{StreamExt, SinkExt};
use local_ip_address::local_ip;

use scrap::{Capturer, Display};
use image::codecs::jpeg::JpegEncoder;
use image::{ColorType, ImageEncoder};

// IMPORT THE MOUSE CONTROLLER
use enigo::{Enigo, MouseControllable, MouseButton};

const INDEX_HTML: &str = include_str!("index.html");
const PASSWORD: &str = "secret123";

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let addr = "0.0.0.0:8080";
    let listener = TcpListener::bind(addr).await?;
    let my_local_ip = local_ip().unwrap_or("127.0.0.1".parse().unwrap());

    println!("========================================");
    println!("   🌌 UNIVERSE REMOTE V3 (Interactive)  ");
    println!("========================================");
    println!("To connect, go to another computer and");
    println!("type this URL in the browser:");
    println!("");
    println!("   👉 http://{}:8080", my_local_ip);
    println!("");
    println!("(Password: {})", PASSWORD);
    println!("========================================");

    let (tx, _) = broadcast::channel::<Vec<u8>>(16);
    let tx_for_capture = tx.clone();

    // --- PART 1: BACKGROUND SCREEN CAPTURE TASK ---
    thread::spawn(move || {
        start_screen_capture(tx_for_capture);
    });

    // --- PART 2: NETWORK SERVER LOOP ---
    loop {
        let (socket, _) = listener.accept().await?;
        let tx = tx.clone();

        tokio::spawn(async move {
            let mut buf = [0; 4096];
            let socket = socket; 

            let n = match socket.peek(&mut buf).await {
                Ok(n) => n,
                Err(_) => return,
            };
            let request = String::from_utf8_lossy(&buf[..n]);

            if request.contains("Upgrade: websocket") {
                handle_websocket(socket, tx).await;
            } else {
                handle_http(socket).await;
            }
        });
    }
}

async fn handle_http(mut socket: TcpStream) {
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: text/html\r\n\r\n{}",
        INDEX_HTML.len(),
        INDEX_HTML
    );
    let mut buffer = [0; 1024];
    let _ = socket.read(&mut buffer).await;
    let _ = socket.write_all(response.as_bytes()).await;
}

async fn handle_websocket(stream: TcpStream, tx: broadcast::Sender<Vec<u8>>) {
    let ws_stream = match accept_async(stream).await {
        Ok(ws) => ws,
        Err(e) => { eprintln!("Error: {}", e); return; }
    };

    let (mut write, mut read) = ws_stream.split();

    // --- AUTHENTICATION ---
    let mut authenticated = false;
    while let Some(Ok(msg)) = read.next().await {
        if msg.is_text() {
            let text = msg.to_text().unwrap_or("").trim();
            if text == format!("AUTH:{}", PASSWORD) {
                println!("✅ Authenticated!");
                authenticated = true;
                break; 
            } else {
                return;
            }
        } 
    }
    if !authenticated { return; }

    // --- STREAMING & CONTROL LOOP ---
    let mut rx = tx.subscribe();
    let mut enigo = Enigo::new();
    let (screen_width, screen_height) = Enigo::main_display_size();

    loop {
        tokio::select! {
            // 1. SEND VIDEO to Client
            // FIXED: We now catch ALL results (Ok or Err) so the loop doesn't freeze
            val = rx.recv() => {
                match val {
                    Ok(frame) => {
                        let msg = tokio_tungstenite::tungstenite::Message::Binary(frame);
                        if write.send(msg).await.is_err() { break; }
                    }
                    Err(_) => {
                        // If we lag, just ignore it and continue looping.
                        // Do NOT break, do NOT wait for mouse.
                        continue;
                    }
                }
            }

            // 2. RECEIVE COMMANDS from Client
            Some(Ok(msg)) = read.next() => {
                if msg.is_text() {
                    let text = msg.to_text().unwrap_or("");
                    
                    if text.starts_with("CLICK ") {
                        let parts: Vec<&str> = text.split_whitespace().collect();
                        if parts.len() == 3 {
                            if let (Ok(x_perc), Ok(y_perc)) = (parts[1].parse::<f64>(), parts[2].parse::<f64>()) {
                                
                                let real_x = (x_perc * screen_width as f64) as i32;
                                let real_y = (y_perc * screen_height as f64) as i32;

                                enigo.mouse_move_to(real_x, real_y);
                                enigo.mouse_click(MouseButton::Left);
                                
                                // Optional: Uncomment to debug clicks
                                // println!("🖱️ Click at: {}, {}", real_x, real_y);
                            }
                        }
                    }
                }
            }
        }
    }
}

fn start_screen_capture(tx: broadcast::Sender<Vec<u8>>) {
    let display = match Display::primary() {
        Ok(d) => d,
        Err(e) => {
            eprintln!("❌ Failed to find display: {}", e);
            return;
        }
    };

    let mut capturer = match Capturer::new(display) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("❌ Failed to start capturer: {}", e);
            return;
        }
    };

    let width = capturer.width();
    let height = capturer.height();

    loop {
        let buffer = match capturer.frame() {
            Ok(buf) => buf,
            Err(e) => {
                if e.kind() == std::io::ErrorKind::WouldBlock { thread::sleep(Duration::from_millis(10)); continue; }
                thread::sleep(Duration::from_millis(100)); continue;
            }
        };

        let stride = buffer.len() / height;
        let mut rgb_buffer = vec![0u8; width * height * 4];

        for y in 0..height {
            let src_start = y * stride;
            let dest_start = y * width * 4;
            for x in 0..width {
                let i = src_start + x * 4;
                let j = dest_start + x * 4;
                if i + 3 < buffer.len() && j + 3 < rgb_buffer.len() {
                    rgb_buffer[j] = buffer[i+2];     // R
                    rgb_buffer[j+1] = buffer[i+1];   // G
                    rgb_buffer[j+2] = buffer[i];     // B
                    rgb_buffer[j+3] = 255;           // A
                }
            }
        }

        let mut jpeg_data = Vec::new();
        let _ = JpegEncoder::new_with_quality(&mut jpeg_data, 60)
            .write_image(&rgb_buffer, width as u32, height as u32, ColorType::Rgba8);
        
        let _ = tx.send(jpeg_data);
        thread::sleep(Duration::from_millis(33)); 
    }
}