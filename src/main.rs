use serialport;
use std::io::{BufRead, BufWriter, Write};
use std::process::exit;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use crossbeam::channel::{Receiver, unbounded};
use std::fs::File;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use log::{error, info};
use ctrlc;
use redis;
use bytemuck;

pub mod logger;
#[macro_use]
mod macros;

#[derive(Copy, Clone)]
struct Sample {
    ts: i64,
    x: i16,
    y: i16,
    z: i16
}

const MARKER: [u8; 3] = [170, 170, 170];
const FRAME_LEN: usize = 6;
const SERIAL_DEVICE: &str = "/dev/ttyACM0";
const BAUD_RATE: u32 = 2_000_000;
pub const DATA_DIR: &str = "/mnt/datadrive";

fn main() {
    logger::setup_logger().expect("Failed to setup logger");

    // crossbeam channel setup
    let (tx, rx) = unbounded::<Sample>();
    
    let running = Arc::new(AtomicBool::new(true));
    let r = running.clone();

    ctrlc::set_handler(move || {
        r.store(false, Ordering::SeqCst);
    }).unwrap_or_else(|e| {
        error!("Error setting up Ctrl-C handler: {e}");
        exit(1);
    });
    
    let mut serial_port = serialport::new(SERIAL_DEVICE, BAUD_RATE)
    .timeout(std::time::Duration::from_millis(100))
    .open()
    .unwrap_or_else(|e| {
        error!("Failed to open serial port: {e}");
        exit(1);
    });

    let redis_client = redis::Client::open("redis://127.0.0.1/").unwrap_or_else(|e| {
        error!("Failed to establish redis client: {e}");
        exit(1);
    });
    let mut redis_conn = redis_client.get_connection().unwrap_or_else(|e| {
        error!("Failed to open redis connection: {e}");
        exit(1);
    });
    info!("Successfully established redis client");
    
    let writer_handle = spawn_writer_thread(rx, redis_conn);

    let mut buf = [0u8; 3];
    let mut payload = [0u8; FRAME_LEN];
    let mut sample = Sample{ts: 0, x: 0, y: 0, z: 0};

    info!("Collecting data.");
    while running.load(Ordering::SeqCst) {
        serial_port.read_exact(&mut buf).unwrap_or_else(|e| {
            error!("Error iterating serial port for header check: {e}");
            exit(1);
        });

        if  buf != MARKER {
            buf[0] = buf[1];
            buf[1] = buf[2];
            serial_port.read_exact(&mut buf[2..3]).unwrap_or_else(|e| {
                error!("Error iterating serial port for header check: {e}");
                exit(1);
            });
            continue;
        }

        serial_port.read_exact(&mut payload).unwrap_or_else(|e| {
            error!("Error iterating serial port for payload: {e}");
            exit(1);
        });

        sample.ts = utc_epoch_ms();
        sample.x = i16::from_le_bytes([payload[0], payload[1]]);
        sample.y = i16::from_le_bytes([payload[2], payload[3]]);
        sample.z = i16::from_le_bytes([payload[4], payload[5]]);
        
        if tx.send(sample).is_err() {
            error!("Reader thread too slow, sample dropped");
        }
    }

    // graceful thread exit
    drop(tx);
    writer_handle.join().unwrap_or_else(|e| {
        error!("Writer thread panicked: {:?}", e);
        exit(1);
    });
}

fn spawn_writer_thread(rx: Receiver<Sample>, mut redis_conn: redis::Connection) -> thread::JoinHandle<()>{
    thread::spawn(move || {
        let (mut writer, mut fpath) = create_file!();
        
        let mut last_flush = Instant::now();
        let mut redis_frame: Vec<i16> = Vec::new();
        let mut redis_t: i64 = 0;
        
        while let Ok(sample) = rx.recv() {
            
            if redis_t == 0 {
                redis_t = sample.ts;
            }

            if sample.ts - redis_t <= 8000 {
                redis_frame.push(sample.x);
                redis_frame.push(sample.y);
                redis_frame.push(sample.z);
            } else {
                if redis_frame.is_empty() {
                    continue;
                }
                let bytes: &[u8] = bytemuck::cast_slice(redis_frame.as_slice());
                let _res: redis::RedisResult<usize> = redis::cmd("PUBLISH")
                                .arg("vib:8s")
                                .arg(bytes)
                                .query(&mut redis_conn);

                // rotate buffer
                redis_frame.clear();
                redis_t = sample.ts;
                redis_frame.push(sample.x);
                redis_frame.push(sample.y);
                redis_frame.push(sample.z);
            }
            
            writeln!(writer, "{},{},{},{}", sample.ts, sample.x, sample.y, sample.z).unwrap_or_else(|e| {
                error!{"Error writing line to CSV: {}", e}
            });
            
            if last_flush.elapsed() >= Duration::from_secs(10) {
                writer.flush().unwrap_or_else(|e|{
                    error!("Error flushing CSV bufWriter: {}", e)
                });
                last_flush = Instant::now();

                if file_size_mb!(&fpath) > 256. {
                    (writer, fpath) = create_file!();
                }
            }
        }
        writer.flush().unwrap_or_else(|e|{
            error!("Error flushing CSV bufWriter: {}", e)
        });
    })
}

fn utc_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Time went backwards")
        .as_millis() as i64
}
