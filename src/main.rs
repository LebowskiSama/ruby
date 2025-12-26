use serialport;
use std::io::{BufReader, BufRead, BufWriter, Write};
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
use rppal::gpio::Gpio;

pub mod logger;
#[macro_use]
mod macros;

#[derive(Copy, Clone)]
struct Sample {
    ts: u128,
    x: i16,
    y: i16,
    z: i16
}

// const MARKER: [u8; 2] = [170, 85];
// const FRAME_LEN: usize = 10;
const SERIAL_DEVICE: &str = "/dev/ttyACM0";
const BAUD_RATE: u32 = 921600;
const LED_PIN: u8 = 17;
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
    
    let serial_port = serialport::new(SERIAL_DEVICE, BAUD_RATE)
    .timeout(std::time::Duration::from_millis(100))
    .open()
    .unwrap_or_else(|e| {
        error!("Failed to open serial port: {e}");
        exit(1);
    });
    
    let mut reader = std::io::BufReader::new(serial_port);
    let mut line = String::new();
    let writer_handle = spawn_writer_thread(rx, running.clone());
    let mut pin = Gpio::new().unwrap().get(LED_PIN).unwrap().into_output();

    info!("Collecting data.");
    while running.load(Ordering::SeqCst) {
        line.clear();
        match reader.read_line(&mut line) {
                Ok(n) if n > 0 => {
                    // line parsing
                    if let Some((x, y, z)) = parse_xyz_line(&line) {
                        let sample = Sample{ts: utc_epoch_ms(), x: x, y: y, z: z};
                        if tx.send(sample).is_err() {
                           error!("Reader thread too slow, sample dropped");
                        }
                        pin.set_high();
                    }
                }
                _ =>  {
                    pin.set_low();
                    info!("Error parsing line from serial");
                }
            }
    }

    // graceful thread exit
    drop(tx);
    writer_handle.join().unwrap_or_else(|e| {
        error!("Writer thread panicked: {:?}", e);
        exit(1);
    });
    pin.set_low();
}

fn spawn_writer_thread(rx: Receiver<Sample>, running: Arc<AtomicBool>) -> thread::JoinHandle<()>{
    thread::spawn(move || {
        let (mut writer, mut fpath) = create_file!();
        let mut last_flush = Instant::now();
        // let mut sampling_timer = Instant::now();

        while running.load(Ordering::SeqCst) {
            if last_flush.elapsed() >= Duration::from_secs(8) {
                let mut local_queue: Vec<Sample> = rx.try_iter().collect();
                
                if local_queue.is_empty() {
                    continue;
                }
                // println!("sampling rate: {}", local_queue.len() as f64 / sampling_timer.elapsed().as_secs() as f64);
                // sampling_timer = Instant::now();

                
                for sample in &local_queue {
                    writeln!(writer, "{},{},{},{}", sample.ts, sample.x, sample.y, sample.z).unwrap_or_else(|e| {
                        error!{"Error writing line to CSV: {}", e};
                    });
                }

                writer.flush().unwrap_or_else(|e| {
                    error!("Error flushing CSV bufWriter: {}", e);
                });
                local_queue.clear();
                last_flush = Instant::now();
                if file_size_mb!(fpath.clone()) > 256. {
                    (writer, fpath) = create_file!();
                }
        }
    }
    })
}

fn flush_data(redis_conn: &mut redis::Connection, writer: &mut BufWriter<File>, fpath: &mut String, last_flush: &mut Instant, redis_frame: &mut Vec<i16>, sample: Sample) {
    writer.flush().unwrap_or_else(|e|{
        error!("Error flushing CSV bufWriter: {}", e)
    });
    *last_flush = Instant::now();

    if file_size_mb!(&fpath) > 256. {
        (*writer, *fpath) = create_file!();
    }

    if !redis_frame.is_empty() {
        let bytes: &[u8] = bytemuck::cast_slice(redis_frame.as_slice());
        let _res: redis::RedisResult<usize> = redis::cmd("PUBLISH")
                        .arg("vib:8s")
                        .arg(bytes)
                        .query(redis_conn);
        redis_frame.clear();
        redis_frame.push(sample.x as i16);
        redis_frame.push(sample.y as i16);
        redis_frame.push(sample.z as i16);
    }
}

fn parse_xyz_line(line: &str) -> Option<(i16, i16, i16)> {
    let parts: Vec<&str> = line.trim().split(",").collect();
    if parts.len() == 3 {
        if let (Ok(x), Ok(y), Ok(z)) = (
            parts[0].parse::<i16>(), // x
            parts[1].parse::<i16>(), // y
            parts[2].parse::<i16>() // z
        ) {
            return Some((x, y, z))
        }
    }

    return None
}

fn utc_epoch_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Time went backwards")
        .as_millis()
}
