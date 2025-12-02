#[macro_export]
macro_rules! sg_epoch {
    () => {{
        let now = chrono::Utc::now();
        let singapore_time = now.with_timezone(&chrono_tz::Asia::Singapore);
        singapore_time.timestamp_millis()
    }};
}

#[macro_export]
macro_rules! sg_human {
    () => {{
        let now = chrono::Utc::now();
        let singapore_time = now.with_timezone(&chrono_tz::Asia::Singapore);
        singapore_time.format("%Y%m%d-%H-%M-%S").to_string()
    }};
}

#[macro_export]
macro_rules! file_size_mb {
    ($filepath: expr) => {{
        std::fs::metadata($filepath)
            .map(|meta| meta.len() as f64 / 1_048_576.0)
            .unwrap_or_else(|e| {
                error!("Failed to fetch metadata for {}: {}", $filepath, e);
                exit(1);
            })
    }};
}

#[macro_export]
macro_rules! create_file {
    () => {{
        let now = sg_human!();
        let fpath = format!("{}/{}_datalog.csv", DATA_DIR, now);
        info!("Creating CSV dump for data logging at: {}", fpath);
        
        let file = File::create(&fpath).unwrap_or_else(|e| {
            error!("Can't create binary file for writing: {}", e);
            exit(1);
        });

        let mut writer = BufWriter::with_capacity(8 * 1024 * 1024, file);

        writeln!(writer, "ts_lo,ts_hi,x,y,z").unwrap_or_else(|e| {
                error!("Error writing CSV headers at {}: {}", fpath, e);
            });

        (writer, fpath)
    }}
}
