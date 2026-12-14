use std::{sync::OnceLock, time::Instant};

pub fn start() -> Option<Instant> {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    ENABLED
        .get_or_init(|| std::env::var("VIAMQ_TRACE_STORAGE").as_deref() == Ok("1"))
        .then(Instant::now)
}

pub fn record(start: Option<Instant>, operation: &str) {
    if let Some(start) = start {
        eprintln!("storage_timing {operation} {}", start.elapsed().as_nanos());
    }
}
