mod cold_reads;
mod integrity_and_timestamp;

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

struct MockFetcher {
    objects: HashMap<String, Vec<u8>>,
    calls: AtomicUsize,
    suffix_calls: AtomicUsize,
    range_calls: AtomicUsize,
    recorded_ranges: Mutex<Vec<(u64, u64)>>,
    delay_ms: u64,
}

impl MockFetcher {
    fn new(objects: HashMap<String, Vec<u8>>) -> Self {
        Self {
            objects,
            calls: AtomicUsize::new(0),
            suffix_calls: AtomicUsize::new(0),
            range_calls: AtomicUsize::new(0),
            recorded_ranges: Mutex::new(Vec::new()),
            delay_ms: 0,
        }
    }

    fn with_delay(mut self, delay_ms: u64) -> Self {
        self.delay_ms = delay_ms;
        self
    }
}

impl RangeFetcher for MockFetcher {
    async fn fetch_range(
        &self,
        key: &str,
        start: u64,
        end_inclusive: u64,
    ) -> Result<Vec<u8>, StorageError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.range_calls.fetch_add(1, Ordering::Relaxed);
        self.recorded_ranges.lock().push((start, end_inclusive));
        if self.delay_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(self.delay_ms)).await;
        }
        let data = self.objects.get(key).ok_or_else(|| {
            InternalSnafu {
                message: format!("missing object {key}"),
            }
            .build()
        })?;
        let start = start as usize;
        if start >= data.len() {
            return Ok(Vec::new());
        }
        let end = (end_inclusive as usize).min(data.len() - 1);
        Ok(data[start..=end].to_vec())
    }

    async fn fetch_suffix(&self, key: &str, suffix_bytes: usize) -> Result<Vec<u8>, StorageError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.suffix_calls.fetch_add(1, Ordering::Relaxed);
        if self.delay_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(self.delay_ms)).await;
        }
        let data = self.objects.get(key).ok_or_else(|| {
            InternalSnafu {
                message: format!("missing object {key}"),
            }
            .build()
        })?;
        let start = data.len().saturating_sub(suffix_bytes);
        Ok(data[start..].to_vec())
    }
}
