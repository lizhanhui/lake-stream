//! Error types for the local NVMe/EBS ring-buffer journal engine.

use snafu::Snafu;

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum JournalError {
    #[snafu(display("journal configuration invalid: {message}"))]
    InvalidConfig { message: String },

    #[snafu(display("journal I/O error during {op}: {source}"))]
    Io {
        op: &'static str,
        source: std::io::Error,
    },

    #[snafu(display(
        "journal device/file too small: {actual_bytes} bytes (minimum {min_bytes} bytes)"
    ))]
    DeviceTooSmall { actual_bytes: u64, min_bytes: u64 },

    #[snafu(display(
        "journal ring buffer full (used={used_bytes}, capacity={capacity_bytes}, needed={needed_bytes})"
    ))]
    RingFull {
        used_bytes: u64,
        capacity_bytes: u64,
        needed_bytes: u64,
    },

    #[snafu(display(
        "journal record exceeds max batch payload size ({record_bytes} > {max_bytes})"
    ))]
    RecordTooLarge {
        record_bytes: usize,
        max_bytes: usize,
    },

    #[snafu(display("journal reactor impaired or closed: {message}"))]
    ReactorClosed { message: String },
}
