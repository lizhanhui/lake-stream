use kafka_protocol::messages::api_versions_response::ApiVersion;
use kafka_protocol::messages::{ApiKey, ApiVersionsResponse};

use crate::dispatch::SUPPORTED_APIS;
use crate::error_codes;

pub fn handle_api_versions(api_version: i16) -> (i16, ApiVersionsResponse) {
    let supported = SUPPORTED_APIS
        .iter()
        .map(|&(key, min_v, max_v)| {
            ApiVersion::default()
                .with_api_key(key as i16)
                .with_min_version(min_v)
                .with_max_version(max_v)
        })
        .collect();

    let (min_v, max_v) = SUPPORTED_APIS
        .iter()
        .find(|&&(k, _, _)| k == ApiKey::ApiVersions)
        .map(|&(_, min, max)| (min, max))
        .unwrap_or((0, 4));

    // KIP-511: if the client sends an ApiVersions version outside our supported range,
    // respond with v0 encoding and UNSUPPORTED_VERSION (35) carrying our supported api_keys.
    if api_version < min_v || api_version > max_v {
        let resp = ApiVersionsResponse::default()
            .with_error_code(error_codes::UNSUPPORTED_VERSION)
            .with_api_keys(supported);
        return (0, resp);
    }

    let mut resp = ApiVersionsResponse::default()
        .with_error_code(error_codes::NONE)
        .with_api_keys(supported);
    if api_version >= 1 {
        resp = resp.with_throttle_time_ms(0);
    }
    (api_version, resp)
}
