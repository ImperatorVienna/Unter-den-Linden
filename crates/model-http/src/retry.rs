//! A bounded, cancellable policy for replaying only uncommitted model requests.

use reqwest::header::HeaderMap;
use std::time::{Duration, SystemTime};

const MAX_RETRIES: u8 = 10;
const MAX_BACKOFF: Duration = Duration::from_secs(10);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(15 * 60);
const MAX_TIMEOUT_RETRIES: u8 = 3;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetryPolicy {
    max_retries: u8,
    base_delay: Duration,
    max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: MAX_RETRIES,
            base_delay: Duration::from_secs(2),
            max_delay: MAX_BACKOFF,
        }
    }
}

impl RetryPolicy {
    /// Configure a retry schedule. Values are capped at the production safety
    /// limits; zero delays are useful for deterministic loopback tests.
    pub fn new(max_retries: u8, base_delay: Duration, max_delay: Duration) -> Self {
        Self {
            max_retries: max_retries.min(MAX_RETRIES),
            base_delay: base_delay.min(MAX_BACKOFF),
            max_delay: max_delay.min(MAX_BACKOFF),
        }
    }

    pub fn disabled() -> Self {
        Self::new(0, Duration::ZERO, Duration::ZERO)
    }

    pub(super) fn should_retry(self, retries: u8, timeouts: u8) -> bool {
        retries < self.max_retries && timeouts <= MAX_TIMEOUT_RETRIES
    }

    pub(super) fn delay(self, retries: u8, retry_after: Option<Duration>) -> Duration {
        let factor = 1_u32 << retries.min(3);
        let backoff = self.base_delay.saturating_mul(factor).min(self.max_delay);
        // Jitter prevents many clients from retrying in lockstep. The test
        // policy can choose a zero backoff without introducing nondeterminism.
        let jittered = backoff.mul_f64(0.8 + fastrand::f64() * 0.4);
        jittered.max(retry_after.unwrap_or_default().min(MAX_RETRY_AFTER))
    }
}

pub(super) fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    retry_after_at(headers, SystemTime::now())
}

fn retry_after_at(headers: &HeaderMap, now: SystemTime) -> Option<Duration> {
    let parse_number = |name: &str, scale: f64| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .filter(|value| value.len() <= 128)
            .and_then(|value| value.trim().parse::<f64>().ok())
            .filter(|value| value.is_finite() && *value >= 0.0)
            .map(|value| Duration::from_secs_f64((value * scale).min(900.0)))
    };
    parse_number("retry-after-ms", 0.001)
        .or_else(|| parse_number("retry-after", 1.0))
        .or_else(|| {
            headers
                .get("retry-after")
                .and_then(|value| value.to_str().ok())
                .filter(|value| value.len() <= 128)
                .and_then(|value| httpdate::parse_http_date(value).ok())
                .map(|when| {
                    when.duration_since(now)
                        .unwrap_or_default()
                        .min(MAX_RETRY_AFTER)
                })
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;

    #[test]
    fn retry_after_is_bounded_and_supports_seconds_millis_and_http_dates() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after-ms", HeaderValue::from_static("10000000000"));
        assert_eq!(retry_after(&headers), Some(MAX_RETRY_AFTER));
        headers.remove("retry-after-ms");
        headers.insert("retry-after", HeaderValue::from_static("2"));
        assert_eq!(retry_after(&headers), Some(Duration::from_secs(2)));
        headers.insert(
            "retry-after",
            HeaderValue::from_static("Sun, 06 Nov 1994 08:49:37 GMT"),
        );
        assert_eq!(
            retry_after_at(&headers, SystemTime::UNIX_EPOCH),
            Some(MAX_RETRY_AFTER)
        );
        assert_eq!(retry_after(&headers), Some(Duration::ZERO));
    }

    #[test]
    fn schedule_clamps_retry_count_and_timeout_retries() {
        let policy = RetryPolicy::new(255, Duration::from_secs(100), Duration::from_secs(100));
        assert_eq!(policy.max_retries, MAX_RETRIES);
        assert_eq!(policy.base_delay, MAX_BACKOFF);
        assert!(policy.should_retry(0, 3));
        assert!(!policy.should_retry(0, 4));
        assert!(!policy.should_retry(10, 0));
        assert_eq!(RetryPolicy::disabled().delay(0, None), Duration::ZERO);
    }
}
