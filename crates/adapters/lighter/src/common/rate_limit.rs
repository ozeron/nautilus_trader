// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Rate-limit keys, quotas, and limiters for the Lighter adapter.
//!
//! Lighter meters requests against both the caller IP and the account L1 address.
//!
//! REST reads draw on a per-client read quota. Transactions (`sendTx` /
//! `sendTxBatch`) are metered in one venue bucket per L1 address regardless of
//! transport. Single `CancelOrder` transactions have their own venue bucket of
//! the same size (`lighter:tx:cancel`); creates, modifies, cancel-all, batches,
//! and scheduled-cancel renewal stay in the main `lighter:tx` bucket. Single
//! orders and cancellation batches use WebSocket; HTTP submissions share the
//! main [`LighterTxRateLimiter`] to pace both transports together.
//!
//! # WebSocket client messages
//!
//! Non-transaction WS frames (subscribe, unsubscribe, resubscribe) face two
//! independent per-IP caps: 200 messages per minute and 50 unacknowledged
//! (inflight) messages. The adapter honors each with a separate mechanism:
//!
//! - Rate: one [`ws_message_rate_limiter`] per venue URL, shared by the data and
//!   execution clients so their combined send rate counts against a single
//!   bucket. It paces at the documented 200/min with a matching 50-message burst.
//! - Inflight: a rate limiter cannot bound inflight, because the unacknowledged
//!   count tracks venue acknowledgement latency (multi-second and fat-tailed),
//!   not emission rate. The feed handler instead gates subscribe dispatch on a
//!   closed-loop count of unacknowledged subscribes
//!   ([`crate::common::consts::SUBSCRIBE_INFLIGHT_MAX`]), releasing a slot on each
//!   ack. Without it, a subscribe storm at startup or reconnect drives inflight
//!   past 50 and the venue returns `30009` / `30010`.
//!
//! `sendTx` and `sendTxBatch` use the transaction bucket, not the WS message bucket.

use std::{
    num::NonZeroU32,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use ahash::AHashMap;
use nautilus_network::ratelimiter::{RateLimiter, clock::MonotonicClock, quota::Quota};
use parking_lot::Mutex;
use ustr::Ustr;

/// Conservative Lighter REST rate limit for standard accounts.
///
/// Lighter documents 60 REST requests per rolling minute for standard accounts. Builder and
/// premium accounts can authenticate requests to get higher weighted limits.
pub static LIGHTER_REST_QUOTA: LazyLock<Quota> =
    LazyLock::new(|| Quota::per_minute(NonZeroU32::new(60).expect("non-zero")));

/// Rate-limit bucket key shared by all REST read endpoints.
pub const LIGHTER_REST_BUCKET: &str = "lighter:rest";

/// Rate-limit bucket key for the venue transaction bucket.
///
/// Lighter meters `sendTx` and `sendTxBatch` (HTTP) and the WebSocket `sendTx`
/// path in one per-account bucket. Both transports share a
/// [`LighterTxRateLimiter`] keyed on this so their combined rate stays under the
/// single venue limit.
pub const LIGHTER_TX_BUCKET: &str = "lighter:tx";

/// Rate-limit bucket key for single `CancelOrder` transactions.
///
/// The venue gives single cancels their own per-minute bucket, the same size as
/// the main transaction bucket, so they do not queue behind creates. Creates,
/// modifies, cancel-all, batches, and scheduled-cancel renewal stay on
/// [`LIGHTER_TX_BUCKET`].
pub const LIGHTER_TX_CANCEL_BUCKET: &str = "lighter:tx:cancel";

/// Rate-limit bucket key for non-transaction WebSocket client messages.
pub const LIGHTER_WS_MESSAGE_BUCKET: &str = "lighter:ws:messages";

/// Lighter's documented WebSocket message rate: 200 per IP per minute.
pub const LIGHTER_WS_MESSAGE_RATE_PER_MIN: u32 = 200;

/// Rate-limiter burst, at Lighter's documented 50-message inflight cap. The
/// closed-loop subscribe gate ([`crate::common::consts::SUBSCRIBE_INFLIGHT_MAX`])
/// is the real inflight bound; this burst only shapes send rate.
pub const LIGHTER_WS_MESSAGE_BURST: u32 = 50;

/// Lighter WebSocket client-message quota, excluding `sendTx` / `sendTxBatch`.
///
/// Paces at the documented 200/min with a 50-message burst; the inflight cap is
/// enforced separately by the subscribe gate (see the module docs).
pub static LIGHTER_WS_MESSAGE_QUOTA: LazyLock<Quota> = LazyLock::new(|| {
    Quota::per_minute(NonZeroU32::new(LIGHTER_WS_MESSAGE_RATE_PER_MIN).expect("non-zero"))
        .allow_burst(NonZeroU32::new(LIGHTER_WS_MESSAGE_BURST).expect("non-zero"))
});

/// Pre-interned rate-limit key for non-transaction WebSocket client messages.
pub static LIGHTER_WS_MESSAGE_RATE_LIMIT_KEY: LazyLock<[Ustr; 1]> =
    LazyLock::new(|| [Ustr::from(LIGHTER_WS_MESSAGE_BUCKET)]);

/// Per-account transaction rate limiter, shared across the HTTP and WebSocket
/// `sendTx` paths so their combined rate honors the single venue bucket.
pub type LighterTxRateLimiter = RateLimiter<Ustr, MonotonicClock>;

/// Shared WebSocket message limiter, keyed by venue WS URL. Both data and
/// execution clients (and the backend balance poller) draw from one bucket
/// per URL so their combined send rate honors the venue's per-IP cap.
pub type LighterWsMessageRateLimiter = Arc<RateLimiter<Ustr, MonotonicClock>>;

// Process-global registry of Lighter WS message limiters, keyed by resolved
// WS URL. Clients on the same URL (a network's data, execution, and backend
// poller) share one bucket honoring the venue per-IP cap; distinct URLs
// (testnet, or a custom endpoint in tests) stay isolated so unrelated traffic
// never contends for the same tokens.
static LIGHTER_WS_MESSAGE_LIMITERS: LazyLock<Mutex<AHashMap<String, LighterWsMessageRateLimiter>>> =
    LazyLock::new(|| Mutex::new(AHashMap::new()));

/// Returns the shared WS message limiter for `url`, creating it on first
/// access. Subsequent calls with the same `url` return the same `Arc`.
#[must_use]
pub fn ws_message_rate_limiter(url: &str) -> LighterWsMessageRateLimiter {
    LIGHTER_WS_MESSAGE_LIMITERS
        .lock()
        .entry(url.to_string())
        .or_insert_with(|| {
            Arc::new(RateLimiter::new_with_quota(
                None,
                vec![(
                    Ustr::from(LIGHTER_WS_MESSAGE_BUCKET),
                    *LIGHTER_WS_MESSAGE_QUOTA,
                )],
            ))
        })
        .clone()
}

/// Resolves a per-minute override to a quota, falling back to the conservative
/// standard-account quota when unset or zero.
#[must_use]
pub fn resolve_quota(per_min: Option<u32>) -> Quota {
    per_min
        .and_then(NonZeroU32::new)
        .map_or(*LIGHTER_REST_QUOTA, Quota::per_minute)
}

/// Cumulative time Lighter sends waited for rate-limit capacity. A send that
/// finds its bucket ready records zero: each field is only advanced when the
/// bucket actually delayed the caller.
#[derive(Clone, Debug, Default)]
pub struct LighterLimiterWaits {
    create_ns: Arc<AtomicU64>,
    cancel_ns: Arc<AtomicU64>,
}

impl LighterLimiterWaits {
    /// Total time main-bucket (`lighter:tx`) sends waited: creates, modifies,
    /// cancel-all, batches, and scheduled-cancel renewal.
    #[must_use]
    pub fn create_wait(&self) -> Duration {
        Duration::from_nanos(self.create_ns.load(Ordering::Relaxed))
    }

    /// Total time single cancels waited on their own bucket (`lighter:tx:cancel`).
    #[must_use]
    pub fn cancel_wait(&self) -> Duration {
        Duration::from_nanos(self.cancel_ns.load(Ordering::Relaxed))
    }

    fn record_create(&self, waited: Duration) {
        let nanos = u64::try_from(waited.as_nanos()).unwrap_or(u64::MAX);
        let _ = self.create_ns.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            Some(current.saturating_add(nanos))
        });
    }

    fn record_cancel(&self, waited: Duration) {
        let nanos = u64::try_from(waited.as_nanos()).unwrap_or(u64::MAX);
        let _ = self.cancel_ns.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            Some(current.saturating_add(nanos))
        });
    }
}

/// Resolves the single-cancel quota. An explicit `cancel_quota_per_min` wins;
/// otherwise the bucket matches the main transaction quota because the venue
/// gives both buckets the same size. Unset or zero everywhere falls back to the
/// standard 60 req/min.
#[must_use]
pub fn resolve_cancel_quota(cancel_per_min: Option<u32>, sendtx_per_min: Option<u32>) -> Quota {
    resolve_quota(cancel_per_min.filter(|&n| n > 0).or(sendtx_per_min))
}

/// Builds the shared transaction limiter from a `sendtx_quota_per_min` override,
/// keyed on [`LIGHTER_TX_BUCKET`]. Unset or zero falls back to the standard
/// 60 req/min.
#[must_use]
pub fn build_tx_rate_limiter(sendtx_per_min: Option<u32>) -> Arc<LighterTxRateLimiter> {
    Arc::new(RateLimiter::new_with_quota(
        None,
        vec![(Ustr::from(LIGHTER_TX_BUCKET), resolve_quota(sendtx_per_min))],
    ))
}

/// Builds the single-cancel limiter, keyed on [`LIGHTER_TX_CANCEL_BUCKET`].
///
/// Its quota defaults to the main transaction quota (the venue sizes both
/// buckets the same) unless `cancel_quota_per_min` overrides it.
#[must_use]
pub fn build_cancel_rate_limiter(
    cancel_per_min: Option<u32>,
    sendtx_per_min: Option<u32>,
) -> Arc<LighterTxRateLimiter> {
    Arc::new(RateLimiter::new_with_quota(
        None,
        vec![(
            Ustr::from(LIGHTER_TX_CANCEL_BUCKET),
            resolve_cancel_quota(cancel_per_min, sendtx_per_min),
        )],
    ))
}

/// Awaits transaction-bucket capacity before a `sendTx` on either transport.
///
/// Paces in the caller's task before the frame is enqueued, so neither the HTTP
/// client nor the WebSocket feed-handler task sleeps mid-loop.
pub async fn await_tx_quota(limiter: &LighterTxRateLimiter) {
    limiter
        .await_keys_ready(Some(&[Ustr::from(LIGHTER_TX_BUCKET)]))
        .await;
}

/// Awaits single-cancel bucket capacity before a `CancelOrder` `sendTx`.
///
/// Single cancels use their own venue bucket so a burst of creates never delays
/// them.
pub async fn await_cancel_quota(limiter: &LighterTxRateLimiter) {
    limiter
        .await_keys_ready(Some(&[Ustr::from(LIGHTER_TX_CANCEL_BUCKET)]))
        .await;
}

/// [`await_tx_quota`], recording only the time the main bucket actually delayed
/// the caller in `waits.create_wait()`.
pub async fn await_tx_quota_counted(limiter: &LighterTxRateLimiter, waits: &LighterLimiterWaits) {
    let key = Ustr::from(LIGHTER_TX_BUCKET);
    if limiter.check_key(&key).is_ok() {
        return;
    }
    let started = Instant::now();
    limiter.await_keys_ready(Some(&[key])).await;
    waits.record_create(started.elapsed());
}

/// [`await_cancel_quota`], recording only the time the cancel bucket actually
/// delayed the caller in `waits.cancel_wait()`.
pub async fn await_cancel_quota_counted(
    limiter: &LighterTxRateLimiter,
    waits: &LighterLimiterWaits,
) {
    let key = Ustr::from(LIGHTER_TX_CANCEL_BUCKET);
    if limiter.check_key(&key).is_ok() {
        return;
    }
    let started = Instant::now();
    limiter.await_keys_ready(Some(&[key])).await;
    waits.record_cancel(started.elapsed());
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn test_resolve_quota_defaults_when_unset_or_zero() {
        assert_eq!(resolve_quota(None), *LIGHTER_REST_QUOTA);
        assert_eq!(resolve_quota(Some(0)), *LIGHTER_REST_QUOTA);
    }

    #[rstest]
    fn test_resolve_quota_uses_override() {
        let expected = Quota::per_minute(NonZeroU32::new(24_000).unwrap());
        assert_eq!(resolve_quota(Some(24_000)), expected);
    }

    #[rstest]
    fn test_build_tx_rate_limiter_handles_unset_zero_and_override() {
        // Builds without panicking for unset/zero (NonZeroU32 guard) and keys on
        // the tx bucket: a fresh limiter admits the first transaction.
        let key = Ustr::from(LIGHTER_TX_BUCKET);

        for sendtx in [None, Some(0), Some(4_000)] {
            let limiter = build_tx_rate_limiter(sendtx);
            assert!(limiter.check_key(&key).is_ok());
        }
    }

    #[rstest]
    fn test_cancel_quota_defaults_to_tx_quota() {
        let expected = Quota::per_minute(NonZeroU32::new(4_000).unwrap());
        assert_eq!(resolve_cancel_quota(None, Some(4_000)), expected);
        assert_eq!(resolve_cancel_quota(Some(0), Some(4_000)), expected);
    }

    #[rstest]
    fn test_cancel_quota_uses_override_or_standard_default() {
        let override_quota = Quota::per_minute(NonZeroU32::new(7).unwrap());
        assert_eq!(resolve_cancel_quota(Some(7), Some(4_000)), override_quota);
        assert_eq!(
            resolve_cancel_quota(None, None),
            *LIGHTER_REST_QUOTA,
            "both unset falls back to the standard 60/min"
        );
    }

    #[rstest]
    fn test_build_cancel_rate_limiter_handles_unset_zero_and_override() {
        let key = Ustr::from(LIGHTER_TX_CANCEL_BUCKET);

        for (cancel, sendtx) in [
            (None, None),
            (Some(0), Some(0)),
            (Some(4_000), Some(4_000)),
            (Some(4_000), None),
        ] {
            let limiter = build_cancel_rate_limiter(cancel, sendtx);
            assert!(limiter.check_key(&key).is_ok());
        }
    }

    #[rstest]
    fn test_exhausted_tx_bucket_leaves_cancel_bucket_ready() {
        let tx_limiter = build_tx_rate_limiter(Some(1));
        let cancel_limiter = build_cancel_rate_limiter(Some(1), Some(1));
        let tx = Ustr::from(LIGHTER_TX_BUCKET);
        let cancel = Ustr::from(LIGHTER_TX_CANCEL_BUCKET);

        assert!(tx_limiter.check_key(&tx).is_ok());
        assert!(tx_limiter.check_key(&tx).is_err(), "main bucket exhausted");
        assert!(
            cancel_limiter.check_key(&cancel).is_ok(),
            "cancel bucket is independent of the exhausted main bucket"
        );
        assert!(cancel_limiter.check_key(&cancel).is_err());
    }

    #[tokio::test]
    async fn counted_awaits_record_only_real_bucket_waits() {
        let limiter = RateLimiter::new_with_quota(
            None,
            vec![(
                Ustr::from(LIGHTER_TX_CANCEL_BUCKET),
                Quota::with_period(Duration::from_millis(80))
                    .unwrap()
                    .allow_burst(NonZeroU32::new(1).unwrap()),
            )],
        );
        let waits = LighterLimiterWaits::default();

        await_cancel_quota_counted(&limiter, &waits).await;
        assert_eq!(
            waits.cancel_wait(),
            Duration::ZERO,
            "a ready bucket must record no wait"
        );
        assert_eq!(waits.create_wait(), Duration::ZERO);

        await_cancel_quota_counted(&limiter, &waits).await;
        assert!(
            waits.cancel_wait() >= Duration::from_millis(50),
            "the second cancel waited for its bucket, recorded {:?}",
            waits.cancel_wait()
        );
        assert_eq!(waits.create_wait(), Duration::ZERO);
    }

    #[rstest]
    fn test_ws_message_quota_matches_venue_caps() {
        // Documented caps, not under-paced: the subscribe gate owns the inflight cap
        assert_eq!(LIGHTER_WS_MESSAGE_RATE_PER_MIN, 200);
        assert_eq!(LIGHTER_WS_MESSAGE_BURST, 50);
        let expected = Quota::per_minute(NonZeroU32::new(LIGHTER_WS_MESSAGE_RATE_PER_MIN).unwrap())
            .allow_burst(NonZeroU32::new(LIGHTER_WS_MESSAGE_BURST).unwrap());
        assert_eq!(*LIGHTER_WS_MESSAGE_QUOTA, expected);
    }

    #[rstest]
    fn test_ws_message_rate_limit_key_matches_bucket() {
        assert_eq!(
            LIGHTER_WS_MESSAGE_RATE_LIMIT_KEY.as_slice(),
            [Ustr::from(LIGHTER_WS_MESSAGE_BUCKET)].as_slice(),
        );
    }

    #[rstest]
    fn test_ws_message_rate_limiter_shared_per_url() {
        let shared_a = ws_message_rate_limiter("wss://example.invalid/share");
        let shared_b = ws_message_rate_limiter("wss://example.invalid/share");
        let isolated = ws_message_rate_limiter("wss://example.invalid/isolated");

        // Same URL: data, execution, and backend poller share one bucket.
        assert!(Arc::ptr_eq(&shared_a, &shared_b));
        // Distinct URL: testnet and custom endpoints stay isolated.
        assert!(!Arc::ptr_eq(&shared_a, &isolated));
    }

    #[rstest]
    fn test_ws_message_rate_limiter_enforces_inflight_burst() {
        let limiter = RateLimiter::new_with_quota(
            None,
            vec![(
                Ustr::from(LIGHTER_WS_MESSAGE_BUCKET),
                *LIGHTER_WS_MESSAGE_QUOTA,
            )],
        );
        let key = LIGHTER_WS_MESSAGE_RATE_LIMIT_KEY[0];

        for _ in 0..LIGHTER_WS_MESSAGE_BURST {
            assert!(limiter.check_key(&key).is_ok());
        }

        assert!(limiter.check_key(&key).is_err());
    }
}
