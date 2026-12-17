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

//! Single-cancel sends use their own venue bucket (`lighter:tx:cancel`), so a
//! burst of creates in the main transaction bucket never delays a cancel.

use crate::common::rate_limit::{LIGHTER_TX_BUCKET, LIGHTER_TX_CANCEL_BUCKET, build_tx_rate_limiter};

use super::*;

fn cancel_cmd(id: ClientOrderId, venue_order_id: VenueOrderId) -> CancelOrder {
    CancelOrder::new(
        trader_id(),
        Some(client_id()),
        strategy_id(),
        eth_perp_id(),
        id,
        Some(venue_order_id),
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )
}

fn cached_cancel_target(
    cache: &Rc<RefCell<Cache>>,
    id: &str,
    venue_order_id: VenueOrderId,
) -> ClientOrderId {
    let order = make_limit_order(
        id,
        OrderSide::Buy,
        Quantity::from("0.0050"),
        Price::from("2361.31"),
        TimeInForce::Gtc,
        false,
        false,
    );
    let client_order_id = order.client_order_id();
    cache_accepted_order(cache, order, venue_order_id);
    client_order_id
}

/// An exhausted main transaction bucket (creates/modifies/cancel-all) must
/// not delay a single cancel.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_is_not_delayed_by_exhausted_tx_bucket() {
    let (addr, state) = start_server().await;
    let (mut client, _rx, cache) = build_client(addr);
    client.connect().await.unwrap();

    let tx_key = Ustr::from(LIGHTER_TX_BUCKET);
    client.tx_rate_limiter = build_tx_rate_limiter(Some(1));
    assert!(client.tx_rate_limiter.check_key(&tx_key).is_ok());
    assert!(
        client.tx_rate_limiter.check_key(&tx_key).is_err(),
        "main bucket must be exhausted"
    );

    let venue_order_id = VenueOrderId::from("281476929510901");
    let id = cached_cancel_target(&cache, "O-CANCEL-BUCKET-1", venue_order_id);
    let before = state.send_txs().await.len();
    client.cancel_order(cancel_cmd(id, venue_order_id)).unwrap();
    await_send_tx_count(&state, before + 1).await;
    let frames = state.send_txs().await;
    assert_eq!(send_tx_type(&frames[before]), 15);
    assert!(
        client.tx_rate_limiter.check_key(&tx_key).is_err(),
        "the cancel must not have consumed main-bucket capacity"
    );
    assert_eq!(
        client.cancel_limiter_wait(),
        Duration::ZERO,
        "a ready cancel bucket records no wait"
    );
    assert_eq!(client.create_limiter_wait(), Duration::ZERO);

    client.disconnect().await.unwrap();
}

/// The cancel bucket admits its own quota: one burst is immediate, the next
/// cancel waits for the cancel bucket (not for creates).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_bucket_delays_only_past_its_quota() {
    let (addr, state) = start_server().await;
    let (mut client, _rx, cache) = build_client(addr);
    client.connect().await.unwrap();

    let cancel_key = Ustr::from(LIGHTER_TX_CANCEL_BUCKET);
    client.cancel_rate_limiter = Arc::new(RateLimiter::new_with_quota(
        None,
        vec![(
            cancel_key,
            Quota::with_period(Duration::from_millis(400))
                .unwrap()
                .allow_burst(NonZeroU32::new(1).unwrap()),
        )],
    ));

    let venue_one = VenueOrderId::from("281476929510911");
    let id_one = cached_cancel_target(&cache, "O-CANCEL-QUOTA-1", venue_one);
    let venue_two = VenueOrderId::from("281476929510912");
    let id_two = cached_cancel_target(&cache, "O-CANCEL-QUOTA-2", venue_two);
    let before = state.send_txs().await.len();

    let started = std::time::Instant::now();
    client.cancel_order(cancel_cmd(id_one, venue_one)).unwrap();
    await_send_tx_count(&state, before + 1).await;
    assert!(
        started.elapsed() < Duration::from_millis(350),
        "the first cancel uses the available cancel-bucket token"
    );

    client.cancel_order(cancel_cmd(id_two, venue_two)).unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        state.send_txs().await.len(),
        before + 1,
        "the second cancel must wait for the cancel bucket"
    );
    await_send_tx_count(&state, before + 2).await;
    assert!(
        started.elapsed() >= Duration::from_millis(250),
        "the second cancel waited for the cancel-bucket refill"
    );
    assert_eq!(send_tx_type(&state.send_txs().await[before + 1]), 15);
    assert!(
        client.cancel_limiter_wait() >= Duration::from_millis(250),
        "the waited cancel is counted, got {:?}",
        client.cancel_limiter_wait()
    );
    assert_eq!(
        client.create_limiter_wait(),
        Duration::ZERO,
        "cancel waits must not count against the create counter"
    );
    assert_eq!(
        client.limiter_waits().cancel_wait(),
        client.cancel_limiter_wait()
    );

    client.disconnect().await.unwrap();
}

/// Creates wait on the main transaction bucket and are counted separately from cancels.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_wait_counter_tracks_the_tx_bucket() {
    let (addr, state) = start_server().await;
    let (mut client, _rx, cache) = build_client(addr);
    client.connect().await.unwrap();

    let tx_key = Ustr::from(LIGHTER_TX_BUCKET);
    client.tx_rate_limiter = Arc::new(RateLimiter::new_with_quota(
        None,
        vec![(
            tx_key,
            Quota::with_period(Duration::from_millis(400))
                .unwrap()
                .allow_burst(NonZeroU32::new(1).unwrap()),
        )],
    ));

    let first = make_limit_order(
        "O-CREATE-WAIT-1",
        OrderSide::Buy,
        Quantity::from("0.0050"),
        Price::from("2361.31"),
        TimeInForce::Gtc,
        false,
        false,
    );
    let second = make_limit_order(
        "O-CREATE-WAIT-2",
        OrderSide::Buy,
        Quantity::from("0.0050"),
        Price::from("2361.31"),
        TimeInForce::Gtc,
        false,
        false,
    );
    cache_order(&cache, first.clone());
    cache_order(&cache, second.clone());
    let before = state.send_txs().await.len();

    client.submit_order(submit_command(&first)).unwrap();
    await_send_tx_count(&state, before + 1).await;
    assert_eq!(
        client.create_limiter_wait(),
        Duration::ZERO,
        "the first create uses the ready token"
    );

    client.submit_order(submit_command(&second)).unwrap();
    await_send_tx_count(&state, before + 2).await;
    assert!(
        client.create_limiter_wait() >= Duration::from_millis(250),
        "the waited create is counted, got {:?}",
        client.create_limiter_wait()
    );
    assert_eq!(client.cancel_limiter_wait(), Duration::ZERO);

    client.disconnect().await.unwrap();
}
