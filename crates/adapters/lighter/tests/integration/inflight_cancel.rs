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

use super::*;

fn cancel(id: ClientOrderId) -> CancelOrder {
    CancelOrder::new(
        trader_id(),
        Some(client_id()),
        strategy_id(),
        eth_perp_id(),
        id,
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )
}

fn order() -> OrderAny {
    make_limit_order(
        "O-INFLIGHT",
        OrderSide::Buy,
        Quantity::from("0.0050"),
        Price::from("2361.31"),
        TimeInForce::Gtc,
        false,
        false,
    )
}

async fn event(rx: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>) -> OrderEventAny {
    next_order_event(rx, Duration::from_secs(2))
        .await
        .expect("order event")
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_or_unregistered_index_is_denied(#[values(false, true)] mapped_only: bool) {
    let (addr, state) = start_server().await;
    let (mut client, mut rx, cache) = build_client(addr);
    client.connect().await.unwrap();
    let order = order();
    let id = order.client_order_id();
    cache_order(&cache, order);
    if mapped_only {
        client.dispatch.register_cloid(123, id).unwrap();
    }
    let cmd = cancel(id);
    let command_id = cmd.command_id;
    client.cancel_order(cmd).unwrap();
    let OrderEventAny::CancelDenied(e) = event(&mut rx).await else {
        panic!("expected local denial")
    };
    assert_eq!(e.client_order_id, id);
    assert_eq!(e.causation_id, Some(command_id));
    assert!(state.send_txs().await.is_empty());
    assert_eq!(client.dispatch.pending_order_action(&id), None);
    client.disconnect().await.unwrap();
}

#[rstest]
#[case::missing_registration(false)]
#[case::batch_command(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signed_create_alone_does_not_authorize_cancel(#[case] batch: bool) {
    let (addr, state) = start_server().await;
    let (mut client, mut rx, cache) = build_client(addr);
    client.connect().await.unwrap();
    let order = order();
    let id = order.client_order_id();
    cache_order(&cache, order.clone());
    client.submit_order(submit_command(&order)).unwrap();
    await_send_tx_count(&state, 1).await;
    assert!(matches!(event(&mut rx).await, OrderEventAny::Submitted(_)));
    let cmd = cancel(id);
    if batch {
        client
            .batch_cancel_orders(BatchCancelOrders::new(
                trader_id(),
                Some(client_id()),
                strategy_id(),
                eth_perp_id(),
                vec![cmd],
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
            .unwrap();
    } else {
        client
            .dispatch
            .forget_cloid(client.dispatch.client_order_index(&id).unwrap());
        client.cancel_order(cmd).unwrap();
    }
    assert!(
        matches!(event(&mut rx).await, OrderEventAny::CancelDenied(e) if e.client_order_id == id)
    );
    assert_eq!(state.send_txs().await.len(), 1);
    assert_eq!(client.dispatch.pending_order_action(&id), None);
    client.disconnect().await.unwrap();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Canceled,
    CanceledFirstReport,
    Filled,
    FilledAfterTxAck,
    CreateRejected,
}

#[rstest]
#[case::cancel_wins(Outcome::Canceled)]
#[case::cancel_is_first_report(Outcome::CanceledFirstReport)]
#[case::fill_wins(Outcome::Filled)]
#[case::fill_wins_after_cancel_tx_ack(Outcome::FilledAfterTxAck)]
#[case::create_rejected(Outcome::CreateRejected)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_before_venue_id(#[case] outcome: Outcome) {
    let (addr, state) = start_server().await;
    let (mut client, mut rx, cache) = build_client(addr);
    client.connect().await.unwrap();
    set_message_bus(Rc::new(RefCell::new(MessageBus::new(
        trader_id(),
        UUID4::new(),
        None,
        None,
    ))));
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
    let order = order();
    let id = order.client_order_id();
    let cmd = cancel(id);
    let command_id = cmd.command_id;
    cache_order(&cache, order.clone());
    // Force a collision so a re-derived index would cancel the wrong order.
    let derived = client.dispatch.derive_client_order_index(&id);
    client
        .dispatch
        .register_cloid(derived, ClientOrderId::from("OTHER"))
        .unwrap();

    // Hold both transaction responses. Exercise the synchronous public command calls
    // without an intervening await, including the window before create reaches the wire.
    state.hold_send_tx_acks.store(true, Ordering::Release);
    client.submit_order(submit_command(&order)).unwrap();
    if matches!(
        outcome,
        Outcome::CanceledFirstReport | Outcome::FilledAfterTxAck
    ) {
        let submitted = event(&mut rx).await;
        assert!(matches!(submitted, OrderEventAny::Submitted(_)));
        engine.process(&submitted);
        let mut pending = OrderPendingCancel::new(
            trader_id(),
            strategy_id(),
            eth_perp_id(),
            id,
            Some(account_id()),
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            false,
            None,
        );
        pending.causation_id = Some(command_id);
        engine.process(&OrderEventAny::PendingCancel(pending));
        assert!(cache.borrow().order(&id).unwrap().is_pending_cancel());
        client.cancel_order(cmd).unwrap();
    } else {
        client.cancel_order(cmd).unwrap();
        let submitted = event(&mut rx).await;
        assert!(
            matches!(submitted, OrderEventAny::Submitted(_)),
            "{submitted:?}"
        );
        engine.process(&submitted);
    }
    await_send_tx_count(&state, 2).await;
    let frames = state.send_txs().await;
    assert_eq!(frames.len(), 2);
    assert_eq!(send_tx_type(&frames[0]), 14);
    assert_eq!(send_tx_type(&frames[1]), 15);
    let create = send_tx_info(&frames[0]);
    let cancel_info = send_tx_info(&frames[1]);
    let index = create["ClientOrderIndex"].as_i64().unwrap();
    let nonce = create["Nonce"].as_i64().unwrap();
    assert_ne!(index, derived);
    assert_eq!(cancel_info["Index"], index);
    assert_eq!(cancel_info["MarketIndex"], create["MarketIndex"]);
    assert_eq!(cancel_info["Nonce"], nonce + 1);
    assert_eq!(cancel_info["AccountIndex"], create["AccountIndex"]);
    assert_eq!(cancel_info["ApiKeyIndex"], create["ApiKeyIndex"]);
    assert_eq!(client.dispatch.lookup_venue_order_id(&id), None);
    let response = |ty, info: &Value, code, message: &str| {
        json!({
            "type":"jsonapi/sendtx", "code":code, "message":message,
            "tx_hash":order_tx_hash(ty, info, state.chain_id.load(Ordering::Relaxed))
        })
    };
    let venue = VenueOrderId::from("562947905631053");
    if outcome == Outcome::CreateRejected {
        state.push_frame(&response(14, &create, 21029, "insufficient margin"));
        let rejected = event(&mut rx).await;
        assert!(matches!(&rejected, OrderEventAny::Rejected(e) if e.client_order_id == id));
        engine.process(&rejected);
        assert_eq!(client.dispatch.client_order_index(&id), None);
        assert_eq!(client.dispatch.resolve_client_order_index(index), None);
    } else {
        state.push_frame(&response(14, &create, 200, ""));
        if outcome == Outcome::FilledAfterTxAck {
            state.tx_responses_by_nonce.lock().await.insert(
                nonce + 1,
                json!({"status":2,"event_info":json!({"ae":"order does not exist"}).to_string()}),
            );
            state.push_frame(&response(15, &cancel_info, 200, ""));
        }
        let mut entry =
            account_all_orders_open_entry(index, venue.as_str(), &index.to_string(), nonce);
        entry["order_index"] = json!(venue.as_str().parse::<i64>().unwrap());
        let order_frame = |entry: &Value| {
            json!({"type":"update/account_all_orders",
            "channel":format!("account_all_orders:{TEST_ACCOUNT_INDEX}"),"orders":{"0":[entry]}})
        };
        if outcome == Outcome::CanceledFirstReport {
            state.push_frame(&response(15, &cancel_info, 200, ""));
            entry["remaining_base_amount"] = json!("0.0000");
            entry["status"] = json!("canceled");
        }
        state.push_frame(&order_frame(&entry));
        let mut trade = http_trade_fixture(19_209_006_977, index);
        trade["size"] = json!("0.0050");
        let trade_frame = json!({"type":"update/account_all_trades",
                "channel":format!("account_all_trades:{TEST_ACCOUNT_INDEX}"),"trades":{"0":[trade]}});
        if outcome == Outcome::FilledAfterTxAck {
            // The open frame is held while PendingCancel. A fill publishes the
            // missing acceptance immediately before OrderFilled.
            state.push_frame(&trade_frame);
        }
        let accepted = event(&mut rx).await;
        assert!(
            matches!(&accepted, OrderEventAny::Accepted(e) if e.client_order_id == id && e.venue_order_id == venue)
        );
        engine.process(&accepted);
        assert_eq!(
            client
                .dispatch
                .resolve_client_order_index_for_venue(index, venue),
            Some(id)
        );
        entry["remaining_base_amount"] = json!("0.0000");
        if matches!(outcome, Outcome::Canceled | Outcome::CanceledFirstReport) {
            if outcome == Outcome::Canceled {
                state.push_frame(&response(15, &cancel_info, 200, ""));
                entry["status"] = json!("canceled");
                state.push_frame(&order_frame(&entry));
            }
            let canceled = event(&mut rx).await;
            assert!(
                matches!(&canceled, OrderEventAny::Canceled(e) if e.client_order_id == id && e.venue_order_id == Some(venue))
            );
            engine.process(&canceled);
            // The replay cache must still translate a duplicate venue snapshot to this cloid.
            state.push_frame(&order_frame(&entry));
            let replay = next_event_matching(&mut rx, Duration::from_secs(2), |e| {
                matches!(e, ExecutionEvent::Report(_) | ExecutionEvent::Order(_))
            })
            .await;
            assert!(
                matches!(replay, Some(ExecutionEvent::Report(ExecutionReport::Order(r)))
                if r.client_order_id == Some(id) && r.venue_order_id == venue && r.order_status == OrderStatus::Canceled)
            );
        } else {
            if outcome != Outcome::FilledAfterTxAck {
                state.push_frame(&trade_frame);
            }
            let fill = event(&mut rx).await;
            assert!(
                matches!(&fill, OrderEventAny::Filled(e) if e.client_order_id == id && e.venue_order_id == venue)
            );
            engine.process(&fill);
            entry["status"] = json!("filled");
            entry["filled_base_amount"] = json!("0.0050");
            entry["filled_quote_amount"] = json!("11.763650");
            state.push_frame(&order_frame(&entry));
            state.push_frame(&trade_frame);
        }
    }

    if !matches!(outcome, Outcome::Canceled | Outcome::CanceledFirstReport) {
        let reason = if outcome == Outcome::FilledAfterTxAck {
            "order does not exist"
        } else {
            state.push_frame(&response(
                15,
                &cancel_info,
                21727,
                "order is not cancelable",
            ));
            "21727"
        };
        let rejected = next_order_event(&mut rx, Duration::from_secs(5))
            .await
            .expect("cancel outcome after terminal order");
        assert!(matches!(&rejected, OrderEventAny::CancelRejected(e)
            if e.client_order_id == id && e.causation_id == Some(command_id) && e.reason.contains(reason)));
        engine.process(&rejected);
    }
    assert!(
        next_order_event(&mut rx, Duration::from_millis(200))
            .await
            .is_none()
    );
    let expected = match outcome {
        Outcome::Canceled | Outcome::CanceledFirstReport => OrderStatus::Canceled,
        Outcome::Filled | Outcome::FilledAfterTxAck => OrderStatus::Filled,
        Outcome::CreateRejected => OrderStatus::Rejected,
    };
    assert_eq!(cache.borrow().order(&id).unwrap().status(), expected);
    assert!(!cache.borrow().order(&id).unwrap().is_pending_cancel());
    assert!(!client.dispatch.order_identities.contains_key(&id));
    assert_eq!(client.dispatch.pending_order_action(&id), None);
    assert_eq!(client.dispatch.pending_sendtx_len(), 0);
    client.disconnect().await.unwrap();
}
