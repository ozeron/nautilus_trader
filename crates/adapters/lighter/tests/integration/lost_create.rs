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

//! A create the venue never answers is resolved in a quiescent window its resolver owns: nothing
//! else signs on the key, every other transaction in flight answers by hash first, and only
//! transactions this client signed decide, each looked up by its own hash: the create's own
//! (executed: its order; failed: rejected) or a fence at its nonce (executed: rejected). The
//! allocator then resumes from the venue's `nextNonce`, and the client reports the end on the
//! nonce stream endpoint: `Connected` resolved, `Disconnected` the nonce alarm (anything
//! unresolved). The venue's transaction rows are modelled per hash (`tx_rows`), any status at any
//! nonce.

use nautilus_common::messages::{
    SystemEvent,
    execution::QueryOrder,
    system::{SocketState, SocketStateChange},
};

use super::*;

fn limit_order(id: &str) -> OrderAny {
    make_limit_order(
        id,
        OrderSide::Buy,
        Quantity::from("0.0050"),
        Price::from("2361.31"),
        TimeInForce::Gtc,
        false,
        false,
    )
}

fn cancel_command(id: ClientOrderId) -> CancelOrder {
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

fn query(id: ClientOrderId) -> QueryOrder {
    QueryOrder::new(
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

const FAILED: i64 = 0;
const PENDING: i64 = 1;
const EXECUTED: i64 = 2;
const PENDING_FINAL: i64 = 3;
const WINDOW: &str = "LIGHTER_LOST_CREATE_WINDOW";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LostVenue {
    /// The nonce is free: the fence is sent at it and executes (by its own hash).
    FenceExecuted,
    /// The fence is listed as failed: no proof.
    FenceFailed,
    /// The fence stays pending: no proof.
    FencePending,
    /// The fence's row does not match it (another nonce): no proof.
    FenceMalformed,
    /// The create's own transaction is listed as failed: rejected, no fence.
    CreateFailed,
    /// The create's own transaction is pending (`Pending` or `PendingFinal`): no proof. With
    /// the nonce moved on there is no fence; with the venue's `nextNonce` still the create's, one
    /// fence is sent and stays unlisted.
    CreatePending { status: i64, nonce_moved: bool },
    /// The create executed and filled at once: only a terminal order carries its index.
    CreateFilledAtOnce,
    /// Another transaction consumed the nonce (failed, pending or executed, under its own hash):
    /// we cannot name it by a hash we signed, so it proves nothing.
    Competing(i64),
    /// The nonce is free and no scheduled cancellation is configured to fence with.
    NoFence,
    /// The venue refuses the create's transaction lookup: fail closed, no fence.
    ReadRefused,
}

struct Lost {
    client: LighterExecutionClient,
    rx: tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    cache: Rc<RefCell<Cache>>,
    engine: ExecutionEngine,
    state: Arc<TestServerState>,
    id: ClientOrderId,
    create: Value,
    earlier: Vec<(ClientOrderId, Value)>,
}

/// A connected client whose create reached the socket and was never answered. `earlier`
/// creates are sent before it and applied by the venue (their answers held too).
async fn lost_create_after(fence: bool, earlier: &[&str]) -> Lost {
    let (addr, state) = start_server().await;
    let mut config = build_config(addr);
    config.scheduled_cancel_timeout_secs = fence.then_some(420);
    let (mut client, mut rx, cache) = build_client_with(config);
    client.connect().await.unwrap();
    // The venue applied the arming refresh: its next nonce moved past it.
    let armed = state.send_txs().await.len() as i64;
    state
        .next_nonce
        .store(TEST_NEXT_NONCE + armed, Ordering::Release);
    set_message_bus(Rc::new(RefCell::new(MessageBus::new(
        trader_id(),
        UUID4::new(),
        None,
        None,
    ))));
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
    state.hold_send_tx_acks.store(true, Ordering::Release);
    // From here the test lists each transaction itself.
    state.tx_rows_only.store(true, Ordering::Release);
    let mut sent = Vec::new();
    for name in earlier {
        sent.push(submit_unanswered(&mut client, &mut rx, &cache, &mut engine, &state, name).await);
    }
    let (id, create) =
        submit_unanswered(&mut client, &mut rx, &cache, &mut engine, &state, "O-LOST").await;
    let nonce = TEST_NEXT_NONCE + armed + earlier.len() as i64;
    assert_eq!(create["Nonce"], nonce);
    state.next_nonce.store(nonce, Ordering::Release);
    Lost {
        client,
        rx,
        cache,
        engine,
        state,
        id,
        create,
        earlier: sent,
    }
}

async fn lost_create(fence: bool) -> Lost {
    lost_create_after(fence, &[]).await
}

/// Submits a create whose answer the venue holds; returns its id and signed transaction.
async fn submit_unanswered(
    client: &mut LighterExecutionClient,
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    cache: &Rc<RefCell<Cache>>,
    engine: &mut ExecutionEngine,
    state: &TestServerState,
    name: &str,
) -> (ClientOrderId, Value) {
    let order = limit_order(name);
    let id = order.client_order_id();
    cache_order(cache, order.clone());
    let before = state.send_txs().await.len();
    client.submit_order(submit_command(&order)).unwrap();
    let submitted = next_order_event(rx, Duration::from_secs(2))
        .await
        .expect("submitted");
    assert!(
        matches!(submitted, OrderEventAny::Submitted(_)),
        "{name}: {submitted:?}"
    );
    engine.process(&submitted);
    await_send_tx_count(state, before + 1).await;
    (id, send_tx_info(&state.send_txs().await[before]))
}

async fn next_fence(state: &TestServerState, after: usize) -> Value {
    let started = std::time::Instant::now();
    loop {
        let frames = state.send_txs().await;
        if let Some(frame) = frames.iter().skip(after).find(|f| send_tx_type(f) == 16) {
            return send_tx_info(frame);
        }
        assert!(started.elapsed() < Duration::from_secs(3), "no fence sent");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn hash(state: &TestServerState, kind: u8, info: &Value) -> String {
    order_tx_hash(kind, info, state.chain_id.load(Ordering::Relaxed))
}

/// Lists `hash` at the venue with `row` (status and any field overrides).
async fn list_tx(state: &TestServerState, hash: &str, row: Value) {
    state.tx_rows.lock().await.insert(hash.to_string(), row);
}

/// The fence executed at `nonce`: listed by its hash, and the venue's next nonce moved past it.
async fn fence_executes(state: &TestServerState, fence: &Value) {
    list_tx(state, &hash(state, 16, fence), json!({"status": EXECUTED})).await;
    let nonce = fence["Nonce"].as_i64().unwrap();
    state.next_nonce.store(nonce + 1, Ordering::Release);
}

/// The venue answers `hash` on the socket (`code` 200: accepted; else refused).
fn answer(state: &TestServerState, hash: &str, code: i64) {
    state.push_frame(&json!({
        "type": "jsonapi/sendtx",
        "code": code,
        "message": if code == 200 { "" } else { "invalid nonce" },
        "tx_hash": hash,
    }));
}

/// The venue's order row for the lost create (its client index and signed nonce).
fn create_row(create: &Value, status: &str, filled: &str) -> Value {
    let index = create["ClientOrderIndex"].as_i64().unwrap();
    let mut row = http_order_fixture("562947905631053", &index.to_string(), status, filled);
    row["nonce"] = create["Nonce"].clone();
    if status == "filled" {
        row["remaining_base_amount"] = json!("0.0000");
    }
    row
}

async fn list_open_order(state: &TestServerState, create: &Value) {
    let body = http_orders_payload(&[create_row(create, "open", "0.0000")], None);
    *state.account_orders_response.lock().await = Some(body.clone());
    *state.active_orders_response.lock().await = Some(body);
}

fn sendtx_frames_after(frames: &[Value], after: usize) -> Vec<(u8, i64)> {
    frames[after..]
        .iter()
        .filter(|f| f["type"] == "jsonapi/sendtx")
        .map(|f| (send_tx_type(f), send_tx_info(f)["Nonce"].as_i64().unwrap()))
        .collect()
}

fn fences_after(frames: &[Value], after: usize) -> usize {
    sendtx_frames_after(frames, after)
        .iter()
        .filter(|(kind, _)| *kind == 16)
        .count()
}

fn assert_lost(event: &OrderEventAny, id: ClientOrderId, nonce: i64, index: i64) -> String {
    let OrderEventAny::Rejected(e) = event else {
        panic!("expected the lost create rejected, was {event:?}")
    };
    assert_eq!(e.client_order_id, id);
    let reason = e.reason.to_string();
    assert!(reason.starts_with("LIGHTER_CREATE_LOST"), "{reason}");
    assert!(reason.contains(&format!("nonce {nonce}")), "{reason}");
    assert!(
        reason.contains(&format!("client index {index}")),
        "{reason}"
    );
    reason
}

/// Waits for the lost create's `LIGHTER_CREATE_LOST` reject, skipping other events.
async fn lost_reject(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    id: ClientOrderId,
    create: &Value,
) {
    let rejected = next_event_matching(rx, Duration::from_secs(6), |e| {
        matches!(e, ExecutionEvent::Order(OrderEventAny::Rejected(r)) if r.client_order_id == id)
    })
    .await;
    let Some(ExecutionEvent::Order(rejected)) = rejected else {
        panic!("expected the lost create rejected, was {rejected:?}")
    };
    assert_lost(
        &rejected,
        id,
        create["Nonce"].as_i64().unwrap(),
        create["ClientOrderIndex"].as_i64().unwrap(),
    );
}

/// The next command `id` is refused locally while a lost create is resolved.
async fn refused_in_window(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    id: ClientOrderId,
) {
    let refused = next_event_matching(rx, Duration::from_secs(2), |e| {
        matches!(
            e,
            ExecutionEvent::Order(
                OrderEventAny::Denied(_) | OrderEventAny::CancelRejected(_) | OrderEventAny::CancelDenied(_)
            ) if e_order_id(e) == Some(id)
        )
    })
    .await;
    assert!(
        format!("{refused:?}").contains(WINDOW),
        "expected {id} refused {WINDOW}, was {refused:?}"
    );
}

fn e_order_id(event: &ExecutionEvent) -> Option<ClientOrderId> {
    match event {
        ExecutionEvent::Order(order) => Some(order.client_order_id()),
        _ => None,
    }
}

/// Submits `name` and returns the nonce it was signed at.
/// After the nonce alarm: the next create is denied unsigned; the nonce it would have taken.
async fn nonce_after_alarm(lost: &mut Lost, name: &str) -> i64 {
    create_denied_by_nonce_alarm(
        &mut lost.client,
        &mut lost.rx,
        &lost.cache,
        &lost.state,
        &limit_order(name),
    )
    .await
}

async fn next_send_nonce(lost: &mut Lost, name: &str) -> i64 {
    let (_, info) = submit_unanswered(
        &mut lost.client,
        &mut lost.rx,
        &lost.cache,
        &mut lost.engine,
        &lost.state,
        name,
    )
    .await;
    info["Nonce"].as_i64().unwrap()
}

type SystemRx = tokio::sync::mpsc::UnboundedReceiver<SystemEvent>;

/// A system event receiver for the client built next (its nonce stream reports go here).
fn system_events() -> SystemRx {
    let (system_tx, system_rx) = tokio::sync::mpsc::unbounded_channel();
    nautilus_common::live::runner::replace_system_event_sender(system_tx);
    system_rx
}

/// The next report on the nonce stream endpoint within `within`, if any.
async fn nonce_stream(system_rx: &mut SystemRx, within: Duration) -> Option<SocketStateChange> {
    tokio::time::timeout(within, async {
        loop {
            let SystemEvent::SocketState(change) = system_rx.recv().await.expect("system events");
            if change.endpoint.as_str() == "lighter-nonce-stream" {
                return change;
            }
        }
    })
    .await
    .ok()
}

async fn nonce_alarm(system_rx: &mut SystemRx) {
    let report = nonce_stream(system_rx, Duration::from_secs(7)).await;
    assert_eq!(
        report.map(|change| change.state),
        Some(SocketState::Disconnected),
        "no nonce alarm: the session would keep quoting on an ambiguous nonce stream",
    );
}

/// The resolution's one completion signal.
async fn resolved(system_rx: &mut SystemRx) {
    let report = nonce_stream(system_rx, Duration::from_secs(7)).await;
    assert_eq!(report.map(|change| change.state), Some(SocketState::Connected));
}

/// (g) Each lookup of the create's own transaction, and each fence outcome (the fence winning
/// the race with the create included).
#[rstest]
#[case::fence_executed(LostVenue::FenceExecuted)]
#[case::fence_failed(LostVenue::FenceFailed)]
#[case::fence_pending(LostVenue::FencePending)]
#[case::fence_malformed(LostVenue::FenceMalformed)]
#[case::create_failed(LostVenue::CreateFailed)]
#[case::create_pending(LostVenue::CreatePending { status: PENDING, nonce_moved: true })]
#[case::create_pending_final(LostVenue::CreatePending { status: PENDING_FINAL, nonce_moved: true })]
#[case::create_pending_at_its_nonce(LostVenue::CreatePending { status: PENDING, nonce_moved: false })]
#[case::create_pending_final_at_its_nonce(LostVenue::CreatePending {
    status: PENDING_FINAL,
    nonce_moved: false,
})]
#[case::create_filled_at_once(LostVenue::CreateFilledAtOnce)]
#[case::competing_failed(LostVenue::Competing(FAILED))]
#[case::competing_pending(LostVenue::Competing(PENDING))]
#[case::competing_executed(LostVenue::Competing(EXECUTED))]
#[case::no_fence_configured(LostVenue::NoFence)]
#[case::read_refused(LostVenue::ReadRefused)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unanswered_create_resolves_only_by_its_own_proof(#[case] venue: LostVenue) {
    let mut system_rx = system_events();
    let mut lost = lost_create(venue != LostVenue::NoFence).await;
    let (id, create, state) = (lost.id, lost.create.clone(), Arc::clone(&lost.state));
    let nonce = create["Nonce"].as_i64().unwrap();
    let index = create["ClientOrderIndex"].as_i64().unwrap();
    let create_hash = hash(&state, 14, &create);
    let sent = state.send_txs().await.len();
    match venue {
        LostVenue::CreateFailed => {
            list_tx(
                &state,
                &create_hash,
                json!({"status": FAILED, "event_info": "{\"ae\":\"invalid price\"}"}),
            )
            .await;
            state.next_nonce.store(nonce + 1, Ordering::Release);
        }
        LostVenue::CreatePending {
            status,
            nonce_moved,
        } => {
            list_tx(&state, &create_hash, json!({"status": status})).await;
            if nonce_moved {
                state.next_nonce.store(nonce + 1, Ordering::Release);
            }
        }
        LostVenue::CreateFilledAtOnce => {
            list_tx(&state, &create_hash, json!({"status": EXECUTED})).await;
            let row = create_row(&create, "filled", "0.0050");
            *state.account_orders_response.lock().await = Some(http_orders_payload(&[row], None));
            let mut trade = http_trade_fixture(19_209_006_921, index);
            trade["size"] = json!("0.0050");
            trade["price"] = json!("2361.31");
            *state.trades_response.lock().await = Some(json!({"code":200,"trades":[trade]}));
            state.next_nonce.store(nonce + 1, Ordering::Release);
        }
        LostVenue::Competing(status) => {
            // Another transaction at the create's nonce, under a hash we never signed: the
            // adapter never reads it.
            let row = json!({"status": status, "type": 15, "nonce": nonce, "info": "{}"});
            list_tx(&state, &"ab".repeat(32), row).await;
            state.next_nonce.store(nonce + 1, Ordering::Release);
        }
        LostVenue::ReadRefused => {
            list_tx(
                &state,
                &create_hash,
                json!({"code": 20013, "message": "invalid auth"}),
            )
            .await;
        }
        LostVenue::FenceExecuted
        | LostVenue::FenceFailed
        | LostVenue::FencePending
        | LostVenue::FenceMalformed
        | LostVenue::NoFence => {}
    }

    lost.client.query_order(query(id)).unwrap();

    let mut fence_hash = None;
    if matches!(
        venue,
        LostVenue::FenceExecuted | LostVenue::FenceFailed | LostVenue::FencePending | LostVenue::FenceMalformed
    ) {
        let fence = next_fence(&state, sent).await;
        assert_eq!(fence["Nonce"], nonce, "the fence takes the create's nonce");
        assert_eq!(fence["TimeInForce"], 1, "fence is the scheduled refresh");
        let fenced = hash(&state, 16, &fence);
        match venue {
            LostVenue::FenceExecuted => fence_executes(&state, &fence).await,
            LostVenue::FenceFailed => list_tx(&state, &fenced, json!({"status": FAILED})).await,
            LostVenue::FencePending => list_tx(&state, &fenced, json!({"status": PENDING})).await,
            _ => {
                list_tx(&state, &fenced, json!({"status": EXECUTED, "nonce": nonce + 1})).await;
            }
        }
        fence_hash = Some(fenced);
    }

    let outcome = next_event_matching(&mut lost.rx, Duration::from_secs(6), |e| {
        matches!(
            e,
            ExecutionEvent::Order(OrderEventAny::Rejected(_)) | ExecutionEvent::Report(_)
        )
    })
    .await;

    let frames = state.send_txs().await;
    match venue {
        LostVenue::FenceExecuted | LostVenue::CreateFailed => {
            let Some(ExecutionEvent::Order(rejected)) = outcome else {
                panic!("expected the lost create rejected, was {outcome:?}")
            };
            let reason = assert_lost(&rejected, id, nonce, index);
            assert!(reason.contains(create_hash.as_str()), "{reason}");
            if venue == LostVenue::FenceExecuted {
                assert!(reason.contains(fence_hash.as_deref().unwrap()), "{reason}");
            } else {
                assert!(reason.contains("invalid price"), "{reason}");
            }
            lost.engine.process(&rejected);
            assert_eq!(
                lost.cache.borrow().order(&id).unwrap().status(),
                OrderStatus::Rejected
            );
            assert!(!lost.client.dispatch.order_identities.contains_key(&id));
            assert_eq!(lost.client.dispatch.resolve_client_order_index(index), None);
            assert_eq!(
                fences_after(&frames, sent),
                usize::from(venue == LostVenue::FenceExecuted)
            );
            resolved(&mut system_rx).await;
            // The allocator resumes from the venue: the next send takes the next nonce.
            assert_eq!(next_send_nonce(&mut lost, "O-NEXT").await, nonce + 1);
        }
        LostVenue::CreateFilledAtOnce => {
            // Landed, not lost: no reject, no fence, and the unanswered entry is settled. The
            // report may or may not be published yet depending on fill recovery.
            assert!(
                matches!(outcome, None | Some(ExecutionEvent::Report(_))),
                "{outcome:?}"
            );
            assert_eq!(
                lost.client.dispatch.pending_sendtx_len(),
                0,
                "the landed create is settled"
            );
            assert!(lost.client.dispatch.order_identities.contains_key(&id));
            assert_eq!(sendtx_frames_after(&frames, sent), vec![]);
            resolved(&mut system_rx).await;
        }
        LostVenue::FenceFailed
        | LostVenue::FencePending
        | LostVenue::FenceMalformed
        | LostVenue::CreatePending { .. }
        | LostVenue::Competing(_)
        | LostVenue::NoFence
        | LostVenue::ReadRefused => {
            // No proof of our own: the create stays unresolved for the session's backstop.
            assert!(outcome.is_none(), "{outcome:?}");
            assert_eq!(
                lost.cache.borrow().order(&id).unwrap().status(),
                OrderStatus::Submitted
            );
            assert!(lost.client.dispatch.order_identities.contains_key(&id));
            let expected_fences = usize::from(matches!(
                venue,
                LostVenue::FenceFailed
                    | LostVenue::FencePending
                    | LostVenue::FenceMalformed
                    | LostVenue::CreatePending {
                        nonce_moved: false,
                        ..
                    }
            ));
            assert_eq!(
                fences_after(&frames, sent),
                expected_fences,
                "one fence at most"
            );
            // Unresolved within the claim's deadline: fail closed.
            nonce_alarm(&mut system_rx).await;
            assert!(!lost.client.dispatch.lost_window_open(), "the window closed");
            assert!(lost.client.nonce_submission_gate.try_write().is_ok(), "the gate is free");
        }
    }

    state.hold_send_tx_acks.store(false, Ordering::Release);
    lost.client.disconnect().await.unwrap();
}

/// Two queries of one lost create: one claims the window, the other is answered as stock.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_queries_resolve_once() {
    let Lost {
        mut client,
        mut rx,
        state,
        id,
        create,
        ..
    } = lost_create(true).await;
    let sent = state.send_txs().await.len();
    client.query_order(query(id)).unwrap();
    client.query_order(query(id)).unwrap();
    let fence = next_fence(&state, sent).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    fence_executes(&state, &fence).await;
    lost_reject(&mut rx, id, &create).await;
    assert!(
        next_order_event(&mut rx, Duration::from_millis(500))
            .await
            .is_none()
    );
    assert_eq!(fences_after(&state.send_txs().await, sent), 1);
    state.hold_send_tx_acks.store(false, Ordering::Release);
    client.disconnect().await.unwrap();
}

/// (a) A nonce refresh already awaiting its `nextNonce` read when the create is claimed: the
/// resolver's exclusive gate waits for it, nothing signs after it commits (a submit is refused
/// in the window), and the fence alone takes `N`. (Round 5 refused this submit only because its
/// resolver happened to hold the gate; its hole, between the refresh's commit and the
/// resolver's gate, is too narrow for the loopback to force.)
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refresh_in_flight_at_the_claim_never_frees_the_fence_nonce() {
    let mut lost = lost_create_after(true, &["O-E"]).await;
    let (id, create, state) = (lost.id, lost.create.clone(), Arc::clone(&lost.state));
    let nonce = create["Nonce"].as_i64().unwrap();
    let (earlier, earlier_info) = lost.earlier[0].clone();
    let sent = state.send_txs().await.len();
    let mut requested = state.next_nonce_requested.subscribe();
    state
        .next_nonce_response_delay_ms
        .store(400, Ordering::Release);
    // The venue refuses the earlier create by its hash: a 21104 hard refresh starts.
    answer(&state, &hash(&state, 14, &earlier_info), 21104);
    let refused = next_event_matching(&mut lost.rx, Duration::from_secs(2), |e| {
        matches!(e, ExecutionEvent::Order(OrderEventAny::Rejected(r)) if r.client_order_id == earlier)
    })
    .await;
    assert!(refused.is_some(), "the earlier create is refused");
    tokio::time::timeout(Duration::from_secs(3), requested.recv())
        .await
        .unwrap()
        .unwrap();
    // The create is claimed while the refresh's read is held.
    lost.client.query_order(query(id)).unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await; // the refresh has committed
    let steal = limit_order("O-STEAL");
    cache_order(&lost.cache, steal.clone());
    lost.client.submit_order(submit_command(&steal)).unwrap();
    refused_in_window(&mut lost.rx, steal.client_order_id()).await;

    state
        .next_nonce_response_delay_ms
        .store(0, Ordering::Release);
    let fence = next_fence(&state, sent).await;
    assert_eq!(fence["Nonce"], nonce);
    fence_executes(&state, &fence).await;
    lost_reject(&mut lost.rx, id, &create).await;
    assert_eq!(
        sendtx_frames_after(&state.send_txs().await, sent),
        vec![(16, nonce)],
        "only the fence signed in the window"
    );
    assert_eq!(next_send_nonce(&mut lost, "O-NEXT").await, nonce + 1);
    state.hold_send_tx_acks.store(false, Ordering::Release);
    lost.client.disconnect().await.unwrap();
}

/// (b) In the window nothing else signs on the key: the scheduled dead-man refresh, a cancel and
/// a submit are refused locally. On the round-5 adapter the cancel signed.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_else_signs_in_the_window() {
    let mut lost = lost_create_after(true, &["O-E"]).await;
    let (id, create, state) = (lost.id, lost.create.clone(), Arc::clone(&lost.state));
    let nonce = create["Nonce"].as_i64().unwrap();
    let (earlier, earlier_info) = lost.earlier[0].clone();
    answer(&state, &hash(&state, 14, &earlier_info), 200); // accepted: nothing else in flight
    tokio::time::sleep(Duration::from_millis(100)).await;
    let sent = state.send_txs().await.len();
    // Hold the query's first order lookup: the window is open, the resolution not started.
    state
        .account_orders_response_blocked
        .store(true, Ordering::Release);
    let calls = state.account_orders_calls.load(Ordering::Acquire);
    lost.client.query_order(query(id)).unwrap();
    let started = std::time::Instant::now();
    while state.account_orders_calls.load(Ordering::Acquire) == calls {
        assert!(started.elapsed() < Duration::from_secs(3), "no order lookup");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    lost.client.scheduled_cancel_notify.notify_one();
    lost.client.cancel_order(cancel_command(earlier)).unwrap();
    refused_in_window(&mut lost.rx, earlier).await;
    let other = limit_order("O-OTHER");
    cache_order(&lost.cache, other.clone());
    lost.client.submit_order(submit_command(&other)).unwrap();
    refused_in_window(&mut lost.rx, other.client_order_id()).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        sendtx_frames_after(&state.send_txs().await, sent),
        vec![],
        "nothing signs in the window"
    );

    state
        .account_orders_response_blocked
        .store(false, Ordering::Release);
    state.account_orders_response_release.notify_waiters();
    let fence = next_fence(&state, sent).await;
    assert_eq!(fence["Nonce"], nonce);
    fence_executes(&state, &fence).await;
    lost_reject(&mut lost.rx, id, &create).await;
    assert_eq!(next_send_nonce(&mut lost, "O-NEXT").await, nonce + 1);
    state.hold_send_tx_acks.store(false, Ordering::Release);
    lost.client.disconnect().await.unwrap();
}

/// (c) The fence executes but its answer never arrives. The window still closes when the
/// resolution ends: the next send takes `N+1` (on the round-5 adapter the unanswered fence froze
/// the allocator: the next send took `N+2`). B's later `21104` arrives while the fence is still
/// unanswered on the socket, so no resync: the nonce alarm (round 8), and B's refused nonce is
/// freed as stock. The fence's late ack is then attributed by its hash and changes nothing.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unanswered_fence_does_not_hold_the_stream() {
    let mut system_rx = system_events();
    let mut lost = lost_create(true).await;
    let (id, create, state) = (lost.id, lost.create.clone(), Arc::clone(&lost.state));
    let nonce = create["Nonce"].as_i64().unwrap();
    let sent = state.send_txs().await.len();
    lost.client.query_order(query(id)).unwrap();
    let fence = next_fence(&state, sent).await;
    fence_executes(&state, &fence).await;
    lost_reject(&mut lost.rx, id, &create).await;
    assert!(!lost.client.dispatch.lost_window_open());

    let (next, info) = submit_unanswered(
        &mut lost.client,
        &mut lost.rx,
        &lost.cache,
        &mut lost.engine,
        &state,
        "O-B",
    )
    .await;
    assert_eq!(info["Nonce"], nonce + 1);
    resolved(&mut system_rx).await;
    // B is refused; the fence at `N` is still unanswered on the socket.
    answer(&state, &hash(&state, 14, &info), 21104);
    let refused = next_event_matching(&mut lost.rx, Duration::from_secs(2), |e| {
        matches!(e, ExecutionEvent::Order(OrderEventAny::Rejected(r)) if r.client_order_id == next)
    })
    .await;
    assert!(refused.is_some(), "B is refused");
    nonce_alarm(&mut system_rx).await;
    tokio::time::sleep(Duration::from_millis(300)).await; // a resync would land here
    assert_eq!(
        nonce_after_alarm(&mut lost, "O-C").await,
        nonce + 1,
        "B's refused nonce is next, the fence's is not"
    );

    // The fence's answer moves nothing back (O-C, denied, took no nonce).
    answer(&state, &hash(&state, 16, &fence), 200);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(nonce_after_alarm(&mut lost, "O-D").await, nonce + 1);
    state.hold_send_tx_acks.store(false, Ordering::Release);
    lost.client.disconnect().await.unwrap();
}

/// A at `N` has no answer and is not asked about yet; B at `N+1` is refused `21104`. A stock
/// resync would read `nextNonce` `N` and sign A's nonce again while A may still land: instead the
/// nonce alarm and no resync. B's refused nonce is freed as stock; A keeps its identity.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_21104_behind_an_unanswered_tx_raises_the_alarm_not_a_resync() {
    let mut system_rx = system_events();
    let mut lost = lost_create(true).await;
    let (id, create, state) = (lost.id, lost.create.clone(), Arc::clone(&lost.state));
    let nonce = create["Nonce"].as_i64().unwrap();
    let (later, info) = submit_unanswered(
        &mut lost.client,
        &mut lost.rx,
        &lost.cache,
        &mut lost.engine,
        &state,
        "O-B",
    )
    .await;
    assert_eq!(info["Nonce"], nonce + 1);
    answer(&state, &hash(&state, 14, &info), 21104);
    let refused = next_event_matching(&mut lost.rx, Duration::from_secs(2), |e| {
        matches!(e, ExecutionEvent::Order(OrderEventAny::Rejected(r)) if r.client_order_id == later)
    })
    .await;
    assert!(refused.is_some(), "B is refused");
    nonce_alarm(&mut system_rx).await;
    tokio::time::sleep(Duration::from_millis(300)).await; // a resync would land here
    assert_eq!(
        nonce_after_alarm(&mut lost, "O-C").await,
        nonce + 1,
        "A's nonce would be issued again"
    );
    assert_eq!(
        lost.cache.borrow().order(&id).unwrap().status(),
        OrderStatus::Submitted
    );
    state.hold_send_tx_acks.store(false, Ordering::Release);
    lost.client.disconnect().await.unwrap();
}

/// (d) B at `N+1` is in flight when A at `N` is lost: no fence until B answers by its hash, then
/// the fence alone takes `N`. On the round-5 adapter the fence went out at once.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_drain_waits_for_every_other_tx() {
    let mut lost = lost_create(true).await;
    let (id, create, state) = (lost.id, lost.create.clone(), Arc::clone(&lost.state));
    let nonce = create["Nonce"].as_i64().unwrap();
    let (later, info) = submit_unanswered(
        &mut lost.client,
        &mut lost.rx,
        &lost.cache,
        &mut lost.engine,
        &state,
        "O-B",
    )
    .await;
    assert_eq!(info["Nonce"], nonce + 1);
    let sent = state.send_txs().await.len();
    lost.client.query_order(query(id)).unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        fences_after(&state.send_txs().await, sent),
        0,
        "no fence while B is unanswered"
    );
    answer(&state, &hash(&state, 14, &info), 21104);
    let refused = next_event_matching(&mut lost.rx, Duration::from_secs(2), |e| {
        matches!(e, ExecutionEvent::Order(OrderEventAny::Rejected(r)) if r.client_order_id == later)
    })
    .await;
    assert!(refused.is_some(), "B is refused");
    let fence = next_fence(&state, sent).await;
    assert_eq!(fence["Nonce"], nonce);
    fence_executes(&state, &fence).await;
    lost_reject(&mut lost.rx, id, &create).await;
    assert_eq!(next_send_nonce(&mut lost, "O-NEXT").await, nonce + 1);
    state.hold_send_tx_acks.store(false, Ordering::Release);
    lost.client.disconnect().await.unwrap();
}

/// (e) In the window an answer that names no queued tx by hash (hashless, or an unknown hash)
/// raises the nonce alarm: no resync, no fence, the resolution stops, and the next send
/// continues past both creates. (Round 5 had fenced already: it did not wait for B.)
#[rstest]
#[case::hashless(None)]
#[case::unknown_hash(Some("ab"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unattributed_answer_in_the_window_stops(#[case] unknown: Option<&str>) {
    let mut system_rx = system_events();
    let mut lost = lost_create(true).await;
    let (id, create, state) = (lost.id, lost.create.clone(), Arc::clone(&lost.state));
    let nonce = create["Nonce"].as_i64().unwrap();
    let (later, _) = submit_unanswered(
        &mut lost.client,
        &mut lost.rx,
        &lost.cache,
        &mut lost.engine,
        &state,
        "O-B",
    )
    .await;
    let sent = state.send_txs().await.len();
    lost.client.query_order(query(id)).unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await; // draining: B is in flight
    match unknown {
        None => state.push_frame(&json!({
            "type": "jsonapi/sendtx",
            "code": 21104,
            "message": "invalid nonce",
        })),
        Some(prefix) => answer(&state, &prefix.repeat(32), 21104),
    }
    nonce_alarm(&mut system_rx).await;
    let early = next_order_event(&mut lost.rx, Duration::from_millis(1000)).await;
    assert!(early.is_none(), "neither create is settled, was {early:?}");
    for order in [id, later] {
        assert_eq!(
            lost.cache.borrow().order(&order).unwrap().status(),
            OrderStatus::Submitted
        );
    }
    assert_eq!(fences_after(&state.send_txs().await, sent), 0, "no fence");
    assert!(!lost.client.dispatch.lost_window_open(), "the resolution stopped");
    assert_eq!(nonce_after_alarm(&mut lost, "O-AFTER").await, nonce + 2, "no resync");
    state.hold_send_tx_acks.store(false, Ordering::Release);
    lost.client.disconnect().await.unwrap();
}

/// Lost create A at `N` is claimed; B at `N+1` is pending too. A hashless `21104` arrives while
/// the first order lookup (before any transaction or nonce read) is still in flight. The claim
/// was taken synchronously, so the refusal is not attributed: the client raises the nonce alarm
/// and does not resync, and the resolution never fences.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hashless_refusal_during_the_first_order_lookup_raises_the_alarm() {
    let mut system_rx = system_events();
    let mut lost = lost_create(true).await;
    let (id, create, state) = (lost.id, lost.create.clone(), Arc::clone(&lost.state));
    let nonce = create["Nonce"].as_i64().unwrap();
    let (later, info) = submit_unanswered(
        &mut lost.client,
        &mut lost.rx,
        &lost.cache,
        &mut lost.engine,
        &state,
        "O-LATER",
    )
    .await;
    assert_eq!(info["Nonce"], nonce + 1);
    let sent = state.send_txs().await.len();
    // Hold the query's first order lookup.
    state
        .account_orders_response_blocked
        .store(true, Ordering::Release);
    let calls = state.account_orders_calls.load(Ordering::Acquire);
    lost.client.query_order(query(id)).unwrap();
    let started = std::time::Instant::now();
    while state.account_orders_calls.load(Ordering::Acquire) == calls {
        assert!(started.elapsed() < Duration::from_secs(3), "no order lookup");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    state.push_frame(&json!({
        "type": "jsonapi/sendtx",
        "code": 21104,
        "message": "invalid nonce",
    }));
    nonce_alarm(&mut system_rx).await;
    state
        .account_orders_response_blocked
        .store(false, Ordering::Release);
    state.account_orders_response_release.notify_waiters();

    let early = next_order_event(&mut lost.rx, Duration::from_millis(1500)).await;
    assert!(early.is_none(), "neither create is settled, was {early:?}");
    for order in [id, later] {
        assert_eq!(
            lost.cache.borrow().order(&order).unwrap().status(),
            OrderStatus::Submitted
        );
    }
    assert_eq!(fences_after(&state.send_txs().await, sent), 0, "no fence");
    assert_eq!(nonce_after_alarm(&mut lost, "O-AFTER").await, nonce + 2, "no resync");
    state.hold_send_tx_acks.store(false, Ordering::Release);
    lost.client.disconnect().await.unwrap();
}

/// (f) The create wins the race with its fence at `N`, and the private stream accepts it while
/// the resolver still waits for the losing fence: the resolution is not over (no report, no
/// signal) until that fence has answered by its hash (inside the window, so its refusal resyncs
/// nothing). Then the one signal, and the stream resumes at `N+1`. On the round-5 adapter the
/// create was reported before the fence's answer.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_create_winning_over_its_fence_waits_for_the_fence() {
    let mut system_rx = system_events();
    let mut lost = lost_create(true).await;
    let (id, create, state) = (lost.id, lost.create.clone(), Arc::clone(&lost.state));
    let nonce = create["Nonce"].as_i64().unwrap();
    let sent = state.send_txs().await.len();
    lost.client.query_order(query(id)).unwrap();
    let fence = next_fence(&state, sent).await;
    assert_eq!(fence["Nonce"], nonce);
    let fenced = hash(&state, 16, &fence);
    // The create took the nonce first; the fence failed at the venue.
    list_tx(
        &state,
        &fenced,
        json!({"status": FAILED, "event_info": "{\"ae\":\"invalid nonce\"}"}),
    )
    .await;
    list_open_order(&state, &create).await;
    list_tx(&state, &hash(&state, 14, &create), json!({"status": EXECUTED})).await;
    state.next_nonce.store(nonce + 1, Ordering::Release);
    // The private stream accepts the create, independently of the resolution.
    let index = create["ClientOrderIndex"].as_i64().unwrap();
    state.push_frame(&json!({
        "type": "update/account_all_orders",
        "channel": format!("account_all_orders:{TEST_ACCOUNT_INDEX}"),
        "orders": {"0": [account_all_orders_open_entry(index, "562947905631053", &index.to_string(), nonce)]},
    }));
    let accepted = next_event_matching(&mut lost.rx, Duration::from_secs(2), |e| {
        matches!(e, ExecutionEvent::Order(OrderEventAny::Accepted(_)))
    })
    .await;
    assert!(accepted.is_some(), "the private stream accepts the create");
    let early = next_event_matching(&mut lost.rx, Duration::from_millis(800), |e| {
        matches!(e, ExecutionEvent::Report(_))
    })
    .await;
    assert!(early.is_none(), "reported before the fence answered: {early:?}");
    assert!(
        nonce_stream(&mut system_rx, Duration::from_millis(100)).await.is_none(),
        "the resolution ended before the fence answered"
    );
    assert!(lost.client.dispatch.lost_window_open());

    answer(&state, &fenced, 21104);
    resolved(&mut system_rx).await;
    assert!(!lost.client.dispatch.nonce_stream_ambiguous());
    assert_eq!(next_send_nonce(&mut lost, "O-B").await, nonce + 1);
    state.hold_send_tx_acks.store(false, Ordering::Release);
    lost.client.disconnect().await.unwrap();
}

/// The create's own answer arrives in the window, by its hash: the stock path settles it, and
/// the resolution ends once its fence is settled too.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_creates_own_answer_in_the_window_settles_it() {
    let mut lost = lost_create(true).await;
    let (id, create, state) = (lost.id, lost.create.clone(), Arc::clone(&lost.state));
    let nonce = create["Nonce"].as_i64().unwrap();
    let sent = state.send_txs().await.len();
    lost.client.query_order(query(id)).unwrap();
    let fence = next_fence(&state, sent).await;
    answer(&state, &hash(&state, 14, &create), 21104);
    let refused = next_event_matching(&mut lost.rx, Duration::from_secs(2), |e| {
        matches!(e, ExecutionEvent::Order(OrderEventAny::Rejected(r)) if r.client_order_id == id)
    })
    .await;
    let Some(ExecutionEvent::Order(OrderEventAny::Rejected(refused))) = refused else {
        panic!("expected the create refused, was {refused:?}")
    };
    assert!(refused.reason.as_str().starts_with("LIGHTER_21104"), "{}", refused.reason);
    fence_executes(&state, &fence).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(!lost.client.dispatch.lost_window_open());
    assert!(!lost.client.dispatch.nonce_stream_ambiguous());
    assert_eq!(next_send_nonce(&mut lost, "O-NEXT").await, nonce + 1);
    state.hold_send_tx_acks.store(false, Ordering::Release);
    lost.client.disconnect().await.unwrap();
}

/// The claim's one deadline covers its first order lookup: a lookup stalled past it ends the
/// claim unresolved, with the nonce alarm, the window closed and the gate released. No fence.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_first_lookup_ends_in_the_alarm() {
    let mut system_rx = system_events();
    let mut lost = lost_create(true).await;
    let (id, state) = (lost.id, Arc::clone(&lost.state));
    let sent = state.send_txs().await.len();
    state
        .account_orders_response_blocked
        .store(true, Ordering::Release);
    lost.client.query_order(query(id)).unwrap();
    assert!(lost.client.dispatch.lost_window_open());
    nonce_alarm(&mut system_rx).await;
    assert!(!lost.client.dispatch.lost_window_open());
    assert!(lost.client.nonce_submission_gate.try_write().is_ok(), "the gate is free");
    assert_eq!(fences_after(&state.send_txs().await, sent), 0, "no fence");
    assert_eq!(
        lost.cache.borrow().order(&id).unwrap().status(),
        OrderStatus::Submitted
    );
    state
        .account_orders_response_blocked
        .store(false, Ordering::Release);
    state.account_orders_response_release.notify_waiters();
    state.hold_send_tx_acks.store(false, Ordering::Release);
    lost.client.disconnect().await.unwrap();
}

/// The create's hashed success arrives while the resolver reads `nextNonce` for its fence, and the
/// venue's REST still says `N`. Answers only record in the window, and the resolver revalidates
/// after the read: no fence, and the stream resumes at `N+1`, not `N`. (Round 6 fenced at `N`,
/// and its `refresh(N)` erased the accepted nonce.)
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_accept_during_the_fence_read_is_kept() {
    let mut system_rx = system_events();
    let mut lost = lost_create(true).await;
    let (id, create, state) = (lost.id, lost.create.clone(), Arc::clone(&lost.state));
    let nonce = create["Nonce"].as_i64().unwrap();
    let sent = state.send_txs().await.len();
    let mut requested = state.next_nonce_requested.subscribe();
    state
        .next_nonce_response_delay_ms
        .store(400, Ordering::Release);
    lost.client.query_order(query(id)).unwrap();
    tokio::time::timeout(Duration::from_secs(3), requested.recv())
        .await
        .unwrap()
        .unwrap();
    answer(&state, &hash(&state, 14, &create), 200);
    resolved(&mut system_rx).await;
    assert_eq!(fences_after(&state.send_txs().await, sent), 0, "no fence");
    state
        .next_nonce_response_delay_ms
        .store(0, Ordering::Release);
    assert_eq!(next_send_nonce(&mut lost, "O-NEXT").await, nonce + 1);
    state.hold_send_tx_acks.store(false, Ordering::Release);
    lost.client.disconnect().await.unwrap();
}

/// After the venue proves the create lost, the create may still answer, and responses can
/// arrive out of order. Its late hashless refusal, arriving while the next order is the sole
/// pending tx on the connection, is never given to that order and leaves the stream alone (a
/// refresh could free the next order's nonce while it may still apply): the nonce alarm.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hashless_answer_after_a_lost_create_is_not_attributed() {
    let mut system_rx = system_events();
    let Lost {
        mut client,
        mut rx,
        cache,
        mut engine,
        state,
        id,
        create,
        ..
    } = lost_create(true).await;
    let nonce = create["Nonce"].as_i64().unwrap();
    let sent = state.send_txs().await.len();
    client.query_order(query(id)).unwrap();
    let fence = next_fence(&state, sent).await;
    fence_executes(&state, &fence).await;
    let rejected = next_order_event(&mut rx, Duration::from_secs(6))
        .await
        .unwrap();
    assert_lost(
        &rejected,
        id,
        nonce,
        create["ClientOrderIndex"].as_i64().unwrap(),
    );
    engine.process(&rejected);
    resolved(&mut system_rx).await;
    // The fence's answer arrives; of ours only the next order will be outstanding.
    answer(&state, &hash(&state, 16, &fence), 200);
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (next, info) =
        submit_unanswered(&mut client, &mut rx, &cache, &mut engine, &state, "O-NEXT").await;
    assert_eq!(info["Nonce"], nonce + 1);
    // The lost create's own delayed refusal, without a hash. The venue's nextNonce is still the
    // next order's: a refresh now would issue that nonce again.
    state.next_nonce.store(nonce + 1, Ordering::Release);
    state.push_frame(&json!({
        "type": "jsonapi/sendtx",
        "code": 21104,
        "message": "invalid nonce",
    }));
    let early = next_order_event(&mut rx, Duration::from_millis(800)).await;
    assert!(
        early.is_none(),
        "the next order must keep its identity, was {early:?}"
    );
    assert_eq!(
        cache.borrow().order(&next).unwrap().status(),
        OrderStatus::Submitted
    );
    nonce_alarm(&mut system_rx).await;

    // The stream was left alone: the next nonce is past the next order's (the create is denied).
    let order = limit_order("O-AFTER");
    let after = create_denied_by_nonce_alarm(&mut client, &mut rx, &cache, &state, &order).await;
    assert_eq!(after, nonce + 2, "the next order's nonce would be issued again");
    state.hold_send_tx_acks.store(false, Ordering::Release);
    client.disconnect().await.unwrap();
}

/// The resolver's task is cancelled with its fence written and unanswered: the claim, dropped
/// unfinished, raises the nonce alarm, closes the window and releases the gate.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_resolver_releases_the_window_and_raises_the_alarm() {
    let mut system_rx = system_events();
    let mut lost = lost_create(true).await;
    let (id, state) = (lost.id, Arc::clone(&lost.state));
    let sent = state.send_txs().await.len();
    lost.client.query_order(query(id)).unwrap();
    next_fence(&state, sent).await;
    assert!(lost.client.dispatch.lost_window_open());
    assert!(lost.client.nonce_submission_gate.try_write().is_err(), "the resolver holds the gate");
    lost.client.pending_tasks.abort();
    nonce_alarm(&mut system_rx).await;
    let started = std::time::Instant::now();
    while lost.client.dispatch.lost_window_open() {
        assert!(started.elapsed() < Duration::from_secs(2), "the window stays open");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(lost.client.nonce_submission_gate.try_write().is_ok(), "the gate is free");
    state.hold_send_tx_acks.store(false, Ordering::Release);
    let _ = lost.client.disconnect().await;
}

/// An unanswered IOC create is not claimed by the lost-create window, even with the venue's
/// `nextNonce` at its nonce: its client index may be reused once it is terminal, so only the
/// upstream receipt probe resolves it, by its own transaction hash (`exec_client.rs`
/// `test_query_recovers_unanswered_ioc_on_connected_socket`). No fence is signed, the window
/// stays closed, nothing is reported on the nonce stream, and the IOC keeps its nonce.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unanswered_ioc_create_is_left_to_its_receipt_probe() {
    let mut system_rx = system_events();
    let (addr, state) = start_server().await;
    let mut config = build_config(addr);
    config.scheduled_cancel_timeout_secs = Some(420);
    let (mut client, mut rx, cache) = build_client_with(config);
    client.connect().await.unwrap();
    let armed = state.send_txs().await.len() as i64;
    state
        .next_nonce
        .store(TEST_NEXT_NONCE + armed, Ordering::Release);
    set_message_bus(Rc::new(RefCell::new(MessageBus::new(
        trader_id(),
        UUID4::new(),
        None,
        None,
    ))));
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
    state.hold_send_tx_acks.store(true, Ordering::Release);
    state.tx_rows_only.store(true, Ordering::Release);

    let order = make_limit_order(
        "O-LOST-IOC",
        OrderSide::Buy,
        Quantity::from("0.0050"),
        Price::from("2361.31"),
        TimeInForce::Ioc,
        false,
        false,
    );
    let id = order.client_order_id();
    cache_order(&cache, order.clone());
    let before = state.send_txs().await.len();
    client.submit_order(submit_command(&order)).unwrap();
    let submitted = next_order_event(&mut rx, Duration::from_secs(2))
        .await
        .expect("submitted");
    assert!(matches!(submitted, OrderEventAny::Submitted(_)));
    engine.process(&submitted);
    await_send_tx_count(&state, before + 1).await;
    let create = send_tx_info(&state.send_txs().await[before]);
    let nonce = create["Nonce"].as_i64().unwrap();
    let index = create["ClientOrderIndex"].as_i64().unwrap();
    state.next_nonce.store(nonce, Ordering::Release);
    let sent = state.send_txs().await.len();
    let tx_calls = state.tx_calls.load(Ordering::Acquire);

    client.query_order(query(id)).unwrap();
    assert!(
        !client.dispatch.lost_window_open(),
        "an IOC create never opens the lost-create window"
    );
    // The receipt probe reads the create's own transaction by hash (not listed here).
    wait_until_async(
        || async { state.tx_calls.load(Ordering::Acquire) > tx_calls },
        Duration::from_secs(2),
    )
    .await;
    assert!(
        next_order_event(&mut rx, Duration::from_millis(600))
            .await
            .is_none()
    );
    assert_eq!(
        sendtx_frames_after(&state.send_txs().await, sent),
        vec![],
        "no fence is signed at the IOC's nonce"
    );
    assert!(!client.dispatch.lost_window_open());
    assert!(!client.dispatch.nonce_stream_ambiguous());
    assert!(
        nonce_stream(&mut system_rx, Duration::from_millis(200))
            .await
            .is_none(),
        "no lost-create resolution ran"
    );
    assert_eq!(
        cache.borrow().order(&id).unwrap().status(),
        OrderStatus::Submitted
    );
    assert!(
        client
            .dispatch
            .create_submission_is_pending(&id, index, nonce)
    );
    state.hold_send_tx_acks.store(false, Ordering::Release);
    client.disconnect().await.unwrap();
}
