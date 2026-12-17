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

//! Lighter-specific custom data types.
//!
//! These types carry Lighter domain data through the Nautilus data engine as
//! [`CustomData`](nautilus_model::data::CustomData).

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    custom_data,
    enums::AggressorSide,
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
    types::{Price, Quantity},
};
#[cfg(feature = "arrow")]
use nautilus_serialization::arrow_custom_data;

use crate::{
    common::{
        enums::LighterTradeType,
        parse::{parse_millis_to_nanos, price_from_decimal, quantity_from_decimal},
    },
    http::{models::LighterTrade, parse::aggressor_side_from_is_maker_ask},
};

/// The custom data type name of [`LighterPublicTrade`].
pub const LIGHTER_PUBLIC_TRADE: &str = "LighterPublicTrade";

/// A complete public Lighter trade with the venue's execution clock and order identities.
///
/// [`TradeTick`](nautilus_model::data::TradeTick) keeps the block `timestamp` (milliseconds) as
/// `ts_event`. This opt-in type keeps what that drops: `ts_event` is the venue
/// `transaction_time` (microseconds, when the trade executed), `block_time` the block
/// `timestamp`, plus the block height, trade type, both order indexes, client order indexes and
/// accounts. It is self-contained, so one catalog stream replays without a join; `trade_id`
/// equals the matching `TradeTick.trade_id`.
#[cfg_attr(feature = "arrow", arrow_custom_data)]
#[custom_data]
pub struct LighterPublicTrade {
    /// The instrument ID for this trade.
    pub instrument_id: InstrumentId,
    /// The trade price at the instrument's precision.
    pub price: Price,
    /// The trade size at the instrument's precision.
    pub size: Quantity,
    /// The aggressor side (`BUY` when the maker is the ask).
    #[custom_data_field(native_enum)]
    pub aggressor_side: AggressorSide,
    /// Venue trade identifier, equal to the `TradeTick` trade ID.
    pub trade_id: String,
    /// Venue trade type (`trade`, `liquidation`, `deleverage`, `market-settlement`).
    #[custom_data_field(native_enum)]
    pub trade_type: LighterTradeType,
    /// Hash of the transaction that executed the trade.
    pub tx_hash: String,
    /// Height of the block that holds the transaction.
    pub block_height: i64,
    /// Block `timestamp` (venue milliseconds), the `TradeTick` clock.
    pub block_time: UnixNanos,
    /// Whether the maker order is the ask.
    pub is_maker_ask: bool,
    /// Ask order index.
    pub ask_id: i64,
    /// Bid order index.
    pub bid_id: i64,
    /// Ask client order index.
    pub ask_client_id: i64,
    /// Bid client order index.
    pub bid_client_id: i64,
    /// Ask account index.
    pub ask_account_id: i64,
    /// Bid account index.
    pub bid_account_id: i64,
    /// Venue `transaction_time`: when the trade executed (microsecond precision).
    pub ts_event: UnixNanos,
    /// UNIX timestamp (nanoseconds) when the instance was initialized.
    pub ts_init: UnixNanos,
}

impl LighterPublicTrade {
    /// The order index of the taker (the side that is not the maker).
    #[must_use]
    pub fn taker_order_id(&self) -> i64 {
        if self.is_maker_ask {
            self.bid_id
        } else {
            self.ask_id
        }
    }

    /// The order index of the maker.
    #[must_use]
    pub fn maker_order_id(&self) -> i64 {
        if self.is_maker_ask {
            self.ask_id
        } else {
            self.bid_id
        }
    }
}

// A `*_str` twin, when sent, must spell the same integer: a mismatch is a venue format change.
fn checked_id(value: i64, text: Option<&str>, field: &str) -> anyhow::Result<i64> {
    if let Some(text) = text {
        anyhow::ensure!(
            text == value.to_string(),
            "Lighter trade {field}_str `{text}` differs from {field} {value}",
        );
    }
    Ok(value)
}

/// Parses a Lighter trade into a [`LighterPublicTrade`].
///
/// # Errors
///
/// Returns an error if a price, size, clock or identifier does not convert exactly, the trade
/// type is unknown, or a `*_str` identifier differs from its integer.
pub fn parse_public_trade(
    trade: &LighterTrade,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<LighterPublicTrade> {
    anyhow::ensure!(
        trade.trade_type != LighterTradeType::Other,
        "unknown Lighter trade type for trade {}",
        trade.trade_id,
    );
    let trade_id = checked_id(trade.trade_id, trade.trade_id_str.as_deref(), "trade_id")?;
    let block_ms = u64::try_from(trade.timestamp).context("negative Lighter trade timestamp")?;
    let transaction_us =
        u64::try_from(trade.transaction_time).context("negative Lighter transaction_time")?;
    anyhow::ensure!(
        trade.block_height >= 0,
        "negative Lighter block_height {}",
        trade.block_height,
    );
    let ts_event = transaction_us
        .checked_mul(1_000)
        .context("Lighter transaction_time overflows nanoseconds")?;
    Ok(LighterPublicTrade::new(
        instrument.id(),
        price_from_decimal(trade.price, instrument.price_precision())?,
        quantity_from_decimal(trade.size, instrument.size_precision())?,
        aggressor_side_from_is_maker_ask(trade.is_maker_ask),
        trade_id.to_string(),
        trade.trade_type,
        trade.tx_hash.clone(),
        trade.block_height,
        parse_millis_to_nanos(block_ms)?,
        trade.is_maker_ask,
        checked_id(trade.ask_id, trade.ask_id_str.as_deref(), "ask_id")?,
        checked_id(trade.bid_id, trade.bid_id_str.as_deref(), "bid_id")?,
        checked_id(
            trade.ask_client_id,
            trade.ask_client_id_str.as_deref(),
            "ask_client_id",
        )?,
        checked_id(
            trade.bid_client_id,
            trade.bid_client_id_str.as_deref(),
            "bid_client_id",
        )?,
        trade.ask_account_id,
        trade.bid_account_id,
        UnixNanos::from(ts_event),
        ts_init,
    ))
}

/// Registers Lighter custom data types.
///
/// Safe to call multiple times (idempotent via internal `Once` guards).
pub fn register_lighter_custom_data() {
    #[cfg(feature = "arrow")]
    nautilus_serialization::ensure_custom_data_registered::<LighterPublicTrade>();

    #[cfg(not(feature = "arrow"))]
    let _ = nautilus_model::data::ensure_custom_data_json_registered::<LighterPublicTrade>();
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        data::custom::CustomDataTrait,
        identifiers::{Symbol, Venue},
        instruments::CryptoPerpetual,
        types::Currency,
    };
    use rstest::rstest;

    use super::*;
    use crate::{http::parse::parse_trade_tick, websocket::messages::LighterWsFrame};

    fn frame_trade() -> LighterTrade {
        let frame: LighterWsFrame =
            serde_json::from_str(include_str!("../test_data/ws_trade_update.json")).unwrap();
        let LighterWsFrame::Trade { trades, .. } = frame else {
            panic!("expected a trade frame");
        };
        trades[0].clone()
    }

    fn instrument() -> InstrumentAny {
        InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(InstrumentId::new(
                    Symbol::new("ETH-PERP"),
                    Venue::new("LIGHTER"),
                ))
                .raw_symbol(Symbol::new("ETH-PERP"))
                .base_currency(Currency::from("ETH"))
                .quote_currency(Currency::from("USDC"))
                .settlement_currency(Currency::from("USDC"))
                .is_inverse(false)
                .price_precision(2)
                .size_precision(4)
                .price_increment(Price::from("0.01"))
                .size_increment(Quantity::from("0.0001"))
                .ts_event(UnixNanos::default())
                .ts_init(UnixNanos::default())
                .build()
                .unwrap(),
        )
    }

    #[rstest]
    fn test_public_trade_keeps_transaction_time_and_ids() {
        let trade = frame_trade();
        let instrument = instrument();
        let public = parse_public_trade(&trade, &instrument, UnixNanos::from(7)).unwrap();
        let tick = parse_trade_tick(&trade, &instrument, UnixNanos::from(7)).unwrap();

        // transaction_time 1773854156686065 us, block timestamp 1773854156654 ms.
        assert_eq!(public.ts_event.as_u64(), 1_773_854_156_686_065_000);
        assert_eq!(public.block_time.as_u64(), 1_773_854_156_654_000_000);
        assert_eq!(public.block_time, tick.ts_event);
        assert_eq!(public.trade_id, tick.trade_id.to_string());
        assert_eq!(public.price, tick.price);
        assert_eq!(public.size, tick.size);
        assert_eq!(public.aggressor_side, tick.aggressor_side);
        assert_eq!(public.aggressor_side, AggressorSide::Sell);
        assert_eq!(public.trade_type, LighterTradeType::Trade);
        assert_eq!(public.tx_hash, "019f2b9c");
        assert_eq!(public.block_height, 198_321_831);
        assert!(!public.is_maker_ask);
        assert_eq!(public.ask_id, 281_476_612_587_355);
        assert_eq!(public.bid_id, 562_948_334_068_259);
        assert_eq!(public.maker_order_id(), 562_948_334_068_259);
        assert_eq!(public.taker_order_id(), 281_476_612_587_355);
        assert_eq!(public.ask_client_id, 363_283);
        assert_eq!(public.bid_client_id, 23_004_521_241);
        assert_eq!(public.ask_account_id, 57_890);
        assert_eq!(public.bid_account_id, 317_068);
        assert_eq!(public.ts_init, UnixNanos::from(7));
        assert_eq!(LighterPublicTrade::type_name_static(), LIGHTER_PUBLIC_TRADE);
    }

    #[rstest]
    fn test_public_trade_refuses_unknown_type() {
        let mut trade = frame_trade();
        trade.trade_type = LighterTradeType::Other;
        let error = parse_public_trade(&trade, &instrument(), UnixNanos::default()).unwrap_err();
        assert!(error.to_string().contains("unknown Lighter trade type"));
    }

    #[rstest]
    #[case::trade_id("trade_id")]
    #[case::ask_id("ask_id")]
    #[case::bid_client_id("bid_client_id")]
    fn test_public_trade_refuses_mismatched_string_id(#[case] field: &str) {
        let mut trade = frame_trade();
        match field {
            "trade_id" => trade.trade_id_str = Some("1".to_string()),
            "ask_id" => trade.ask_id_str = Some("1".to_string()),
            _ => trade.bid_client_id_str = Some("1".to_string()),
        }
        let error = parse_public_trade(&trade, &instrument(), UnixNanos::default()).unwrap_err();
        assert!(
            error.to_string().contains(&format!("{field}_str")),
            "{error}"
        );
    }

    #[rstest]
    fn test_public_trade_refuses_negative_clock() {
        let mut trade = frame_trade();
        trade.transaction_time = -1;
        assert!(parse_public_trade(&trade, &instrument(), UnixNanos::default()).is_err());
    }

    /// Every trade in captured live frames (bench/capture/lighter.sh, `LIGHTER_REPLAY`) parses to
    /// a public trade that agrees with its `TradeTick`; prints REPLAY counts and clock gaps.
    #[rstest]
    fn test_public_trade_replay_matches_trade_tick() {
        let Ok(path) = std::env::var("LIGHTER_REPLAY") else {
            println!("REPLAY lighter: skipped (LIGHTER_REPLAY unset)");
            return;
        };
        let text = std::fs::read_to_string(&path).expect("LIGHTER_REPLAY file");
        let mut lines = text.lines();
        let header: serde_json::Value = serde_json::from_str(lines.next().unwrap()).unwrap();
        let instruments: std::collections::HashMap<i64, InstrumentAny> = header["markets"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(market, spec)| {
                let symbol = format!("{}-PERP", spec[0].as_str().unwrap());
                let price = u8::try_from(spec[1].as_u64().unwrap()).unwrap();
                let size = u8::try_from(spec[2].as_u64().unwrap()).unwrap();
                let instrument = CryptoPerpetual::builder()
                    .instrument_id(InstrumentId::new(
                        Symbol::new(&symbol),
                        Venue::new("LIGHTER"),
                    ))
                    .raw_symbol(Symbol::new(&symbol))
                    .base_currency(Currency::from("ETH"))
                    .quote_currency(Currency::from("USDC"))
                    .settlement_currency(Currency::from("USDC"))
                    .is_inverse(false)
                    .price_precision(price)
                    .size_precision(size)
                    .price_increment(Price::new(10f64.powi(-i32::from(price)), price))
                    .size_increment(Quantity::new(10f64.powi(-i32::from(size)), size))
                    .ts_event(UnixNanos::default())
                    .ts_init(UnixNanos::default())
                    .build()
                    .unwrap();
                (
                    market.parse().unwrap(),
                    InstrumentAny::CryptoPerpetual(instrument),
                )
            })
            .collect();
        let (mut frames, mut prints) = (0usize, 0usize);
        let mut types = std::collections::BTreeMap::<String, usize>::new();
        let mut gaps_us = Vec::new();
        for line in lines {
            let frame: LighterWsFrame = serde_json::from_str(line).unwrap();
            let (trades, liquidations) = match frame {
                LighterWsFrame::Trade {
                    trades,
                    liquidation_trades,
                    ..
                }
                | LighterWsFrame::TradeSnapshot {
                    trades,
                    liquidation_trades,
                    ..
                } => (trades, liquidation_trades),
                _ => continue,
            };
            frames += 1;
            for trade in trades.iter().chain(liquidations.iter()) {
                let instrument = &instruments[&trade.market_id];
                let tick = parse_trade_tick(trade, instrument, UnixNanos::from(1)).unwrap();
                let public = parse_public_trade(trade, instrument, UnixNanos::from(1))
                    .unwrap_or_else(|e| panic!("{e}: {line}"));
                assert_eq!(public.trade_id, tick.trade_id.to_string());
                assert_eq!(public.block_time, tick.ts_event);
                assert_eq!((public.price, public.size), (tick.price, tick.size));
                assert_eq!(public.aggressor_side, tick.aggressor_side);
                assert_eq!(
                    public.ts_event.as_u64(),
                    trade.transaction_time as u64 * 1_000
                );
                *types.entry(public.trade_type.to_string()).or_default() += 1;
                gaps_us.push(trade.transaction_time - trade.timestamp * 1_000);
                prints += 1;
            }
        }
        assert!(prints > 0, "no trades in {path}");
        gaps_us.sort_unstable();
        let q = |p: usize| gaps_us[(gaps_us.len() - 1) * p / 100];
        println!(
            "REPLAY lighter: {frames} frames, {prints} trades, types {types:?}, \
             transaction_time - block us p1 {} p50 {} p99 {}",
            q(1),
            q(50),
            q(99),
        );
    }

    #[rstest]
    fn test_register_lighter_custom_data_is_idempotent() {
        register_lighter_custom_data();
        register_lighter_custom_data();
    }

    #[cfg(feature = "arrow")]
    #[rstest]
    fn test_public_trade_arrow_round_trip() {
        use nautilus_model::data::Data;
        use nautilus_serialization::arrow::{DecodeDataFromRecordBatch, EncodeToRecordBatch};

        let mut original =
            parse_public_trade(&frame_trade(), &instrument(), UnixNanos::from(9)).unwrap();
        original.trade_type = LighterTradeType::MarketSettlement;
        let metadata = EncodeToRecordBatch::metadata(&original);
        let batch =
            LighterPublicTrade::encode_batch(&metadata, std::slice::from_ref(&original)).unwrap();
        for (name, kind) in [
            ("block_height", arrow::datatypes::DataType::Int64),
            ("ask_id", arrow::datatypes::DataType::Int64),
            ("is_maker_ask", arrow::datatypes::DataType::Boolean),
            ("trade_id", arrow::datatypes::DataType::Utf8),
        ] {
            assert_eq!(
                batch.schema().field_with_name(name).unwrap().data_type(),
                &kind
            );
        }
        let decoded = LighterPublicTrade::decode_data_batch(&metadata, batch).unwrap();
        let Data::Custom(custom) = &decoded[0] else {
            panic!("expected Data::Custom");
        };
        let trade = custom
            .data
            .as_any()
            .downcast_ref::<LighterPublicTrade>()
            .expect("expected LighterPublicTrade");
        assert_eq!(trade, &original);
    }
}
