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

use nautilus_core::{Params, UnixNanos};
use nautilus_model::{
    custom_data,
    data::DataType,
    enums::AggressorSide,
    identifiers::InstrumentId,
    types::{Price, Quantity},
};
#[cfg(feature = "arrow")]
use nautilus_serialization::arrow_custom_data;

use crate::common::enums::LighterTradeType;

/// The custom data type name of [`LighterPublicTrade`].
pub const LIGHTER_PUBLIC_TRADE: &str = "LighterPublicTrade";

/// A complete public Lighter trade, including the venue transaction clock and order identities.
///
/// This is opt-in adapter-specific data. It deliberately does not extend the generic
/// [`TradeTick`](nautilus_model::data::TradeTick), and is self-contained so one catalog stream
/// can be recorded and replayed without joining sidecar data.
///
/// The matching `TradeTick` has the same `trade_id` and uses the block `timestamp`
/// (milliseconds) as `ts_event`, kept here as `block_time`. Here `ts_event` is the venue
/// `transaction_time` (microseconds), which orders trades that share a block timestamp.
#[cfg_attr(
    feature = "arrow",
    arrow_custom_data(pyo3, stub_module = "nautilus_trader.adapters.lighter")
)]
#[custom_data(pyo3, stub_module = "nautilus_trader.adapters.lighter")]
pub struct LighterPublicTrade {
    /// The instrument ID for this trade.
    pub instrument_id: InstrumentId,
    /// The trade price normalized to the instrument's precision.
    pub price: Price,
    /// The trade size normalized to the instrument's precision.
    pub size: Quantity,
    /// The aggressor side, `BUY` when the maker order is the ask.
    #[custom_data_field(native_enum)]
    pub aggressor_side: AggressorSide,
    /// Lighter venue trade identifier, equal to the `TradeTick` trade ID.
    pub trade_id: String,
    /// The venue trade type.
    #[custom_data_field(native_enum)]
    pub trade_type: LighterTradeType,
    /// Hash of the transaction that executed the trade.
    pub tx_hash: String,
    /// Height of the block that contains the transaction.
    pub block_height: i64,
    /// UNIX timestamp (nanoseconds) of the block, from the venue `timestamp` (milliseconds).
    pub block_time: UnixNanos,
    /// Whether the maker order is the ask.
    pub is_maker_ask: bool,
    /// Venue order index of the ask.
    pub ask_id: i64,
    /// Venue order index of the bid.
    pub bid_id: i64,
    /// Client order index of the ask.
    pub ask_client_id: i64,
    /// Client order index of the bid.
    pub bid_client_id: i64,
    /// Account index of the ask.
    pub ask_account_id: i64,
    /// Account index of the bid.
    pub bid_account_id: i64,
    /// UNIX timestamp (nanoseconds) when the trade executed, from the venue `transaction_time`
    /// (microseconds).
    pub ts_event: UnixNanos,
    /// UNIX timestamp (nanoseconds) when the instance was initialized.
    pub ts_init: UnixNanos,
}

impl LighterPublicTrade {
    /// Returns the venue order index of the taker.
    #[must_use]
    pub fn taker_order_id(&self) -> i64 {
        if self.is_maker_ask {
            self.bid_id
        } else {
            self.ask_id
        }
    }

    /// Returns the venue order index of the maker.
    #[must_use]
    pub fn maker_order_id(&self) -> i64 {
        if self.is_maker_ask {
            self.ask_id
        } else {
            self.bid_id
        }
    }
}

/// Returns the [`DataType`] of [`LighterPublicTrade`] events for an instrument.
#[must_use]
pub fn lighter_public_trade_data_type(instrument_id: InstrumentId) -> DataType {
    let metadata = Params::new(
        [(
            "instrument_id".to_string(),
            serde_json::Value::String(instrument_id.to_string()),
        )]
        .into(),
    );
    DataType::new(
        LIGHTER_PUBLIC_TRADE,
        Some(metadata),
        Some(instrument_id.to_string()),
    )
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
    use rstest::rstest;

    use super::*;

    fn public_trade(is_maker_ask: bool) -> LighterPublicTrade {
        LighterPublicTrade::new(
            InstrumentId::from("ETH-PERP.LIGHTER"),
            Price::from("2181.83"),
            Quantity::from("0.1336"),
            AggressorSide::Sell,
            "16164557907".to_string(),
            LighterTradeType::MarketSettlement,
            "019f2b9c".to_string(),
            198_321_831,
            UnixNanos::from(1_773_854_156_654_000_000),
            is_maker_ask,
            281_476_612_587_355,
            562_948_334_068_259,
            363_283,
            23_004_521_241,
            57_890,
            317_068,
            UnixNanos::from(1_773_854_156_686_065_000),
            UnixNanos::from(1_773_854_156_700_000_000),
        )
    }

    #[rstest]
    fn test_register_lighter_custom_data_is_idempotent() {
        register_lighter_custom_data();
        register_lighter_custom_data();
    }

    #[rstest]
    #[case::maker_bid(false, 281_476_612_587_355, 562_948_334_068_259)]
    #[case::maker_ask(true, 562_948_334_068_259, 281_476_612_587_355)]
    fn test_public_trade_taker_and_maker_order_ids(
        #[case] is_maker_ask: bool,
        #[case] taker: i64,
        #[case] maker: i64,
    ) {
        let trade = public_trade(is_maker_ask);

        assert_eq!(trade.taker_order_id(), taker);
        assert_eq!(trade.maker_order_id(), maker);
    }

    #[rstest]
    fn test_public_trade_data_type_carries_instrument_metadata() {
        let instrument_id = InstrumentId::from("ETH-PERP.LIGHTER");

        let data_type = lighter_public_trade_data_type(instrument_id);

        assert_eq!(data_type.type_name(), LIGHTER_PUBLIC_TRADE);
        assert_eq!(data_type.identifier(), Some("ETH-PERP.LIGHTER"));
        assert_eq!(
            data_type
                .metadata()
                .and_then(|metadata| metadata.get("instrument_id"))
                .and_then(|value| value.as_str()),
            Some("ETH-PERP.LIGHTER"),
        );
    }

    #[cfg(feature = "arrow")]
    #[rstest]
    fn test_public_trade_arrow_schema_keeps_field_order() {
        use arrow::datatypes::DataType;
        use nautilus_serialization::arrow::ArrowSchemaProvider;

        let schema = LighterPublicTrade::get_schema(None);
        let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();

        assert_eq!(
            names,
            [
                "instrument_id",
                "price",
                "size",
                "aggressor_side",
                "trade_id",
                "trade_type",
                "tx_hash",
                "block_height",
                "block_time",
                "is_maker_ask",
                "ask_id",
                "bid_id",
                "ask_client_id",
                "bid_client_id",
                "ask_account_id",
                "bid_account_id",
                "ts_event",
                "ts_init",
            ],
        );

        for name in ["aggressor_side", "trade_type"] {
            assert_eq!(
                schema.field_with_name(name).unwrap().data_type(),
                &nautilus_serialization::arrow::enum_dictionary_data_type(),
            );
        }

        for name in ["block_height", "ask_id", "bid_account_id"] {
            assert_eq!(
                schema.field_with_name(name).unwrap().data_type(),
                &DataType::Int64,
            );
        }

        for name in ["block_time", "ts_event", "ts_init"] {
            assert_eq!(
                schema.field_with_name(name).unwrap().data_type(),
                &nautilus_serialization::arrow::timestamp_data_type(),
            );
        }
    }

    #[cfg(feature = "arrow")]
    #[rstest]
    fn test_public_trade_arrow_round_trip_preserves_fields() {
        use nautilus_model::data::Data;
        use nautilus_serialization::arrow::{DecodeDataFromRecordBatch, EncodeToRecordBatch};

        let original = public_trade(true);
        let metadata = EncodeToRecordBatch::metadata(&original);
        let batch =
            LighterPublicTrade::encode_batch(&metadata, std::slice::from_ref(&original)).unwrap();
        let decoded = LighterPublicTrade::decode_data_batch(&metadata, batch).unwrap();

        let Data::Custom(custom) = &decoded[0] else {
            panic!("Expected Data::Custom");
        };
        let trade = custom
            .data
            .as_any()
            .downcast_ref::<LighterPublicTrade>()
            .expect("expected LighterPublicTrade");
        assert_eq!(trade, &original);
    }
}
