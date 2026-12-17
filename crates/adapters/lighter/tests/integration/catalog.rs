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

#![cfg(feature = "arrow")]

use std::sync::Arc;

use nautilus_core::UnixNanos;
use nautilus_lighter::{
    common::enums::LighterTradeType,
    data_types::{
        LIGHTER_PUBLIC_TRADE, LighterPublicTrade, lighter_public_trade_data_type,
        register_lighter_custom_data,
    },
};
use nautilus_model::{
    data::{CustomData, Data},
    enums::AggressorSide,
    identifiers::InstrumentId,
    types::{Price, Quantity},
};
use nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog;
use rstest::rstest;
use tempfile::TempDir;

#[rstest]
fn public_trade_catalog_round_trip_preserves_transaction_metadata() {
    register_lighter_custom_data();
    let temp_dir = TempDir::new().unwrap();
    let mut catalog = ParquetDataCatalog::builder()
        .uri(temp_dir.path())
        .build()
        .unwrap();
    let instrument_id = InstrumentId::from("ETH-PERP.LIGHTER");
    let data_type = lighter_public_trade_data_type(instrument_id);
    let original = LighterPublicTrade::new(
        instrument_id,
        Price::from("2181.83"),
        Quantity::from("0.1336"),
        AggressorSide::Buy,
        "16164557907".to_string(),
        LighterTradeType::Liquidation,
        "019f2b9c".to_string(),
        198_321_831,
        UnixNanos::from(1_773_854_156_654_000_000),
        true,
        281_476_612_587_355,
        562_948_334_068_259,
        363_283,
        23_004_521_241,
        57_890,
        317_068,
        UnixNanos::from(1_773_854_156_686_065_000),
        UnixNanos::from(1_773_854_156_700_000_000),
    );

    catalog
        .write_custom_data_batch(
            vec![CustomData::new(Arc::new(original.clone()), data_type)],
            None,
            None,
            Some(false),
        )
        .unwrap();

    let ids = vec![instrument_id.to_string()];
    let loaded: Vec<Data> = catalog
        .query_custom_data_dynamic(
            LIGHTER_PUBLIC_TRADE,
            Some(&ids),
            None,
            None,
            None,
            None,
            true,
        )
        .unwrap();

    assert_eq!(loaded.len(), 1);
    let Data::Custom(custom) = &loaded[0] else {
        panic!("Expected Data::Custom");
    };
    let trade = custom
        .data
        .as_any()
        .downcast_ref::<LighterPublicTrade>()
        .expect("expected LighterPublicTrade");
    assert_eq!(trade, &original);
}
