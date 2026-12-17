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

use std::sync::Arc;

use dashmap::DashMap;
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_model::{
    data::{CustomData, Data},
    identifiers::InstrumentId,
};

use crate::{data_types::lighter_public_trade_data_type, websocket::messages::NautilusWsMessage};

/// A consumer of a market's venue `trade` channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TradeChannelUse {
    Ticks,
    PublicTrades,
}

/// Active consumers of one market's venue `trade` channel.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct TradeChannelUses {
    pub(super) ticks: bool,
    pub(super) public_trades: bool,
}

impl TradeChannelUses {
    pub(super) fn is_empty(self) -> bool {
        !self.ticks && !self.public_trades
    }

    pub(super) fn contains(self, kind: TradeChannelUse) -> bool {
        match kind {
            TradeChannelUse::Ticks => self.ticks,
            TradeChannelUse::PublicTrades => self.public_trades,
        }
    }

    pub(super) fn insert(&mut self, kind: TradeChannelUse) {
        match kind {
            TradeChannelUse::Ticks => self.ticks = true,
            TradeChannelUse::PublicTrades => self.public_trades = true,
        }
    }

    pub(super) fn remove(&mut self, kind: TradeChannelUse) {
        match kind {
            TradeChannelUse::Ticks => self.ticks = false,
            TradeChannelUse::PublicTrades => self.public_trades = false,
        }
    }
}

impl From<TradeChannelUse> for TradeChannelUses {
    fn from(kind: TradeChannelUse) -> Self {
        let mut uses = Self::default();
        uses.insert(kind);
        uses
    }
}

/// Forwards a trade batch when its use is subscribed for the batch's instrument.
///
/// The feed handler emits one market per batch, so the first trade selects the instrument.
pub(super) fn emit_ws_message(
    sender: &EventSender<DataEvent>,
    subscriptions: &DashMap<InstrumentId, TradeChannelUses>,
    message: NautilusWsMessage,
) -> bool {
    match message {
        NautilusWsMessage::Trades(trades) => {
            let Some(first) = trades.first() else {
                return false;
            };

            if !is_subscribed(subscriptions, &first.instrument_id, TradeChannelUse::Ticks) {
                return false;
            }

            for trade in trades {
                if let Err(e) = sender.send(DataEvent::Data(Data::Trade(trade))) {
                    log::error!("Failed to send trade tick: {e}");
                }
            }

            true
        }
        NautilusWsMessage::PublicTrades(trades) => {
            let Some(first) = trades.first() else {
                return false;
            };

            let instrument_id = first.instrument_id;
            if !is_subscribed(subscriptions, &instrument_id, TradeChannelUse::PublicTrades) {
                return false;
            }

            let data_type = lighter_public_trade_data_type(instrument_id);
            for trade in trades {
                let data = Data::Custom(CustomData::new(Arc::new(trade), data_type.clone()));
                if let Err(e) = sender.send(DataEvent::Data(data)) {
                    log::error!("Failed to send Lighter public trade: {e}");
                }
            }

            true
        }
        _ => false,
    }
}

fn is_subscribed(
    subscriptions: &DashMap<InstrumentId, TradeChannelUses>,
    instrument_id: &InstrumentId,
    kind: TradeChannelUse,
) -> bool {
    subscriptions
        .get(instrument_id)
        .is_some_and(|uses| uses.contains(kind))
}
