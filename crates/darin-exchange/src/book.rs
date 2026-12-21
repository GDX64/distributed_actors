//! The `BookActor`: one actor per traded symbol.

use std::collections::{BTreeMap, VecDeque};

use darin::{Actor, Error, ReplyTo};
use serde::{Deserialize, Serialize};

use crate::OrderKind::{Limit, Market};

pub type Price = u64;
pub type Qty = u64;
pub type OrderId = u64;
pub type TradeId = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OrderKind {
    Limit(Price),
    Market,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewOrder {
    pub side: Side,
    pub kind: OrderKind,
    pub qty: Qty,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fill {
    pub trade_id: TradeId,
    pub price: Price,
    pub qty: Qty,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderAck {
    pub order_id: OrderId,
    pub fills: Vec<Fill>,
    pub remaining: Qty,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookSnapshot {
    pub bids: Vec<(Price, Qty)>,
    pub asks: Vec<(Price, Qty)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestingOrder {
    pub id: OrderId,
    pub side: Side,
    pub price: Price,
    pub remaining: Qty,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BookArgs {
    pub symbol: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum BookMsg {
    Place {
        order: NewOrder,
        reply: ReplyTo<OrderAck>,
    },
    Cancel {
        order_id: OrderId,
        reply: ReplyTo<bool>,
    },
    Snapshot {
        depth: usize,
        reply: ReplyTo<BookSnapshot>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BookEvent {
    Accepted {
        order_id: OrderId,
        side: Side,
        price: Option<Price>,
        qty: Qty,
    },
    Filled {
        trade_id: TradeId,
        price: Price,
        qty: Qty,
    },
    Cancelled {
        order_id: OrderId,
    },
}

pub struct BookState {
    pub symbol: String,
    pub next_order_id: OrderId,
    pub next_trade_id: TradeId,
    pub bids: BTreeMap<Price, VecDeque<RestingOrder>>,
    pub asks: BTreeMap<Price, VecDeque<RestingOrder>>,
}

pub struct BookActor;

impl Actor for BookActor {
    const NAME: &'static str = "book";

    type Args = BookArgs;
    type Msg = BookMsg;
    type Event = BookEvent;
    type State = BookState;

    async fn setup(
        _cx: &mut darin::prelude::Setup<Self>,
        args: Self::Args,
    ) -> Result<Self::State, Error> {
        return Ok(BookState {
            symbol: args.symbol,
            next_order_id: 0,
            next_trade_id: 0,
            bids: BTreeMap::default(),
            asks: BTreeMap::default(),
        });
    }

    fn handle(
        state: &mut Self::State,
        msg: Self::Msg,
        ctx: &mut darin::prelude::Ctx<Self>,
    ) -> Result<(), Error> {
        match msg {
            BookMsg::Cancel { order_id, reply } => {
                for v in state.asks.values_mut().chain(state.bids.values_mut()) {
                    let has = v.iter().any(|v| v.id == order_id);
                    if has {
                        v.retain(|v| v.id != order_id);
                        reply.send(true);
                        return Ok(());
                    }
                }
                reply.send(false);
            }
            BookMsg::Place { order, reply } => match order.kind {
                Limit(price) => match order.side {
                    Side::Buy => {
                        state.next_order_id += 1;
                        let id = state.next_order_id;
                        let entry = state.bids.entry(price).or_insert(VecDeque::new());
                        entry.push_back(RestingOrder {
                            id,
                            side: Side::Buy,
                            price,
                            remaining: order.qty,
                        });
                        reply.send(OrderAck {
                            order_id: id,
                            fills: Vec::new(),
                            remaining: order.qty,
                        });
                    }
                    Side::Sell => {
                        state.next_order_id += 1;
                        let id = state.next_order_id;
                        let entry = state.asks.entry(price).or_insert(VecDeque::new());
                        entry.push_back(RestingOrder {
                            id,
                            side: Side::Sell,
                            price,
                            remaining: order.qty,
                        });
                        reply.send(OrderAck {
                            order_id: id,
                            fills: Vec::new(),
                            remaining: order.qty,
                        });
                    }
                },
                Market => return Ok(()),
            },
            BookMsg::Snapshot { depth, reply } => {
                let asks = state
                    .asks
                    .iter()
                    .take(depth)
                    .map(|(price, v)| return (*price, v.iter().fold(0, |acc, v| acc + v.remaining)))
                    .collect();
                let bids = state
                    .bids
                    .iter()
                    .take(depth)
                    .map(|(price, v)| return (*price, v.iter().fold(0, |acc, v| acc + v.remaining)))
                    .collect();
                reply.send(BookSnapshot { bids, asks });
            }
        }
        return Ok(());
    }
}
