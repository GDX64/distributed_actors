//! The `BookActor`: one actor per traded symbol.

use std::collections::{BTreeMap, VecDeque};

use darin::Error;
use darin::prelude::*;
use serde::{Deserialize, Serialize};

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
    /// The trades made right away, best price first.
    pub fills: Vec<Fill>,
    /// What was not filled. For a limit order it rests on the book; for a
    /// market order it is dropped.
    pub remaining: Qty,
}

/// The total quantity at each price level, best price first: highest bid,
/// lowest ask.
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
    /// Resting orders by price, oldest first. A level is never empty.
    pub bids: BTreeMap<Price, VecDeque<RestingOrder>>,
    pub asks: BTreeMap<Price, VecDeque<RestingOrder>>,
}

impl BookState {
    /// Matches an order, then rests what is left of it if it has a limit.
    fn place(&mut self, order: NewOrder) -> OrderAck {
        self.next_order_id += 1;
        let order_id = self.next_order_id;
        let limit = match order.kind {
            OrderKind::Limit(price) => Some(price),
            OrderKind::Market => None,
        };
        let (fills, remaining) = self.fill(order.side, limit, order.qty);
        if let Some(price) = limit
            && remaining > 0
        {
            let levels = match order.side {
                Side::Buy => &mut self.bids,
                Side::Sell => &mut self.asks,
            };
            levels.entry(price).or_default().push_back(RestingOrder {
                id: order_id,
                side: order.side,
                price,
                remaining,
            });
        }
        OrderAck {
            order_id,
            fills,
            remaining,
        }
    }

    /// Trades up to `qty` against the other side, best price first and
    /// oldest order first within a price. Trades happen at the price of the
    /// resting order. Returns the fills and the quantity left.
    fn fill(&mut self, side: Side, limit: Option<Price>, mut qty: Qty) -> (Vec<Fill>, Qty) {
        let mut fills = Vec::new();
        while qty > 0 {
            let best = match side {
                Side::Buy => self.asks.first_entry(),
                Side::Sell => self.bids.last_entry(),
            };
            let Some(mut level) = best else { break };
            let price = *level.key();
            let crosses = limit.is_none_or(|limit| match side {
                Side::Buy => price <= limit,
                Side::Sell => price >= limit,
            });
            if !crosses {
                break;
            }

            let orders = level.get_mut();
            while qty > 0
                && let Some(resting) = orders.front_mut()
            {
                let traded = qty.min(resting.remaining);
                qty -= traded;
                resting.remaining -= traded;
                if resting.remaining == 0 {
                    orders.pop_front();
                }
                self.next_trade_id += 1;
                fills.push(Fill {
                    trade_id: self.next_trade_id,
                    price,
                    qty: traded,
                });
            }
            if orders.is_empty() {
                level.remove();
            }
        }
        (fills, qty)
    }

    /// Takes a resting order off the book. Returns whether it was there.
    fn cancel(&mut self, order_id: OrderId) -> bool {
        for levels in [&mut self.bids, &mut self.asks] {
            let found = levels.iter().find_map(|(price, orders)| {
                let index = orders.iter().position(|o| o.id == order_id)?;
                Some((*price, index))
            });
            if let Some((price, index)) = found
                && let Some(orders) = levels.get_mut(&price)
            {
                orders.remove(index);
                if orders.is_empty() {
                    levels.remove(&price);
                }
                return true;
            }
        }
        false
    }

    fn snapshot(&self, depth: usize) -> BookSnapshot {
        let level = |(price, orders): (&Price, &VecDeque<RestingOrder>)| {
            (*price, orders.iter().map(|o| o.remaining).sum())
        };
        BookSnapshot {
            bids: self.bids.iter().rev().take(depth).map(level).collect(),
            asks: self.asks.iter().take(depth).map(level).collect(),
        }
    }
}

pub struct BookActor;

impl Actor for BookActor {
    const NAME: &'static str = "book";

    type Args = BookArgs;
    type Msg = BookMsg;
    type Event = BookEvent;
    type State = BookState;

    async fn setup(_cx: &mut Setup<Self>, args: BookArgs) -> Result<BookState, Error> {
        Ok(BookState {
            symbol: args.symbol,
            next_order_id: 0,
            next_trade_id: 0,
            bids: BTreeMap::default(),
            asks: BTreeMap::default(),
        })
    }

    fn handle(state: &mut BookState, msg: BookMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            BookMsg::Place { order, reply } => {
                let (side, qty) = (order.side, order.qty);
                let price = match order.kind {
                    OrderKind::Limit(price) => Some(price),
                    OrderKind::Market => None,
                };
                let ack = state.place(order);
                ctx.emit(BookEvent::Accepted {
                    order_id: ack.order_id,
                    side,
                    price,
                    qty,
                });
                for fill in &ack.fills {
                    ctx.emit(BookEvent::Filled {
                        trade_id: fill.trade_id,
                        price: fill.price,
                        qty: fill.qty,
                    });
                }
                reply.send(ack);
            }
            BookMsg::Cancel { order_id, reply } => {
                let cancelled = state.cancel(order_id);
                if cancelled {
                    ctx.emit(BookEvent::Cancelled { order_id });
                }
                reply.send(cancelled);
            }
            BookMsg::Snapshot { depth, reply } => reply.send(state.snapshot(depth)),
        }
        Ok(())
    }
}
