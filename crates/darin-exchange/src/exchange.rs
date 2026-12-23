//! The root `Exchange` actor.

use std::collections::BTreeMap;

use darin::Error;
use darin::prelude::*;
use serde::{Deserialize, Serialize};

use crate::book::{BookActor, BookArgs};

#[derive(Serialize, Deserialize)]
pub struct ExchangeArgs {
    /// Symbols whose books open at the start. Others open when first asked for.
    pub symbols: Vec<String>,
}

#[derive(Serialize, Deserialize)]
pub enum ExchangeMsg {
    /// The book of `symbol`, opened if it is not yet.
    Book {
        symbol: String,
        reply: ReplyTo<ActorRef<BookActor>>,
    },
}

/// Owns one [`BookActor`] per symbol. Clients look a book up once, then talk
/// to it directly. The node must have `BookActor` registered.
pub struct ExchangeActor {
    books: BTreeMap<String, ActorRef<BookActor>>,
}

impl Actor for ExchangeActor {
    const NAME: &'static str = "exchange";

    type Args = ExchangeArgs;
    type Msg = ExchangeMsg;
    type Event = ();

    async fn setup(cx: &mut Setup<Self>, args: ExchangeArgs) -> Result<Self, Error> {
        let mut exchange = ExchangeActor {
            books: BTreeMap::new(),
        };
        for symbol in args.symbols {
            book(&mut exchange, cx, symbol);
        }
        Ok(exchange)
    }

    fn handle(&mut self, msg: ExchangeMsg, ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            ExchangeMsg::Book { symbol, reply } => reply.send(book(self, ctx, symbol)),
        }
        Ok(())
    }
}

/// The book of `symbol`, spawned if there is none yet.
fn book(
    exchange: &mut ExchangeActor,
    ctx: &mut Ctx<ExchangeActor>,
    symbol: String,
) -> ActorRef<BookActor> {
    exchange
        .books
        .entry(symbol)
        .or_insert_with_key(|symbol| {
            ctx.spawn_child(BookArgs {
                symbol: symbol.clone(),
            })
        })
        .clone()
}
