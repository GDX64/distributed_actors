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
pub struct ExchangeActor;

pub struct ExchangeState {
    books: BTreeMap<String, ActorRef<BookActor>>,
}

impl Actor for ExchangeActor {
    const NAME: &'static str = "exchange";

    type Args = ExchangeArgs;
    type Msg = ExchangeMsg;
    type Event = ();
    type State = ExchangeState;

    async fn setup(cx: &mut Setup<Self>, args: ExchangeArgs) -> Result<ExchangeState, Error> {
        let mut state = ExchangeState {
            books: BTreeMap::new(),
        };
        for symbol in args.symbols {
            book(&mut state, cx, symbol);
        }
        Ok(state)
    }

    fn handle(
        state: &mut ExchangeState,
        msg: ExchangeMsg,
        ctx: &mut Ctx<Self>,
    ) -> Result<(), Error> {
        match msg {
            ExchangeMsg::Book { symbol, reply } => reply.send(book(state, ctx, symbol)),
        }
        Ok(())
    }
}

/// The book of `symbol`, spawned if there is none yet.
fn book(
    state: &mut ExchangeState,
    ctx: &mut Ctx<ExchangeActor>,
    symbol: String,
) -> ActorRef<BookActor> {
    state
        .books
        .entry(symbol)
        .or_insert_with_key(|symbol| {
            ctx.spawn_child(BookArgs {
                symbol: symbol.clone(),
            })
        })
        .clone()
}
