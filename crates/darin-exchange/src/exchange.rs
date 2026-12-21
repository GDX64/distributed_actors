//! The root `Exchange` actor.

use std::collections::BTreeMap;

use darin::{Actor, ActorRef, ReplyTo};
use serde::{Deserialize, Serialize};

use crate::book::{BookActor, BookArgs};

#[derive(Serialize, Deserialize)]
pub struct ExchangeArgs {
    pub symbols: Vec<String>,
}

#[derive(Serialize, Deserialize)]
pub enum ExchangeMsg {
    Book {
        symbol: String,
        reply: ReplyTo<ActorRef<BookActor>>,
    },
}

pub struct ExchangeActor {
    pub symbols: Vec<String>,
}

pub struct ExchangeState {
    map: BTreeMap<String, ActorRef<BookActor>>,
}

impl Actor for ExchangeActor {
    type Args = ExchangeArgs;
    type Event = ();
    type Msg = ExchangeMsg;
    type State = ExchangeState;
    const NAME: &'static str = "exchange";

    async fn setup(
        cx: &mut darin::prelude::Setup<Self>,
        args: Self::Args,
    ) -> Result<Self::State, darin::Error> {
        return Ok(ExchangeState {
            map: Default::default(),
        });
    }

    fn handle(
        state: &mut Self::State,
        msg: Self::Msg,
        ctx: &mut darin::prelude::Ctx<Self>,
    ) -> Result<(), darin::Error> {
        match msg {
            ExchangeMsg::Book { symbol, reply } => {
                if !state.map.contains_key(&symbol) {
                    let child = ctx.spawn_child(BookArgs {
                        symbol: symbol.clone(),
                    });
                    reply.send(child.clone());
                    state.map.insert(symbol, child);
                }
            }
        }
        return Ok(());
    }

    fn stopped(_state: &mut Self::State) {}
}
