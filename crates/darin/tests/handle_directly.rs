//! Calling `handle` in a test, with no running actor.

mod common;

use common::test_on_both_runtimes;
use darin::Error;
use darin::internals_for_tests_only::{context, reply_to};
use darin::prelude::*;
use serde::{Deserialize, Serialize};

struct Counter {
    total: u64,
}

#[derive(Serialize, Deserialize)]
enum Msg {
    Add(u64),
    Get(ReplyTo<u64>),
    Ignore(ReplyTo<u64>),
}

impl Actor for Counter {
    const NAME: &'static str = "counter";
    type Args = ();
    type Msg = Msg;
    type Event = ();

    async fn setup(_cx: &mut Setup<Self>, _args: ()) -> Result<Self, Error> {
        Ok(Counter { total: 0 })
    }

    fn handle(&mut self, msg: Msg, _ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            Msg::Add(n) => self.total += n,
            Msg::Get(reply) => reply.send(self.total),
            Msg::Ignore(_) => {}
        }
        Ok(())
    }
}

test_on_both_runtimes!(handle_is_called_directly);

async fn handle_is_called_directly() {
    let mut ctx = context::<Counter>();
    let mut counter = Counter { total: 0 };

    counter.handle(Msg::Add(2), &mut ctx).unwrap();
    assert_eq!(counter.total, 2);

    let (reply, answer) = reply_to();
    counter.handle(Msg::Get(reply), &mut ctx).unwrap();
    assert_eq!(answer.recv().await, Ok(2));

    let (reply, answer) = reply_to();
    counter.handle(Msg::Ignore(reply), &mut ctx).unwrap();
    assert_eq!(answer.recv().await, Err(Error::NoReply));
}
