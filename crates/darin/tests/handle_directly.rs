//! Calling `handle` in a test, with no running actor.

mod common;

use common::test_on_both_runtimes;
use darin::Error;
use darin::internals_for_tests_only::{context, reply_to};
use darin::prelude::*;
use serde::{Deserialize, Serialize};

struct Counter;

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
    type State = u64;

    async fn setup(_cx: &mut Setup<Self>, _args: ()) -> Result<u64, Error> {
        Ok(0)
    }

    fn handle(total: &mut u64, msg: Msg, _ctx: &mut Ctx<Self>) -> Result<(), Error> {
        match msg {
            Msg::Add(n) => *total += n,
            Msg::Get(reply) => reply.send(*total),
            Msg::Ignore(_) => {}
        }
        Ok(())
    }
}

test_on_both_runtimes!(handle_is_called_directly);

async fn handle_is_called_directly() {
    let mut ctx = context::<Counter>();
    let mut total = 0;

    Counter::handle(&mut total, Msg::Add(2), &mut ctx).unwrap();
    assert_eq!(total, 2);

    let (reply, answer) = reply_to();
    Counter::handle(&mut total, Msg::Get(reply), &mut ctx).unwrap();
    assert_eq!(answer.recv().await, Ok(2));

    let (reply, answer) = reply_to();
    Counter::handle(&mut total, Msg::Ignore(reply), &mut ctx).unwrap();
    assert_eq!(answer.recv().await, Err(Error::NoReply));
}
