//! A small demo: a few orders on one book.

use darin::Error;
use darin::prelude::*;
use darin_exchange::{
    BookActor, BookMsg, ExchangeActor, ExchangeArgs, ExchangeMsg, NewOrder, OrderKind, Side,
};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let app = App::builder()
        .register::<BookActor>()
        .mount::<ExchangeActor>(ExchangeArgs {
            symbols: vec!["BTC".into()],
        })
        .await?;
    let btc = app
        .root()
        .ask(|reply| ExchangeMsg::Book {
            symbol: "BTC".into(),
            reply,
        })
        .await?;

    for (side, kind, qty) in [
        (Side::Sell, OrderKind::Limit(101), 5),
        (Side::Sell, OrderKind::Limit(100), 10),
        (Side::Buy, OrderKind::Limit(99), 7),
        (Side::Buy, OrderKind::Market, 12),
    ] {
        let order = NewOrder { side, kind, qty };
        println!("{order:?}");
        let ack = btc.ask(|reply| BookMsg::Place { order, reply }).await?;
        println!("  -> {ack:?}");
    }
    let snapshot = btc
        .ask(|reply| BookMsg::Snapshot { depth: 5, reply })
        .await?;
    println!("{snapshot:?}");

    app.shutdown().await;
    Ok(())
}
