//! Integration tests for darin-exchange.

use darin::prelude::*;
use darin_exchange::{
    BookActor, BookEvent, BookMsg, ExchangeActor, ExchangeArgs, ExchangeMsg, NewOrder, OrderKind,
    Side,
};

#[tokio::test]
async fn limit_buy_and_sell_match() {
    let app = App::builder()
        .register::<BookActor>()
        .mount::<ExchangeActor>(ExchangeArgs {
            symbols: vec!["BTC".into()],
        })
        .await
        .expect("exchange failed to start");

    let exchange = app.root();

    // Look up the BTC BookActor ref once, then talk to it directly.
    let btc = exchange
        .ask(|reply| ExchangeMsg::Book {
            symbol: "BTC".into(),
            reply,
        })
        .await
        .expect("lookup failed");

    // Subscribe to book events from outside any actor.
    let mut events = btc.subscribe();

    // Post a resting sell order: sell 10 BTC @ 100.
    let sell_ack = btc
        .ask(|reply| BookMsg::Place {
            order: NewOrder {
                side: Side::Sell,
                kind: OrderKind::Limit(100),
                qty: 10,
            },
            reply,
        })
        .await
        .expect("sell failed");

    assert!(sell_ack.fills.is_empty());
    assert_eq!(sell_ack.remaining, 10);

    // Post a crossing buy order: buy 6 BTC @ 100 -> partial fill.
    let buy_ack = btc
        .ask(|reply| BookMsg::Place {
            order: NewOrder {
                side: Side::Buy,
                kind: OrderKind::Limit(100),
                qty: 6,
            },
            reply,
        })
        .await
        .expect("buy failed");

    assert_eq!(buy_ack.fills.len(), 1);
    assert_eq!(buy_ack.fills[0].price, 100);
    assert_eq!(buy_ack.fills[0].qty, 6);
    assert_eq!(buy_ack.remaining, 0);

    // Verify the remaining resting ask on the book.
    let snapshot = btc
        .ask(|reply| BookMsg::Snapshot { depth: 5, reply })
        .await
        .expect("snapshot failed");

    assert!(snapshot.bids.is_empty());
    assert_eq!(snapshot.asks, vec![(100, 4)]);

    // Verify the event stream emitted Filled.
    let mut saw_fill = false;
    while let Some(event) = events.next().await {
        if matches!(
            event,
            BookEvent::Filled {
                price: 100,
                qty: 6,
                ..
            }
        ) {
            saw_fill = true;
            break;
        }
    }
    assert!(saw_fill, "expected a Filled event for 6 BTC @ 100");
}
