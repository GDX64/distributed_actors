//! Integration tests for darin-exchange.

mod common;

use common::test_on_both_runtimes;
use darin::prelude::*;
use darin_exchange::{
    BookActor, BookEvent, BookMsg, BookSnapshot, ExchangeActor, ExchangeArgs, ExchangeMsg,
    NewOrder, OrderAck, OrderId, OrderKind, Price, Qty, Side,
};

async fn exchange(symbols: &[&str]) -> AppHandle<ExchangeActor> {
    App::builder()
        .register::<BookActor>()
        .mount::<ExchangeActor>(ExchangeArgs {
            symbols: symbols.iter().map(|s| s.to_string()).collect(),
        })
        .await
        .expect("exchange failed to start")
}

async fn book(app: &AppHandle<ExchangeActor>, symbol: &str) -> ActorRef<BookActor> {
    let symbol = symbol.to_owned();
    app.root()
        .ask(|reply| ExchangeMsg::Book { symbol, reply })
        .await
        .expect("lookup failed")
}

async fn place(book: &ActorRef<BookActor>, side: Side, kind: OrderKind, qty: Qty) -> OrderAck {
    let order = NewOrder { side, kind, qty };
    book.ask(|reply| BookMsg::Place { order, reply })
        .await
        .expect("order failed")
}

async fn cancel(book: &ActorRef<BookActor>, order_id: OrderId) -> bool {
    book.ask(|reply| BookMsg::Cancel { order_id, reply })
        .await
        .expect("cancel failed")
}

async fn snapshot(book: &ActorRef<BookActor>, depth: usize) -> BookSnapshot {
    book.ask(|reply| BookMsg::Snapshot { depth, reply })
        .await
        .expect("snapshot failed")
}

fn fills(ack: &OrderAck) -> Vec<(Price, Qty)> {
    ack.fills.iter().map(|f| (f.price, f.qty)).collect()
}

test_on_both_runtimes!(limit_buy_and_sell_match);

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

test_on_both_runtimes!(best_price_then_oldest_order_first);

async fn best_price_then_oldest_order_first() {
    use OrderKind::Limit;
    let app = exchange(&["BTC"]).await;
    let btc = book(&app, "BTC").await;

    place(&btc, Side::Sell, Limit(102), 5).await;
    let oldest = place(&btc, Side::Sell, Limit(101), 5).await.order_id;
    let newest = place(&btc, Side::Sell, Limit(101), 5).await.order_id;
    place(&btc, Side::Sell, Limit(100), 5).await;

    // Trades at the resting prices, not at the buyer's limit.
    let buy = place(&btc, Side::Buy, Limit(101), 10).await;
    assert_eq!(fills(&buy), [(100, 5), (101, 5)]);
    assert_eq!(buy.remaining, 0);
    assert!(!cancel(&btc, oldest).await, "the oldest order was filled");
    assert!(cancel(&btc, newest).await, "the newest order still rests");

    // Nothing is left within the limit, so the order rests.
    let buy = place(&btc, Side::Buy, Limit(101), 3).await;
    assert_eq!((fills(&buy), buy.remaining), (vec![], 3));
    place(&btc, Side::Buy, Limit(99), 4).await;
    place(&btc, Side::Buy, Limit(100), 2).await;
    place(&btc, Side::Buy, Limit(100), 2).await;
    let book = snapshot(&btc, 2).await;
    assert_eq!(book.bids, [(101, 3), (100, 4)]);
    assert_eq!(book.asks, [(102, 5)]);

    // A sell crosses from the highest bid down, and rests what is left.
    let sell = place(&btc, Side::Sell, Limit(100), 9).await;
    assert_eq!(fills(&sell), [(101, 3), (100, 2), (100, 2)]);
    assert_eq!(sell.remaining, 2);
    let book = snapshot(&btc, 5).await;
    assert_eq!(book.bids, [(99, 4)]);
    assert_eq!(book.asks, [(100, 2), (102, 5)]);
}

test_on_both_runtimes!(market_orders_never_rest);

async fn market_orders_never_rest() {
    use OrderKind::{Limit, Market};
    let app = exchange(&["BTC"]).await;
    let btc = book(&app, "BTC").await;

    let buy = place(&btc, Side::Buy, Market, 5).await;
    assert_eq!((fills(&buy), buy.remaining), (vec![], 5));

    place(&btc, Side::Buy, Limit(90), 2).await;
    place(&btc, Side::Buy, Limit(95), 2).await;
    let sell = place(&btc, Side::Sell, Market, 5).await;
    assert_eq!(fills(&sell), [(95, 2), (90, 2)]);
    assert_eq!(sell.remaining, 1);

    let book = snapshot(&btc, 5).await;
    assert!(book.bids.is_empty() && book.asks.is_empty());
}

test_on_both_runtimes!(cancelled_orders_leave_the_book);

async fn cancelled_orders_leave_the_book() {
    use OrderKind::Limit;
    let app = exchange(&["BTC"]).await;
    let btc = book(&app, "BTC").await;
    let mut events = btc.subscribe();

    let order_id = place(&btc, Side::Sell, Limit(100), 5).await.order_id;
    assert!(cancel(&btc, order_id).await);
    assert!(!cancel(&btc, order_id).await, "already cancelled");
    assert!(snapshot(&btc, 5).await.asks.is_empty());
    let buy = place(&btc, Side::Buy, Limit(100), 5).await;
    assert!(buy.fills.is_empty());

    let accepted = |order_id, side| BookEvent::Accepted {
        order_id,
        side,
        price: Some(100),
        qty: 5,
    };
    assert_eq!(events.next().await, Some(accepted(order_id, Side::Sell)));
    assert_eq!(events.next().await, Some(BookEvent::Cancelled { order_id }));
    assert_eq!(events.next().await, Some(accepted(buy.order_id, Side::Buy)));
}

test_on_both_runtimes!(one_book_per_symbol);

async fn one_book_per_symbol() {
    let app = exchange(&["BTC"]).await;
    let btc = book(&app, "BTC").await;
    assert_eq!(book(&app, "BTC").await.addr(), btc.addr());

    // A symbol that was not listed opens on first use, then stays.
    let eth = book(&app, "ETH").await;
    assert_ne!(eth.addr(), btc.addr());
    assert_eq!(book(&app, "ETH").await.addr(), eth.addr());

    place(&btc, Side::Sell, OrderKind::Limit(100), 5).await;
    let buy = place(&eth, Side::Buy, OrderKind::Limit(100), 5).await;
    assert!(buy.fills.is_empty(), "books do not share orders");
}
