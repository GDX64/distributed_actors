//! Runs a whole group in one thread, with random faults: lost, late and
//! reordered messages, cut links, crashes at any point of a write, restarts
//! and clocks that run at different speeds. After every step it checks that
//! the promises of [`Raft`](crate::Raft) hold.
//!
//! Everything follows from the seed, so a failure, which prints it, can be
//! repeated. To run others:
//!
//! ```sh
//! RAFT_SEEDS=100000 cargo test --release -p darin-raft simulation
//! RAFT_FIRST_SEED=1234 RAFT_SEEDS=1 cargo test -p darin-raft simulation
//! ```

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use darin::{ActorAddr, Error, NodeId};
use raft::eraftpb::{Message, MessageType};
use serde::{Deserialize, Serialize};

use crate::log::{decode, encode, parse, to_bytes};
use crate::replica::{Effects, Replica, Settings};
use crate::storage::{MemoryStorage, RaftStorage, Write};
use crate::{LogEntry, StateMachine};

const GROUP: &str = "sim";
const DEFAULT_SEEDS: u64 = 40;

/// Lists the commands applied, which are all different. That makes the
/// checks simple: the order of the list is the order of the commands.
#[derive(Default, Serialize, Deserialize)]
struct List {
    commands: Vec<u64>,
}

impl StateMachine for List {
    const NAME: &'static str = "list";
    type Command = u64;
    /// How many commands were applied, this one included.
    type Output = usize;
    type Query = ();
    type Answer = Vec<u64>;

    fn apply(&mut self, command: u64) -> usize {
        self.commands.push(command);
        self.commands.len()
    }

    fn query(&self, _query: ()) -> Vec<u64> {
        self.commands.clone()
    }
}

/// SplitMix64.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, end: usize) -> usize {
        (self.next() % end as u64) as usize
    }

    /// True `n` times in 1000.
    fn permille(&mut self, n: usize) -> bool {
        self.below(1000) < n
    }
}

struct Node {
    storage: MemoryStorage,
    /// `None` while it is down.
    replica: Option<Replica<List>>,
    me: ActorAddr,
    /// Given to the storage, but not safe yet.
    writing: Option<Write>,
    commands: BTreeMap<u64, Request>,
    queries: BTreeMap<u64, Request>,
}

struct Request {
    command: u64,
    /// How many commands were known to be applied when it was made. It must
    /// come after them.
    after: usize,
}

struct InFlight {
    from: usize,
    to: usize,
    kind: MessageType,
    bytes: Vec<u8>,
}

/// How often things go wrong, in 1000. Differs by seed.
struct Faults {
    lose: usize,
    reorder: usize,
    repeat: usize,
    crash: usize,
    cut: usize,
    heal: usize,
    slow_save: usize,
}

/// What happened, to check that the simulation is not too kind.
#[derive(Clone, Debug, Default, PartialEq)]
struct Stats {
    applied: usize,
    answered: usize,
    timeouts: usize,
    outputs_lost: usize,
    crashes: usize,
    writes_lost: usize,
    late_writes: usize,
    leaders: usize,
    snapshots: usize,
}

struct Simulation {
    seed: u64,
    random: Random,
    faults: Faults,
    nodes: Vec<Node>,
    network: VecDeque<InFlight>,
    /// Links that are cut, by direction.
    cut: BTreeSet<(usize, usize)>,
    /// Every command applied by any copy, in order.
    history: Vec<u64>,
    /// How many of them someone was told about.
    known: usize,
    next_command: u64,
    next_run: u64,
    leaders: BTreeMap<u64, usize>,
    stats: Stats,
}

impl Drop for Simulation {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("failed with {} nodes, seed {}", self.nodes.len(), self.seed);
        }
    }
}

impl Simulation {
    fn new(size: usize, seed: u64) -> Self {
        let mut random = Random(seed ^ ((size as u64) << 56));
        // Some seeds are calm in one way, to get further in others.
        let mut up_to = |most: usize| match random.below(3) {
            0 => 0,
            _ => random.below(most + 1),
        };
        let faults = Faults {
            lose: up_to(150),
            reorder: up_to(500),
            repeat: up_to(100),
            crash: up_to(8),
            cut: up_to(15),
            heal: up_to(15) + 3,
            slow_save: up_to(990),
        };
        let mut simulation = Simulation {
            seed,
            random,
            faults,
            nodes: Vec::new(),
            network: VecDeque::new(),
            cut: BTreeSet::new(),
            history: Vec::new(),
            known: 0,
            next_command: 0,
            next_run: 0,
            leaders: BTreeMap::new(),
            stats: Stats::default(),
        };
        for index in 0..size {
            let me = simulation.new_address(index);
            simulation.nodes.push(Node {
                storage: MemoryStorage::default(),
                replica: None,
                me,
                writing: None,
                commands: BTreeMap::new(),
                queries: BTreeMap::new(),
            });
        }
        for index in 0..size {
            simulation.start(index);
        }
        simulation
    }

    /// An address no other run of any node had.
    fn new_address(&mut self, index: usize) -> ActorAddr {
        self.next_run += 1;
        let address = (index as u64 + 1, self.next_run, 0_u64);
        decode(&encode(&address).unwrap()).unwrap()
    }

    fn start(&mut self, index: usize) {
        let me = self.new_address(index);
        let voters = (1..=self.nodes.len() as u64).map(NodeId).collect();
        // Apart, so that the nodes do not keep splitting the votes.
        let election = 10 + 3 * index + self.random.below(3);
        let settings = Settings {
            request_ticks: 100,
            snapshot_every: 3 + self.random.below(40) as u64,
            election_ticks: (election, election + 1),
        };
        let node = &mut self.nodes[index];
        let last_owner = std::mem::replace(&mut node.me, me);
        let saved = node.storage.load(GROUP, me).unwrap();
        node.replica = Some(Replica::new(me, voters, saved, settings).unwrap());

        // The write that was interrupted can still get to the storage.
        if let Some(write) = node.writing.take() {
            assert!(node.storage.save(GROUP, last_owner, write).is_err());
            self.stats.late_writes += 1;
        }
        self.advance(index);
    }

    fn crash(&mut self, index: usize) {
        let node = &mut self.nodes[index];
        if node.replica.take().is_none() {
            return;
        }
        self.stats.crashes += 1;
        node.commands.clear();
        node.queries.clear();
        if node.writing.is_some() {
            match self.random.below(3) {
                // Saved, but nobody was told.
                0 => {
                    let write = node.writing.take().unwrap();
                    node.storage.save(GROUP, node.me, write).unwrap();
                }
                1 => {
                    node.writing = None;
                    self.stats.writes_lost += 1;
                }
                // Tried again after the restart, too late.
                _ => {}
            }
        }
    }

    fn tick(&mut self, index: usize) {
        if let Some(replica) = &mut self.nodes[index].replica {
            replica.tick().unwrap();
            self.advance(index);
        }
    }

    fn finish_save(&mut self, index: usize) {
        let node = &mut self.nodes[index];
        if let Some(replica) = &mut node.replica
            && let Some(write) = node.writing.take()
        {
            node.storage.save(GROUP, node.me, write).unwrap();
            replica.saved().unwrap();
            self.advance(index);
        }
    }

    fn propose(&mut self, index: usize) {
        let node = &mut self.nodes[index];
        if let Some(replica) = &mut node.replica {
            self.next_command += 1;
            let command = self.next_command;
            let request = replica.propose(&command).unwrap();
            let after = self.known;
            node.commands.insert(request, Request { command, after });
            self.advance(index);
        }
    }

    fn query(&mut self, index: usize) {
        let node = &mut self.nodes[index];
        if let Some(replica) = &mut node.replica {
            let request = replica.query(()).unwrap();
            let after = self.known;
            node.queries.insert(request, Request { command: 0, after });
            self.advance(index);
        }
    }

    fn deliver(&mut self, position: usize) {
        let Some(message) = self.network.remove(position) else {
            return;
        };
        let (from, to) = (message.from, message.to);
        if self.cut.contains(&(from, to)) {
            return;
        }
        if let Some(replica) = &mut self.nodes[to].replica {
            if message.kind == MessageType::MsgSnapshot {
                self.stats.snapshots += 1;
            }
            replica.step(parse(&message.bytes).unwrap());
            self.advance(to);
        }
    }

    fn send(&mut self, from: usize, message: Message) {
        let to = message.to as usize - 1;
        let kind = message.get_msg_type();
        let copies = match () {
            () if self.random.permille(self.faults.lose) => 0,
            // Not promised to work for queries, and darin never does it.
            () if kind != MessageType::MsgReadIndex && self.random.permille(self.faults.repeat) => {
                2
            }
            () => 1,
        };
        for _ in 0..copies {
            self.network.push_back(InFlight {
                from,
                to,
                kind,
                bytes: to_bytes(&message).unwrap(),
            });
        }
    }

    /// Does what the replica asks for, and checks everything it says.
    fn advance(&mut self, index: usize) {
        let replica = self.nodes[index].replica.as_mut().unwrap();
        let effects = replica.advance().unwrap();
        if let Some(term) = replica.leads() {
            let leader = *self.leaders.entry(term).or_insert(index);
            assert_eq!(leader, index, "two leaders in term {term}");
        }
        self.check_state(index);
        let Effects {
            messages,
            write,
            outputs,
            answers,
        } = effects;

        for (request, output) in outputs {
            let request = self.nodes[index].commands.remove(&request).unwrap();
            self.check_output(request, output);
        }
        for (request, answer) in answers {
            let request = self.nodes[index].queries.remove(&request).unwrap();
            self.check_answer(request, answer);
        }
        if let Some(write) = write {
            let previous = self.nodes[index].writing.replace(write);
            assert!(previous.is_none(), "two writes at a time");
        }
        for message in messages {
            self.send(index, message);
        }
    }

    /// Every copy goes through the same states.
    fn check_state(&mut self, index: usize) {
        let commands = &self.nodes[index]
            .replica
            .as_ref()
            .unwrap()
            .machine()
            .commands;
        let common = commands.len().min(self.history.len());
        assert_eq!(commands[..common], self.history[..common], "copies differ");
        for command in &commands[common..] {
            assert!(
                !self.history.contains(command),
                "command {command} was applied twice"
            );
            assert!((1..=self.next_command).contains(command));
            self.history.push(*command);
        }
    }

    fn check_output(&mut self, request: Request, output: Result<usize, Error>) {
        match output {
            Ok(count) => {
                assert_eq!(self.history[count - 1], request.command, "wrong output");
                assert!(count > request.after, "applied before it was proposed");
                self.known = self.known.max(count);
                self.stats.applied += 1;
            }
            Err(Error::Timeout) => self.stats.timeouts += 1,
            Err(Error::Custom(_)) => {
                assert!(self.history.contains(&request.command), "was not applied");
                self.stats.outputs_lost += 1;
            }
            Err(error) => panic!("unexpected {error}"),
        }
    }

    fn check_answer(&mut self, request: Request, answer: Result<Vec<u64>, Error>) {
        match answer {
            Ok(commands) => {
                assert_eq!(commands, self.history[..commands.len()]);
                assert!(
                    commands.len() >= request.after,
                    "old read: {} commands, but {} were known",
                    commands.len(),
                    request.after
                );
                self.known = self.known.max(commands.len());
                self.stats.answered += 1;
            }
            Err(Error::Timeout) => self.stats.timeouts += 1,
            Err(error) => panic!("unexpected {error}"),
        }
    }

    fn set_link(&mut self, a: usize, b: usize, up: bool) {
        let links = match self.random.below(4) {
            // Only one way.
            0 => vec![(a, b)],
            _ => vec![(a, b), (b, a)],
        };
        for link in links {
            match up {
                true => self.cut.remove(&link),
                false => self.cut.insert(link),
            };
        }
        for (node, other) in [(a, b), (b, a)] {
            if let Some(replica) = &mut self.nodes[node].replica {
                match up {
                    true => replica.peer_found(),
                    false => replica.peer_lost(NodeId(other as u64 + 1)),
                }
                self.advance(node);
            }
        }
    }

    /// One thing that happens, wanted or not.
    fn step(&mut self) {
        let size = self.nodes.len();
        let index = self.random.below(size);

        if self.random.permille(self.faults.crash) {
            self.crash(index);
        }
        if self.nodes[index].replica.is_none() && self.random.permille(30) {
            self.start(index);
        }
        if size > 1 {
            let other = (index + 1 + self.random.below(size - 1)) % size;
            if self.random.permille(self.faults.cut) {
                self.set_link(index, other, false);
            }
            if self.random.permille(self.faults.heal) {
                self.set_link(index, other, true);
            }
        }

        match self.random.below(100) {
            // A node with a lower index has a faster clock.
            0..12 => {
                let index = index.min(self.random.below(size));
                self.tick(index);
            }
            12..18 => self.propose(index),
            18..24 => self.query(index),
            24..40 => {
                if !self.random.permille(self.faults.slow_save) {
                    self.finish_save(index);
                }
            }
            _ => {
                let position = match self.random.permille(self.faults.reorder) {
                    true => self.random.below(self.network.len().max(1)),
                    false => 0,
                };
                self.deliver(position);
            }
        }
    }

    /// Ends the faults. Then everything must work again.
    fn recover(&mut self) {
        self.faults.lose = 0;
        self.faults.repeat = 0;
        self.cut.clear();
        let size = self.nodes.len();
        for index in 0..size {
            if self.nodes[index].replica.is_none() {
                self.start(index);
            }
        }
        // As darin does when a link comes back.
        for index in 0..size {
            let replica = self.nodes[index].replica.as_mut().unwrap();
            for other in (0..size).filter(|other| *other != index) {
                replica.peer_lost(NodeId(other as u64 + 1));
            }
            replica.peer_found();
            self.advance(index);
        }

        self.run_calmly(150);
        let (applied, answered) = (self.stats.applied, self.stats.answered);
        for index in 0..size {
            self.propose(index);
            self.query(index);
        }
        self.run_calmly(50);
        assert_eq!(self.stats.applied, applied + size, "stuck");
        assert_eq!(self.stats.answered, answered + size, "stuck");
        for node in &self.nodes {
            let commands = &node.replica.as_ref().unwrap().machine().commands;
            assert_eq!(*commands, self.history, "a copy stays behind");
            assert!(node.commands.is_empty() && node.queries.is_empty());
        }
    }

    fn run_calmly(&mut self, ticks: usize) {
        for _ in 0..ticks {
            for index in 0..self.nodes.len() {
                self.tick(index);
            }
            loop {
                for index in 0..self.nodes.len() {
                    self.finish_save(index);
                }
                if self.network.is_empty() {
                    break;
                }
                self.deliver(0);
            }
        }
    }

    fn run(size: usize, seed: u64, steps: usize) -> Stats {
        let mut simulation = Simulation::new(size, seed);
        for _ in 0..steps {
            simulation.step();
        }
        simulation.recover();
        simulation.stats.leaders = simulation.leaders.len();
        simulation.stats.clone()
    }
}

fn from_env(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

fn run_seeds(size: usize) -> Stats {
    let first = from_env("RAFT_FIRST_SEED", 0);
    let mut total = Stats::default();
    for seed in first..first + from_env("RAFT_SEEDS", DEFAULT_SEEDS) {
        let stats = Simulation::run(size, seed, 6000);
        total.applied += stats.applied;
        total.answered += stats.answered;
        total.timeouts += stats.timeouts;
        total.outputs_lost += stats.outputs_lost;
        total.crashes += stats.crashes;
        total.writes_lost += stats.writes_lost;
        total.late_writes += stats.late_writes;
        total.leaders += stats.leaders;
        total.snapshots += stats.snapshots;
    }
    println!("{size} nodes: {total:?}");
    total
}

/// Checks that each kind of trouble came up, unless only a few seeds ran.
fn assert_eventful(stats: &Stats) {
    if from_env("RAFT_SEEDS", DEFAULT_SEEDS) < DEFAULT_SEEDS {
        return;
    }
    assert!(stats.applied > 1000 && stats.answered > 1000, "{stats:?}");
    assert!(stats.timeouts > 0 && stats.outputs_lost > 0, "{stats:?}");
    assert!(stats.writes_lost > 0 && stats.late_writes > 0, "{stats:?}");
    assert!(stats.leaders > 80 && stats.snapshots > 30, "{stats:?}");
}

#[test]
fn one_node_keeps_its_promises() {
    let stats = run_seeds(1);
    assert!(stats.applied > 0 && stats.answered > 0);
}

#[test]
fn two_nodes_keep_their_promises() {
    let stats = run_seeds(2);
    assert!(stats.applied > 0 && stats.answered > 0);
}

#[test]
fn three_nodes_keep_their_promises() {
    assert_eventful(&run_seeds(3));
}

#[test]
fn five_nodes_keep_their_promises() {
    assert_eventful(&run_seeds(5));
}

/// Or a failure could not be repeated.
#[test]
fn a_seed_always_runs_the_same_way() {
    for seed in 0..10 {
        let first = Simulation::run(3, seed, 3000);
        assert_eq!(first, Simulation::run(3, seed, 3000));
    }
}

/// Three nodes with no faults, the first of which leads.
fn calm_group() -> Simulation {
    let mut simulation = Simulation::new(3, 0);
    simulation.faults = Faults {
        lose: 0,
        reorder: 0,
        repeat: 0,
        crash: 0,
        cut: 0,
        heal: 0,
        slow_save: 0,
    };
    simulation.run_calmly(40);
    assert!(
        simulation.nodes[0]
            .replica
            .as_ref()
            .unwrap()
            .leads()
            .is_some()
    );
    simulation
}

impl Simulation {
    /// Takes the only message of this kind between two nodes off the network.
    fn take(&mut self, from: usize, to: usize, kind: MessageType) -> InFlight {
        let position = self
            .network
            .iter()
            .position(|m| (m.from, m.to, m.kind) == (from, to, kind))
            .unwrap_or_else(|| panic!("no {kind:?} from {from} to {to}"));
        self.network.remove(position).unwrap()
    }

    fn deliver_now(&mut self, message: InFlight) {
        self.network.push_front(message);
        self.deliver(0);
    }
}

/// Two votes in one term could give it two leaders.
#[test]
fn a_vote_is_remembered_after_a_crash() {
    use MessageType::{MsgRequestVote, MsgRequestVoteResponse};
    let mut simulation = calm_group();
    let mut request = Message::default();
    request.set_msg_type(MsgRequestVote);
    request.term = 1000;
    request.log_term = 999;
    request.index = 1000;
    request.to = 3;
    for _ in 0..10 {
        simulation.tick(2);
    }

    for (candidate, refused) in [(1, false), (2, true), (1, false)] {
        request.from = candidate;
        simulation.send(candidate as usize - 1, request.clone());
        let message = simulation.take(candidate as usize - 1, 2, MsgRequestVote);
        simulation.deliver_now(message);
        simulation.finish_save(2);
        let vote = simulation.take(2, candidate as usize - 1, MsgRequestVoteResponse);
        let vote: Message = parse(&vote.bytes).unwrap();
        assert_eq!(vote.reject, refused, "the vote for {candidate}");
        simulation.crash(2);
        simulation.start(2);
    }
}

/// The log of a node that is saving a snapshot starts after it, but its state
/// is still from before. raft-rs cannot start an election from there.
#[test]
fn saving_a_snapshot_can_take_longer_than_an_election() {
    let mut simulation = calm_group();
    for _ in 0..60 {
        simulation.propose(0);
        simulation.settle_without(2);
    }
    let is_snapshot = |write: &Option<Write>| write.as_ref().is_some_and(|w| w.snapshot.is_some());
    for _ in 0..200 {
        if is_snapshot(&simulation.nodes[2].writing) {
            break;
        }
        if simulation.network.is_empty() {
            simulation.tick(0);
        }
        simulation.deliver(0);
        for index in 0..3 {
            if !is_snapshot(&simulation.nodes[index].writing) || index != 2 {
                simulation.finish_save(index);
            }
        }
    }
    assert!(is_snapshot(&simulation.nodes[2].writing));

    for _ in 0..60 {
        simulation.tick(2);
    }

    simulation.recover();
}

/// raft-rs believes a refusal from before the node caught up, and sends it a
/// snapshot of what it has. The answer to that brings nothing new.
#[test]
fn a_late_refusal_does_not_leave_a_node_behind() {
    use MessageType::{MsgAppendResponse, MsgSnapshot};
    let mut simulation = calm_group();
    for _ in 0..60 {
        simulation.propose(0);
        simulation.run_calmly(1);
    }
    simulation.run_calmly(10);
    let leader = simulation.nodes[0].replica.as_mut().unwrap();
    let mut refusal = Message::default();
    refusal.set_msg_type(MsgAppendResponse);
    refusal.term = leader.leads().unwrap();
    refusal.from = 3;
    refusal.to = 1;
    refusal.reject = true;
    refusal.index = leader.last_index();
    refusal.reject_hint = 0;

    // Makes the leader ask what the node has, instead of assuming it.
    leader.peer_lost(NodeId(3));
    simulation.send(2, refusal);
    let refusal = simulation.take(2, 0, MsgAppendResponse);
    simulation.deliver_now(refusal);
    let snapshot = simulation.take(0, 2, MsgSnapshot);
    simulation.deliver_now(snapshot);

    simulation.propose(0);
    simulation.run_calmly(20);
    let commands = &simulation.nodes[2]
        .replica
        .as_ref()
        .unwrap()
        .machine()
        .commands;
    assert_eq!(simulation.history.len(), 61);
    assert_eq!(*commands, simulation.history);
}

/// Lost on the way to a leader that stays, so nothing else tells.
#[test]
fn a_lost_request_is_sent_again() {
    let mut simulation = calm_group();
    let before = simulation.stats.clone();
    simulation.propose(1);
    simulation.query(2);
    simulation.take(1, 0, MessageType::MsgPropose);
    simulation.take(2, 0, MessageType::MsgReadIndex);

    simulation.run_calmly(30);

    assert_eq!(simulation.stats.applied, before.applied + 1);
    assert_eq!(simulation.stats.answered, before.answered + 1);
    assert_eq!(simulation.history.len(), 1);
}

/// A leader that was replaced without knowing gets a confirmation that is
/// late, for a query that is being tried again. It proves nothing about the
/// queries that came after it was sent.
#[test]
fn a_late_confirmation_does_not_allow_an_old_read() {
    use MessageType::{MsgHeartbeat, MsgHeartbeatResponse, MsgReadIndex, MsgReadIndexResp};
    let mut simulation = calm_group();

    // Node 1 asks, and the leader has it confirmed. The answer is lost, and
    // the confirmation of node 2 is late.
    simulation.query(1);
    let first_try = simulation.take(1, 0, MsgReadIndex);
    simulation.deliver_now(first_try);
    for node in [1, 2] {
        let heartbeat = simulation.take(0, node, MsgHeartbeat);
        simulation.deliver_now(heartbeat);
    }
    let late = simulation.take(2, 0, MsgHeartbeatResponse);
    let confirmation = simulation.take(1, 0, MsgHeartbeatResponse);
    simulation.deliver_now(confirmation);
    simulation.take(0, 1, MsgReadIndexResp);

    // Node 1 tries again, which takes long to arrive, and then replaces the
    // leader. Something new is written.
    for _ in 0..5 {
        simulation.tick(1);
    }
    let second_try = simulation.take(1, 0, MsgReadIndex);
    // Node 2 votes for another only after some silence, but does not wait
    // long enough to try it first.
    for _ in 0..10 {
        simulation.tick(2);
    }
    for _ in 0..15 {
        simulation.tick(1);
        simulation.settle_without(0);
    }
    assert!(
        simulation.nodes[1]
            .replica
            .as_ref()
            .unwrap()
            .leads()
            .is_some()
    );
    simulation.propose(1);
    simulation.settle_without(0);
    assert_eq!(simulation.known, 1);

    // Asked now, the old leader must not answer without it.
    simulation.query(0);
    simulation.deliver_now(second_try);
    simulation.deliver_now(late);
    assert_eq!(simulation.nodes[0].queries.len(), 1);
}

impl Simulation {
    /// Delivers and saves everything, except what `lost` sends or gets.
    fn settle_without(&mut self, lost: usize) {
        for _ in 0..200 {
            self.network.retain(|m| m.from != lost && m.to != lost);
            for index in (0..self.nodes.len()).filter(|index| *index != lost) {
                self.finish_save(index);
            }
            self.deliver(0);
        }
    }
}

fn entry(index: u64, data: u8) -> LogEntry {
    LogEntry {
        index,
        data: vec![data],
    }
}

#[test]
fn a_write_replaces_what_it_says() {
    let storage = MemoryStorage::default();
    let me: ActorAddr = decode(&encode(&(1_u64, 1_u64, 1_u64)).unwrap()).unwrap();
    assert!(storage.load(GROUP, me).unwrap().is_none());
    let save = |snapshot: Option<u8>, entries: &[(u64, u8)]| {
        let write = Write {
            state: Vec::new(),
            snapshot: snapshot.map(|data| vec![data]),
            entries: entries.iter().map(|(i, data)| entry(*i, *data)).collect(),
        };
        storage.save(GROUP, me, write).unwrap();
        let saved = storage.saved(GROUP).unwrap();
        let entries: Vec<(u64, u8)> = saved.entries.iter().map(|e| (e.index, e.data[0])).collect();
        (saved.snapshot.map(|data| data[0]), entries)
    };

    assert_eq!(save(None, &[(1, 1), (2, 1), (3, 1)]).1.len(), 3);
    // From the first index on, the rest is replaced.
    assert_eq!(save(None, &[(2, 2)]), (None, vec![(1, 1), (2, 2)]));
    assert_eq!(save(None, &[]), (None, vec![(1, 1), (2, 2)]));
    // A snapshot replaces all of it.
    assert_eq!(save(Some(9), &[(3, 3)]), (Some(9), vec![(3, 3)]));
    assert_eq!(save(None, &[(4, 4)]), (Some(9), vec![(3, 3), (4, 4)]));
}
