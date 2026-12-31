use super::*;
use spate_core::clock::TestClock;
use spate_core::error::ErrorClass;
use std::sync::mpsc;

/// The check of a sink with one shard per URL of `urls`, each answering
/// on the mock of `mocks` at its place, connected by `t_dist` over `t`
/// with weights from 9, its `distributed` block on `clock`. The first is
/// the endpoint. Each replica is asked at once with the others, so each
/// has a mock of its own.
async fn short_check(
    mocks: &[&Mock],
    clock: &SyncClock,
    urls: &[&str],
) -> spate_core::sink::SinkCheckFn {
    use spate_core::sink::SinkBundle;
    for mock in mocks {
        mock.add(handlers::provide(id_column()));
    }
    for mock in mocks {
        mock.add(handlers::provide::<u8>([1u8]));
    }
    let weights: Vec<u32> = (9..).take(urls.len()).collect();
    answer_round(mocks, &weights);
    let shards: Vec<String> = urls
        .iter()
        .map(|url| format!("{{replicas: [\"{url}\"]}}"))
        .collect();
    let section = placed(
        &format!("shards: [{}]", shards.join(", ")),
        "table: t\ndistributed: { table: t_dist }",
    );
    ClickHouseSinkBuilder::from_component_config(&section)
        .unwrap()
        .with_clock(clock.clone())
        .connect::<Owned<IdOnly>>()
        .await
        .expect("the mock answers every query")
        .into_parts()
        .check
        .expect("a distributed block attaches a check")
}

/// Queues one read of `t_dist` that finds the cluster at `weights`, one
/// shard per replica of `mocks`, with each replica marking its own shard.
fn answer_round(mocks: &[&Mock], weights: &[u32]) {
    answer_listing(mocks[0], weights);
    mocks[0].add(handlers::provide(id_column()));
    for (shard, mock) in mocks.iter().enumerate() {
        mock.add(handlers::provide(crate::testing::system_clusters(
            weights,
            Some(shard),
        )));
    }
}

/// Queues a re-read that finds one shard left while the second replica
/// still lists both.
fn answer_one_left(mocks: [&Mock; 2]) {
    answer_listing(mocks[0], &[9]);
    mocks[0].add(handlers::provide(crate::testing::system_clusters(
        &[9],
        Some(0),
    )));
    mocks[1].add(handlers::provide(crate::testing::system_clusters(
        &[9, 10],
        Some(1),
    )));
}

/// Queues a re-read in which the endpoint, the first replica, fails, so
/// the second is asked for its own listing and finds itself in its place.
fn endpoint_fails(mocks: [&Mock; 2]) {
    mocks[0].add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    mocks[1].add(handlers::provide(crate::testing::system_clusters(
        &[9, 10],
        Some(1),
    )));
}

/// The listing of a restarting node that answers before it registers
/// again: no rows for the cluster.
fn answer_none(mock: &Mock) {
    mock.add(handlers::provide(
        Vec::<distributed::ClusterReplicaRow>::new(),
    ));
}

/// The class of what `check` returns, and its reason.
async fn round(check: &spate_core::sink::SinkCheckFn) -> Result<(), (ErrorClass, String)> {
    check()
        .await
        .map_err(|e| (e.class(), spate_core::error::chain(&e)))
}

/// Fewer shards that a replica does not confirm cannot tell up to the
/// bound, and fail the run once it has passed.
#[tokio::test]
async fn fewer_shards_fail_the_check_once_past_the_bound() {
    let mocks = [Mock::new(), Mock::new()];
    let both = [&mocks[0], &mocks[1]];
    let (clock, given) = test_startup::frozen();
    let check = short_check(&both, &given, &[mocks[0].url(), mocks[1].url()]).await;
    answer_one_left(both);
    let (class, _) = round(&check).await.unwrap_err();
    assert_eq!(class, ErrorClass::Retryable);
    clock.advance(Duration::from_secs(300));
    answer_one_left(both);
    let (class, _) = round(&check).await.unwrap_err();
    assert_eq!(class, ErrorClass::Retryable, "at the bound");
    clock.advance(Duration::from_millis(1));
    // Past the bound no replica is asked.
    answer_listing(&mocks[0], &[9]);
    let (class, reason) = round(&check).await.unwrap_err();
    assert_eq!(class, ErrorClass::Fatal, "{reason}");
    assert!(
        reason.contains("cluster `prod` lists 1 of the store's 2 shard(s)"),
        "{reason}"
    );
    assert!(reason.contains("for 300s"), "{reason}");
}

/// A round that passes restarts the bound.
#[tokio::test]
async fn a_passing_round_restarts_the_bound() {
    let mocks = [Mock::new(), Mock::new()];
    let both = [&mocks[0], &mocks[1]];
    let (clock, given) = test_startup::frozen();
    let check = short_check(&both, &given, &[mocks[0].url(), mocks[1].url()]).await;
    answer_one_left(both);
    let (class, _) = round(&check).await.unwrap_err();
    assert_eq!(class, ErrorClass::Retryable);
    clock.advance(Duration::from_secs(240));
    answer_round(&both, &[9, 10]);
    round(&check).await.expect("the shard is back");
    answer_one_left(both);
    round(&check).await.unwrap_err();
    clock.advance(Duration::from_secs(240));
    answer_one_left(both);
    let (class, reason) = round(&check).await.unwrap_err();
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
}

/// In a rolling restart each node is held to its own bound. A round
/// between two restarts reads the full count, while the next node no
/// longer answers, and restarts the bound.
#[tokio::test]
async fn a_rolling_restart_holds_each_node_to_its_own_bound() {
    let mocks = [Mock::new(), Mock::new(), Mock::new()];
    let [first, second, third] = [&mocks[0], &mocks[1], &mocks[2]];
    let (clock, given) = test_startup::frozen();
    let urls = [first.url(), second.url(), third.url()];
    let check = short_check(&[first, second, third], &given, &urls).await;
    let unavailable = || handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE);
    // The third node restarts, and lists no rows until it registers.
    answer_listing(first, &[9, 10]);
    first.add(handlers::provide(crate::testing::system_clusters(
        &[9, 10],
        Some(0),
    )));
    second.add(handlers::provide(crate::testing::system_clusters(
        &[9, 10],
        Some(1),
    )));
    answer_none(third);
    let (class, reason) = round(&check).await.unwrap_err();
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
    // It is back, and the second node has stopped answering but is
    // still registered.
    clock.advance(Duration::from_secs(180));
    answer_listing(first, &[9, 10, 11]);
    first.add(handlers::provide(id_column()));
    first.add(handlers::provide(crate::testing::system_clusters(
        &[9, 10, 11],
        Some(0),
    )));
    second.add(unavailable());
    // A re-read asks past the replica that fails.
    third.add(handlers::provide(crate::testing::system_clusters(
        &[9, 10, 11],
        Some(2),
    )));
    let (class, reason) = round(&check).await.unwrap_err();
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
    // The second node has been missing for 121s.
    clock.advance(Duration::from_secs(121));
    answer_listing(first, &[9, 11]);
    first.add(handlers::provide(crate::testing::system_clusters(
        &[9, 11],
        Some(0),
    )));
    answer_none(second);
    third.add(handlers::provide(crate::testing::system_clusters(
        &[9, 11],
        Some(1),
    )));
    let (class, reason) = round(&check).await.unwrap_err();
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
}

/// The bound starts before the replicas are asked, so a round that a
/// silent replica keeps from ending still counts toward it.
#[test]
fn the_bound_starts_before_a_silent_replica_is_asked() {
    let io = test_startup::runtime();
    let (clock, given) = test_startup::frozen();
    let _in = io.enter();
    let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
    let answering = test_startup::relay(&io, &first, usize::MAX);
    // The second replica answers `connect`, then holds every request.
    let silent = test_startup::relay(&io, &second, CONNECT_REQUESTS);
    let check = io.block_on(check_beside(
        &front,
        front.url(),
        &[&first, &second],
        &[&answering.url, &silent.url],
        &given,
    ));
    test_startup::wait_for(&answering.answered, CONNECT_REQUESTS, "connect is answered");
    answer_listing(&front, &[9]);
    first.add(handlers::provide(crate::testing::system_clusters(
        &[9],
        Some(0),
    )));
    test_startup::abandon_once_ready(&io, &[&silent.held, &answering.answered], check());
    clock.advance(Duration::from_secs(301));
    answer_listing(&front, &[9]);
    let (class, reason) = io.block_on(round(&check)).unwrap_err();
    assert_eq!(class, ErrorClass::Fatal, "{reason}");
}

/// A round that cannot tell before it reads the shard count, here a
/// failed endpoint request, keeps the bound running.
#[tokio::test]
async fn a_round_that_reads_no_count_keeps_the_bound() {
    let mocks = [Mock::new(), Mock::new()];
    let both = [&mocks[0], &mocks[1]];
    let (clock, given) = test_startup::frozen();
    let check = short_check(&both, &given, &[mocks[0].url(), mocks[1].url()]).await;
    answer_one_left(both);
    round(&check).await.unwrap_err();
    clock.advance(Duration::from_secs(240));
    endpoint_fails(both);
    round(&check).await.unwrap_err();
    clock.advance(Duration::from_secs(61));
    answer_listing(&mocks[0], &[9]);
    let (class, reason) = round(&check).await.unwrap_err();
    assert_eq!(class, ErrorClass::Fatal, "{reason}");
}

/// Only fewer shards start the bound: a failed endpoint request cannot
/// tell however long it lasts.
#[tokio::test]
async fn only_fewer_shards_start_the_bound() {
    let mocks = [Mock::new(), Mock::new()];
    let both = [&mocks[0], &mocks[1]];
    let (clock, given) = test_startup::frozen();
    let check = short_check(&both, &given, &[mocks[0].url(), mocks[1].url()]).await;
    endpoint_fails(both);
    let (class, _) = round(&check).await.unwrap_err();
    assert_eq!(class, ErrorClass::Retryable);
    clock.advance(Duration::from_secs(600));
    answer_one_left(both);
    let (class, reason) = round(&check).await.unwrap_err();
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
}

/// Requests a store replica answers at `connect`: its schema read, its
/// settings check and its listing of the cluster.
const CONNECT_REQUESTS: usize = 3;

/// The check of a sink with one shard per URL of `urls`, each answering
/// `connect` on its mock of `mocks`, with weights from 9. Its
/// `distributed` block's endpoint is `front_url`, answering on `front`,
/// and its time is on `clock`.
async fn check_beside(
    front: &Mock,
    front_url: &str,
    mocks: &[&Mock],
    urls: &[&str],
    clock: &SyncClock,
) -> spate_core::sink::SinkCheckFn {
    use spate_core::sink::SinkBundle;
    for mock in mocks {
        mock.add(handlers::provide(id_column()));
    }
    for mock in mocks {
        mock.add(handlers::provide::<u8>([1u8]));
    }
    let weights: Vec<u32> = (9..).take(urls.len()).collect();
    answer_listing(front, &weights);
    front.add(handlers::provide(id_column()));
    for (shard, mock) in mocks.iter().enumerate() {
        mock.add(handlers::provide(crate::testing::system_clusters(
            &weights,
            Some(shard),
        )));
    }
    let shards: Vec<String> = urls
        .iter()
        .map(|url| format!("{{replicas: [\"{url}\"]}}"))
        .collect();
    let section = placed(
        &format!("shards: [{}]", shards.join(", ")),
        &format!("table: t\ndistributed: {{ table: t_dist, endpoint: \"{front_url}\" }}"),
    );
    ClickHouseSinkBuilder::from_component_config(&section)
        .unwrap()
        .with_clock(clock.clone())
        .connect::<Owned<IdOnly>>()
        .await
        .expect("the mock answers every query")
        .into_parts()
        .check
        .expect("a distributed block attaches a check")
}

/// One round of `check` on `io`, with `clock` moved by `by` once each
/// of `ready` has yielded.
fn round_past(
    io: &tokio::runtime::Runtime,
    clock: &TestClock,
    by: Duration,
    ready: &[&mpsc::Receiver<()>],
    check: &spate_core::sink::SinkCheckFn,
) -> Result<(), (ErrorClass, String)> {
    test_startup::past_once_ready(io, clock, by, ready, check())
        .map_err(|e| (e.class(), spate_core::error::chain(&e)))
}

/// The end of the replicas' share of a re-read's round.
const REPLICAS_BY: Duration = Duration::from_secs(20);

/// A re-read asks every replica at once, so one that does not answer
/// keeps no other from being asked within the round: a replica after it
/// that names another shard fails the run, and the silent one's request
/// ends at the replicas' share. Its connection is closed once the round
/// ends.
#[test]
fn a_silent_replica_holds_no_other_from_the_round() {
    let io = test_startup::runtime();
    let (clock, given) = test_startup::frozen();
    let _in = io.enter();
    let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
    let silent = test_startup::relay(&io, &first, CONNECT_REQUESTS);
    let answering = test_startup::relay(&io, &second, usize::MAX);
    let check = io.block_on(check_beside(
        &front,
        front.url(),
        &[&first, &second],
        &[&silent.url, &answering.url],
        &given,
    ));
    test_startup::wait_for(&answering.answered, CONNECT_REQUESTS, "connect is answered");
    answer_listing(&front, &[9, 10]);
    front.add(handlers::provide(id_column()));
    second.add(handlers::provide(crate::testing::system_clusters(
        &[9, 10],
        Some(0),
    )));
    let ready = [&silent.held, &answering.answered];
    let (class, reason) = round_past(&io, &clock, REPLICAS_BY, &ready, &check).unwrap_err();
    assert_eq!(class, ErrorClass::Fatal, "{reason}");
    assert!(
        reason.contains(&format!(
            "store shard 1 (replica {}) answers that it is shard_num 1",
            answering.url
        )),
        "{reason}"
    );
    test_startup::wait_for(
        &silent.closed,
        1,
        "the silent request's connection is closed",
    );
    // With the second replica in its place, the silent one's request is
    // the reason, ended at the replicas' share.
    answer_listing(&front, &[9, 10]);
    front.add(handlers::provide(id_column()));
    second.add(handlers::provide(crate::testing::system_clusters(
        &[9, 10],
        Some(1),
    )));
    let (class, reason) = round_past(&io, &clock, REPLICAS_BY, &ready, &check).unwrap_err();
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
    assert!(
        reason.contains(&format!("from {}", silent.url))
            && reason.contains(
                "no answer within 20s of the re-read's start, this request's share of the \
                 30s round"
            ),
        "{reason}"
    );
}

/// While the endpoint does not answer, the replicas are asked at once
/// too, so one that does not answer keeps no other from being read.
#[test]
fn a_silent_replica_holds_no_other_without_the_endpoint() {
    let io = test_startup::runtime();
    let (clock, given) = test_startup::frozen();
    let _in = io.enter();
    let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
    let silent = test_startup::relay(&io, &first, CONNECT_REQUESTS);
    let answering = test_startup::relay(&io, &second, usize::MAX);
    let check = io.block_on(check_beside(
        &front,
        front.url(),
        &[&first, &second],
        &[&silent.url, &answering.url],
        &given,
    ));
    test_startup::wait_for(&answering.answered, CONNECT_REQUESTS, "connect is answered");
    front.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    second.add(handlers::provide(crate::testing::system_clusters(
        &[9, 10],
        Some(0),
    )));
    let ready = [&silent.held, &answering.answered];
    let (class, reason) = round_past(&io, &clock, REPLICAS_BY, &ready, &check).unwrap_err();
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
    assert!(
        reason.contains(&format!(
            "{} did not answer, and store shard 1 (replica {}) answers that it is shard_num 1",
            front.url(),
            answering.url
        )),
        "{reason}"
    );
}

/// While the endpoint does not answer, the first replica in store order
/// that names another shard is the reason, whichever answers first.
#[test]
fn the_first_moved_replica_in_store_order_is_named_without_the_endpoint() {
    let io = test_startup::runtime();
    let (_clock, given) = test_startup::frozen();
    let _in = io.enter();
    let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
    let later = test_startup::gated(&io, &first, CONNECT_REQUESTS);
    let sooner = test_startup::relay(&io, &second, usize::MAX);
    let check = io.block_on(check_beside(
        &front,
        front.url(),
        &[&first, &second],
        &[&later.url, &sooner.url],
        &given,
    ));
    test_startup::wait_for(&sooner.answered, CONNECT_REQUESTS, "connect is answered");
    front.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    // Each answers that it is the other's shard.
    first.add(handlers::provide(crate::testing::system_clusters(
        &[9, 10],
        Some(1),
    )));
    second.add(handlers::provide(crate::testing::system_clusters(
        &[9, 10],
        Some(0),
    )));
    let done = test_startup::spawned(&io, check());
    test_startup::wait_for(&sooner.answered, 1, "the second replica answers");
    test_startup::wait_for(&later.arrived, 1, "the first replica is asked");
    later.release();
    let reason = done
        .recv_timeout(spate_test::HANG)
        .expect("the round ends")
        .map_err(|e| spate_core::error::chain(&e))
        .unwrap_err();
    assert!(
        reason.contains(&format!(
            "{} did not answer, and store shard 0 (replica {}) answers that it is shard_num 2",
            front.url(),
            later.url
        )),
        "{reason}"
    );
}

/// An endpoint that does not answer is given the first third of the
/// round, and the replicas are then asked for their own listings.
#[test]
fn a_silent_endpoint_ends_at_its_share() {
    let io = test_startup::runtime();
    let (clock, given) = test_startup::frozen();
    let _in = io.enter();
    let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
    // The endpoint answers its engine, cluster and columns at `connect`.
    let endpoint = test_startup::relay(&io, &front, 3);
    let check = io.block_on(check_beside(
        &front,
        &endpoint.url,
        &[&first, &second],
        &[first.url(), second.url()],
        &given,
    ));
    for (shard, mock) in [&first, &second].into_iter().enumerate() {
        mock.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10],
            Some(shard),
        )));
    }
    let (class, reason) = round_past(
        &io,
        &clock,
        Duration::from_secs(10),
        &[&endpoint.held],
        &check,
    )
    .unwrap_err();
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
    assert!(
        reason.contains(&format!(
            "could not fetch table engine from {}",
            endpoint.url
        )) && reason.contains(
            "no answer within 10s of the re-read's start, this request's share of the \
                 30s round"
        ),
        "{reason}"
    );
}

/// While the cluster lists fewer shards, a replica that does not answer
/// is given the replicas' share of the round.
#[test]
fn a_silent_replica_ends_at_its_share_while_shards_are_missing() {
    let io = test_startup::runtime();
    let (clock, given) = test_startup::frozen();
    let _in = io.enter();
    let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
    let silent = test_startup::relay(&io, &first, CONNECT_REQUESTS);
    let answering = test_startup::relay(&io, &second, usize::MAX);
    let check = io.block_on(check_beside(
        &front,
        front.url(),
        &[&first, &second],
        &[&silent.url, &answering.url],
        &given,
    ));
    test_startup::wait_for(&answering.answered, CONNECT_REQUESTS, "connect is answered");
    answer_listing(&front, &[9]);
    second.add(handlers::provide(crate::testing::system_clusters(
        &[9],
        Some(0),
    )));
    let ready = [&silent.held, &answering.answered];
    let (class, reason) = round_past(&io, &clock, REPLICAS_BY, &ready, &check).unwrap_err();
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
    assert!(
        reason.contains("no answer within 20s of the re-read's start")
            && reason.contains("cluster `prod` lists 1 of the store's 2 shard(s)"),
        "{reason}"
    );
}

/// While the cluster lists fewer shards, the replicas are asked at once,
/// so one that does not answer keeps no other from being asked. The first
/// failure ends the round with its client error, and the silent
/// request's connection is closed.
#[test]
fn a_silent_replica_holds_no_other_while_shards_are_missing() {
    let io = test_startup::runtime();
    let (clock, given) = test_startup::frozen();
    let _in = io.enter();
    let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
    let silent = test_startup::relay(&io, &first, CONNECT_REQUESTS);
    let check = io.block_on(check_beside(
        &front,
        front.url(),
        &[&first, &second],
        &[&silent.url, second.url()],
        &given,
    ));
    answer_listing(&front, &[9]);
    second.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    let (class, reason) =
        round_past(&io, &clock, Duration::ZERO, &[&silent.held], &check).unwrap_err();
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
    assert_eq!(
        reason,
        format!(
            "sink error (Retryable): sink.clickhouse.distributed: could not fetch cluster \
             topology from {}; cluster `prod` lists 1 of the store's 2 shard(s): bad \
             response: Service Unavailable",
            second.url()
        )
    );
    test_startup::wait_for(
        &silent.closed,
        1,
        "the silent request's connection is closed",
    );
}

/// While the cluster lists fewer shards, a replica's failure is the
/// reason though another replica's count that does not match came
/// first.
#[test]
fn a_short_round_reports_a_failure_over_a_count_seen_first() {
    let io = test_startup::runtime();
    let (clock, given) = test_startup::frozen();
    let _in = io.enter();
    let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
    let answering = test_startup::relay(&io, &first, usize::MAX);
    let silent = test_startup::relay(&io, &second, CONNECT_REQUESTS);
    let check = io.block_on(check_beside(
        &front,
        front.url(),
        &[&first, &second],
        &[&answering.url, &silent.url],
        &given,
    ));
    test_startup::wait_for(&answering.answered, CONNECT_REQUESTS, "connect is answered");
    answer_listing(&front, &[9]);
    first.add(handlers::provide(crate::testing::system_clusters(
        &[9, 10],
        Some(0),
    )));
    let ready = [&answering.answered, &silent.held];
    let (class, reason) = round_past(&io, &clock, REPLICAS_BY, &ready, &check).unwrap_err();
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
    assert!(
        reason.contains(&format!(
            "could not fetch cluster topology from {}; cluster `prod` lists 1 of the \
             store's 2 shard(s): no answer within 20s of the re-read's start",
            silent.url
        )),
        "{reason}"
    );
}

/// With every slot of the round held by a replica that does not answer,
/// the replica queued behind them is asked past its share and ends at
/// once, so the round ends once the share has passed and cannot tell.
#[test]
fn a_round_with_every_slot_silent_ends_within_the_round() {
    let io = test_startup::runtime();
    let (clock, given) = test_startup::frozen();
    let _in = io.enter();
    let replicas = spate_core::sink::REPLICAS_AT_ONCE.get() + 1;
    let front = Mock::new();
    let mocks: Vec<Mock> = (0..replicas).map(|_| Mock::new()).collect();
    let silent: Vec<test_startup::Relay> = mocks
        .iter()
        .map(|mock| test_startup::relay(&io, mock, CONNECT_REQUESTS))
        .collect();
    let check = io.block_on(check_beside(
        &front,
        front.url(),
        &mocks.iter().collect::<Vec<_>>(),
        &silent.iter().map(|s| s.url.as_str()).collect::<Vec<_>>(),
        &given,
    ));
    let weights: Vec<u32> = (9..).take(replicas).collect();
    answer_listing(&front, &weights);
    front.add(handlers::provide(id_column()));
    // The first replicas in store order fill the slots.
    let ready: Vec<&mpsc::Receiver<()>> = silent[..replicas - 1].iter().map(|s| &s.held).collect();
    let (class, reason) = round_past(&io, &clock, REPLICAS_BY, &ready, &check).unwrap_err();
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
    assert!(
        reason.contains(&format!("from {}", silent[0].url))
            && reason.contains("no answer within 20s of the re-read's start"),
        "{reason}"
    );
}
