use super::*;
use crate::distributed::DistributedError;
use spate_core::error::{ConnectErrorKind, find_source};

/// A builder for table `t` on one replica at `url`, with a 7 s startup
/// bound on `clock` and `extra` appended to its section.
fn bounded_builder(url: &str, clock: &SyncClock, extra: &str) -> ClickHouseSinkBuilder {
    let section = placed(
        &format!("shards: [{{replicas: [\"{url}\"]}}]"),
        &format!("table: t\nstartup_timeout: 7s\n{extra}"),
    );
    ClickHouseSinkBuilder::from_component_config(&section)
        .unwrap()
        .with_clock(clock.clone())
}

const STARTUP: Duration = Duration::from_secs(7);
const NO_ANSWER: &str = "no answer within 7s, the `startup_timeout` bound";

/// A replica that accepts the schema read and never answers it fails the
/// build once `startup_timeout` has passed, unavailable, with an error
/// naming the replica and the bound. Regression for #1953.
#[test]
fn a_replica_that_never_answers_fails_the_build_at_the_startup_bound() {
    let io = test_startup::runtime();
    let (clock, given) = test_startup::frozen();
    let _in = io.enter();
    let mock = Mock::new();
    let (url, held) = test_startup::silent_after(&io, &mock, 0);
    let build = bounded_builder(&url, &given, "").connect::<spate_core::deser::Owned<IdOnly>>();
    let err = test_startup::past_the_bound(&io, &clock, STARTUP, &held, build).unwrap_err();
    assert_eq!(err.kind(), ConnectErrorKind::Unavailable, "{err}");
    let Some(SchemaError::Fetch {
        url: named, source, ..
    }) = find_source(&err)
    else {
        panic!("expected the schema read to fail: {err}");
    };
    assert_eq!(
        (named.as_str(), source.to_string().as_str()),
        (url.as_str(), NO_ANSWER)
    );
}

/// A replica that answers the schema read and never answers the settings
/// check fails the build at the startup bound, unavailable.
#[test]
fn a_settings_check_with_no_answer_fails_the_build_at_the_startup_bound() {
    let io = test_startup::runtime();
    let (clock, given) = test_startup::frozen();
    let _in = io.enter();
    let mock = Mock::new();
    mock.add(handlers::provide(id_column()));
    let (url, held) = test_startup::silent_after(&io, &mock, 1);
    let build = bounded_builder(&url, &given, "").connect::<spate_core::deser::Owned<IdOnly>>();
    let err = test_startup::past_the_bound(&io, &clock, STARTUP, &held, build).unwrap_err();
    assert_eq!(err.kind(), ConnectErrorKind::Unavailable, "{err}");
    let Some(SchemaError::Settings { url: named, source }) = find_source(&err) else {
        panic!("expected the settings check to fail: {err}");
    };
    assert_eq!(
        (named.as_str(), source.to_string().as_str()),
        (url.as_str(), NO_ANSWER)
    );
}

/// Each `distributed` query that gets no answer fails `connect` at the
/// startup bound, unavailable, naming the query.
#[test]
fn a_distributed_query_with_no_answer_fails_at_the_startup_bound() {
    const BLOCK: &str = "distributed: { table: t_dist }";
    // The last is the cluster as the store's replica lists it.
    let queries = [
        "table engine",
        "a cluster macro",
        "cluster topology",
        "table columns",
        "cluster topology",
    ];
    for (answered, query) in queries.into_iter().enumerate() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let mock = Mock::new();
        mock.add(handlers::provide(id_column()));
        mock.add(handlers::provide::<u8>([1u8]));
        if answered >= 1 {
            mock.add(handlers::provide([EngineRow {
                engine: "Distributed".into(),
                engine_full: "Distributed('{cluster}', '', 't', xxHash64(id))".into(),
            }]));
        }
        if answered >= 2 {
            mock.add(handlers::provide(["prod".to_string()]));
        }
        if answered >= 3 {
            mock.add(handlers::provide(crate::testing::system_clusters(
                &[1],
                None,
            )));
        }
        if answered >= 4 {
            mock.add(handlers::provide(id_column()));
        }
        let (url, held) = test_startup::silent_after(&io, &mock, 2 + answered);
        let build =
            bounded_builder(&url, &given, BLOCK).connect::<spate_core::deser::Owned<IdOnly>>();
        let err = test_startup::past_the_bound(&io, &clock, STARTUP, &held, build).unwrap_err();
        assert_eq!(err.kind(), ConnectErrorKind::Unavailable, "{err}");
        let Some(DistributedError::Fetch {
            at,
            what,
            url: named,
            source,
        }) = find_source(&err)
        else {
            panic!("expected the {query} query to fail: {err}");
        };
        assert_eq!(
            (
                at.as_str(),
                *what,
                named.as_str(),
                source.to_string().as_str()
            ),
            (
                "sink.clickhouse.distributed",
                query,
                url.as_str(),
                NO_ANSWER
            )
        );
    }
}

/// A build on a runtime with no timer returns the replica's error: a
/// refused connection, unavailable.
#[test]
fn a_build_on_a_runtime_without_a_timer_returns_the_replicas_error() {
    let refusing = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = refusing.local_addr().unwrap();
    drop(refusing);
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap();
    let section = placed(
        &format!("shards: [{{replicas: [\"http://{addr}\"]}}]"),
        "table: t",
    );
    let err = io
        .block_on(
            ClickHouseSinkBuilder::from_component_config(&section)
                .unwrap()
                .connect::<spate_core::deser::Owned<IdOnly>>(),
        )
        .unwrap_err();
    assert_eq!(err.kind(), ConnectErrorKind::Unavailable, "{err}");
    assert!(
        matches!(find_source(&err), Some(SchemaError::Fetch { .. })),
        "{err}"
    );
}

/// A builder for table `t` over one shard per URL of `urls`, with
/// `extra` appended to its section, on `clock`.
fn store_builder(urls: &[&str], extra: &str, clock: &SyncClock) -> ClickHouseSinkBuilder {
    let shards: Vec<String> = urls
        .iter()
        .map(|url| format!("{{replicas: [\"{url}\"]}}"))
        .collect();
    let section = placed(
        &format!("shards: [{}]", shards.join(", ")),
        &format!("table: t\n{extra}"),
    );
    ClickHouseSinkBuilder::from_component_config(&section)
        .unwrap()
        .with_clock(clock.clone())
}

/// The stages of `connect` that ask every replica, in order.
const STAGES: [&str; 3] = ["schema read", "settings check", "listing"];

/// Requests the endpoint, store shard 0's replica, answers by the end of
/// each of [`STAGES`]: its own request of each stage so far, and before
/// the listings the block's engine, cluster and columns.
const ENDPOINT_ANSWERS: [usize; 3] = [1, 2, 6];

/// Queues `mock`'s answers to the first `stages` of [`STAGES`], as store
/// shard `shard`'s replica answers them in a three-shard store whose
/// `t_dist` is placed over weights 9, 10 and 11. Shard 0's replica also
/// answers the block before the listings.
fn answer_stages(mock: &Mock, shard: usize, stages: usize) {
    if stages > 0 {
        mock.add(handlers::provide(id_column()));
    }
    if stages > 1 {
        mock.add(handlers::provide::<u8>([1u8]));
    }
    if stages > 2 {
        if shard == 0 {
            answer_listing(mock, &[9, 10, 11]);
            mock.add(handlers::provide(id_column()));
        }
        mock.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10, 11],
            Some(shard),
        )));
    }
}

/// The URL a failed request of `stage` names under `err`.
fn failed_url(err: &ConnectError, stage: usize) -> Option<&str> {
    match stage {
        0 => match find_source(err) {
            Some(SchemaError::Fetch { url, .. }) => Some(url),
            _ => None,
        },
        1 => match find_source(err) {
            Some(SchemaError::Settings { url, .. }) => Some(url),
            _ => None,
        },
        _ => match find_source(err) {
            Some(DistributedError::Fetch { url, .. }) => Some(url),
            _ => None,
        },
    }
    .map(String::as_str)
}

/// Each stage of `connect` asks the replicas at once, and its first
/// failed request ends it while another replica's request of that stage
/// is still out. That request's connection is closed.
#[test]
fn the_first_failure_ends_each_connect_stage() {
    for (stage, name) in STAGES.into_iter().enumerate() {
        let io = test_startup::runtime();
        let (_clock, given) = test_startup::frozen();
        let _in = io.enter();
        let mocks = [Mock::new(), Mock::new(), Mock::new()];
        answer_stages(&mocks[0], 0, stage + 1);
        answer_stages(&mocks[1], 1, stage);
        answer_stages(&mocks[2], 2, stage);
        mocks[2].add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
        let answering = test_startup::relay(&io, &mocks[0], usize::MAX);
        // The second replica holds its request of `stage`, and the
        // third's waits until the others are in.
        let silent = test_startup::relay(&io, &mocks[1], stage);
        let failing = test_startup::gated(&io, &mocks[2], stage);
        let build = store_builder(
            &[&answering.url, &silent.url, &failing.url],
            "distributed: { table: t_dist }",
            &given,
        )
        .connect::<Owned<IdOnly>>();
        let done = test_startup::spawned(&io, build);
        test_startup::wait_for(&answering.answered, ENDPOINT_ANSWERS[stage], name);
        test_startup::wait_for(&silent.held, 1, name);
        test_startup::wait_for(&failing.arrived, 1, name);
        failing.release();
        let err = done
            .recv_timeout(spate_test::HANG)
            .expect("connect ends at the failure")
            .unwrap_err();
        assert_eq!(err.kind(), ConnectErrorKind::Unavailable, "{name}: {err}");
        assert_eq!(
            failed_url(&err, stage),
            Some(failing.url.as_str()),
            "{name}: {err}"
        );
        test_startup::wait_for(&silent.closed, 1, name);
    }
}

/// A replica that refuses a setting fails startup with the server's code
/// and that replica's URL, beside a replica that accepted it.
#[test]
fn a_replica_refusing_a_setting_fails_startup() {
    let io = test_startup::runtime();
    let (_clock, given) = test_startup::frozen();
    let _in = io.enter();
    let (accepts, refuses) = (Mock::new(), Mock::new());
    answer_stages(&accepts, 1, 2);
    refuses.add(handlers::provide(id_column()));
    // 115 = UNKNOWN_SETTING.
    refuses.add(handlers::exception(115));
    let accepting = test_startup::relay(&io, &accepts, usize::MAX);
    let refusing = test_startup::gated(&io, &refuses, 1);
    let build = store_builder(
        &[&accepting.url, &refusing.url],
        "settings: { insert_qourum: \"2\" }",
        &given,
    )
    .connect::<Owned<IdOnly>>();
    let done = test_startup::spawned(&io, build);
    test_startup::wait_for(&accepting.answered, 2, "the first replica accepts");
    test_startup::wait_for(&refusing.arrived, 1, "the second is asked");
    refusing.release();
    let err = done
        .recv_timeout(spate_test::HANG)
        .expect("connect ends at the refusal")
        .unwrap_err();
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    let Some(SchemaError::Settings { url, source }) = find_source(&err) else {
        panic!("expected the settings check to fail: {err}");
    };
    assert_eq!(url, &refusing.url);
    let reason = spate_core::error::chain(source.as_ref());
    assert!(reason.contains("115"), "{reason}");
}

/// `connect` refuses with a failed listing's error even beside a replica
/// that answered first that it is another shard.
#[test]
fn connect_refuses_with_the_failure_beside_a_moved_replica() {
    let io = test_startup::runtime();
    let (_clock, given) = test_startup::frozen();
    let _in = io.enter();
    let (moved, failed) = (Mock::new(), Mock::new());
    answer_stages(&moved, 1, 2);
    answer_listing(&moved, &[9, 10]);
    moved.add(handlers::provide(id_column()));
    moved.add(handlers::provide(crate::testing::system_clusters(
        &[9, 10],
        Some(1),
    )));
    answer_stages(&failed, 1, 2);
    failed.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    let answering = test_startup::relay(&io, &moved, usize::MAX);
    let failing = test_startup::gated(&io, &failed, 2);
    let build = store_builder(
        &[&answering.url, &failing.url],
        "distributed: { table: t_dist }",
        &given,
    )
    .connect::<Owned<IdOnly>>();
    let done = test_startup::spawned(&io, build);
    test_startup::wait_for(&answering.answered, 6, "the first replica answers");
    test_startup::wait_for(&failing.arrived, 1, "the second is asked");
    failing.release();
    let err = done
        .recv_timeout(spate_test::HANG)
        .expect("connect ends at the failure")
        .unwrap_err();
    assert_eq!(err.kind(), ConnectErrorKind::Unavailable, "{err}");
    assert_eq!(failed_url(&err, 2), Some(failing.url.as_str()), "{err}");
}

/// The replicas' schemas are compared in store order once each has
/// answered, so the refusal names the first replica in store order that
/// differs, though another answered first.
#[test]
fn the_schema_refusal_names_the_first_replica_in_store_order() {
    let io = test_startup::runtime();
    let (_clock, given) = test_startup::frozen();
    let _in = io.enter();
    let mocks = [Mock::new(), Mock::new(), Mock::new()];
    mocks[0].add(handlers::provide(id_column()));
    mocks[1].add(handlers::provide(crate::testing::system_columns(&[
        ("id", "UInt64", ""),
        ("name", "String", ""),
    ])));
    mocks[2].add(handlers::provide(crate::testing::system_columns(&[(
        "id", "UInt32", "",
    )])));
    let later = test_startup::gated(&io, &mocks[1], 0);
    let sooner = test_startup::relay(&io, &mocks[2], usize::MAX);
    let build = store_builder(&[mocks[0].url(), &later.url, &sooner.url], "", &given)
        .connect::<Owned<IdOnly>>();
    let done = test_startup::spawned(&io, build);
    test_startup::wait_for(&sooner.answered, 1, "the third replica answers");
    test_startup::wait_for(&later.arrived, 1, "the second is asked");
    later.release();
    let err = done
        .recv_timeout(spate_test::HANG)
        .expect("connect ends at the refusal")
        .unwrap_err();
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    assert!(
        err.to_string().ends_with(&format!(
            "replicas disagree on the schema of `t` from column 2:\n  {}: no more \
             columns\n  {}: name String",
            mocks[0].url(),
            later.url
        )),
        "{err}"
    );
}

/// A first replica that lists no columns refuses the store before any
/// other replica is asked: the second mock fails a request with no
/// queued answer.
#[tokio::test]
async fn a_table_missing_on_the_first_replica_is_refused_before_the_others_are_asked() {
    let (first, second) = (Mock::new(), Mock::new());
    first.add(handlers::provide(Vec::<crate::schema::ColumnRow>::new()));
    let err = store_builder(&[first.url(), second.url()], "", &SyncClock::system())
        .connect::<Owned<IdOnly>>()
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    assert!(
        err.to_string().ends_with(&format!(
            "table `t` not found (or not visible to this user) on replica {}",
            first.url()
        )),
        "{err}"
    );
}

/// `ClickHouseRowFamily` can be hand-written for a borrowed record
/// family, bypassing the derive's compile-time checks entirely, so
/// `connect` re-runs them at runtime, before it reaches the server.
#[tokio::test]
async fn connect_rejects_a_hand_written_familys_bad_columns() {
    use spate_core::deser::RecFamily;

    struct BadColumns;
    impl RecFamily for BadColumns {
        type Rec<'buf> = Vec<u8>;
    }
    impl crate::ClickHouseRowFamily for BadColumns {
        const COLUMNS: &'static [&'static str] = &["id", "id"];
    }

    // The replica is unroutable, so reaching it would surface as `Fetch`.
    let err = ClickHouseSinkBuilder::from_component_config(&placed(
        "shards: [{replicas: [\"http://127.0.0.1:1\"]}]",
        "table: t",
    ))
    .unwrap()
    .connect::<BadColumns>()
    .await
    .unwrap_err();
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    let Some(SchemaError::Columns(msg)) = find_source(&err) else {
        panic!("the column check runs before the fetch: {err}");
    };
    assert_eq!(msg, "sink.clickhouse: column `id` is listed more than once");
    assert_eq!(err.reason(), msg);
}
