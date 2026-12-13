//! The envelope stage on a PostgreSQL KMS: a message sealed on the way out
//! opens on the way in, only for its tenant; and end to end, the outbox and
//! the inbox hold nothing but ciphertext while the two ends see the clear.
//! Needs a live database:
//!
//! ```text
//! ASCETIC_DDD_TEST_PG_URL=postgresql://user:pass@localhost/db \
//!     cargo test -p ascetic-ddd-dek --all-features -- --ignored
//! ```

#![cfg(all(feature = "bus", feature = "pg"))]

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use ascetic_ddd_bus::{Bridge, Bus, Message, Permanent, Stage, Target};
use ascetic_ddd_dek::stage::{DEK, DEK_ALGORITHM, DEK_BOUND_TO, MESSAGE_ID, TENANT_ID};
use ascetic_ddd_dek::{
    ByDestination, EnvelopeStage, Opening, Pacing, Reuse, Sealing, SealingOptions,
    SealingParameters, Unroutable, UnsealedChannel,
};
use ascetic_ddd_inbox::{INBOX_SCHEME, Loops as InboxLoops, PgInbox};
use ascetic_ddd_kms::{Algorithm, KeyCustody, PgKeyManagementService};
use ascetic_ddd_outbox::{Loops as OutboxLoops, OUTBOX_SCHEME, PgOutbox};
use ascetic_ddd_session::pg::Identifier;
use ascetic_ddd_session::pg::deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use ascetic_ddd_session::pg::tokio_postgres::{Config, NoTls};
use ascetic_ddd_session::{PgAccess, PgSessionPool, Session, SessionError, SessionPool};
use tokio::sync::mpsc;

const DEFAULT_URL: &str = "postgresql://devel:devel@localhost:5432/devel_karmabot_test";

fn pool_at(url: &str) -> Pool {
    let manager = Manager::from_config(
        Config::from_str(url).expect("a valid PostgreSQL URL"),
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("the pool can be built")
}

fn pool() -> Pool {
    pool_at(&std::env::var("ASCETIC_DDD_TEST_PG_URL").unwrap_or_else(|_| DEFAULT_URL.to_owned()))
}

type PgStage = EnvelopeStage<PgSessionPool, PgKeyManagementService>;

/// The pacing `Pacing::fitted` makes for `reuse`, a seal waiting two
/// seconds for its draw instead of a quarter, its back-off's first step
/// twice that, as the pacing's rules ask. These tests check what a stage
/// seals and opens, not how soon a draw lands; on a machine of four cores
/// and a spinning disk a draw ran past the quarter, the tests at once or
/// one at a time where the draw made the tenant's KEK (measured
/// 2026-11-16: four or five tests unavailable in each of three runs at
/// once; one in a run of one test at a time on PostgreSQL 18). The wait
/// itself is checked by the draws' tests (`draws.rs`), on a paused clock.
fn patient(reuse: Reuse) -> Pacing {
    Pacing::fitted(reuse)
        .with_wait(Duration::from_secs(2))
        .with_backoff(Duration::from_secs(4), Duration::from_secs(30))
}

/// The keys an opening holds, as `Sealing::over` fits them.
const KEYS: usize = 16_384;

/// A KMS under `master` whose tables are the test's own: the KEKs' in
/// `table`, the signing and MAC keys' beside it.
fn kms_in(master: &ascetic_ddd_kms::Key, table: &str) -> PgKeyManagementService {
    PgKeyManagementService::new(master.clone())
        .with_table(Identifier::new(table).unwrap())
        .with_signing_table(Identifier::new(format!("{table}_sign")).unwrap())
        .with_mac_table(Identifier::new(format!("{table}_mac")).unwrap())
}

/// The KMS's tables dropped and made again: a test starts from none.
async fn fresh(kms: &PgKeyManagementService) {
    let sessions = PgSessionPool::new(pool());
    kms.teardown(&sessions).await.unwrap();
    kms.migrate(&sessions).await.unwrap();
}

/// A KMS in tables of its own per test, and the stage over it.
async fn stage(name: &str) -> Arc<PgStage> {
    let master = Algorithm::Aes256Gcm.generate_key().unwrap();
    let kms = kms_in(&master, &format!("kek_stage_{name}"));
    fresh(&kms).await;
    Arc::new(EnvelopeStage::new(PgSessionPool::new(pool()), kms))
}

fn message(tenant_id: &str, payload: &str) -> Message {
    identified(tenant_id, "00000000-0000-4000-8000-000000000001", payload)
}

fn identified(tenant_id: &str, message_id: &str, payload: &str) -> Message {
    Message::new(payload.as_bytes())
        .with_header(TENANT_ID, tenant_id)
        .with_header(MESSAGE_ID, message_id)
}

/// The sealed payload and its key headers of `from`, under the identity of
/// `to`: what a substitution in a store or a broker looks like.
fn moved(from: &Message, to: Message) -> Message {
    let mut moved = to.with_payload(from.payload().to_vec());
    for name in [DEK, DEK_ALGORITHM, DEK_BOUND_TO] {
        moved = moved.with_header(name, from.header(name).unwrap().to_vec());
    }
    moved
}

fn text(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).unwrap()
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn a_message_is_sealed_on_the_way_out_and_opened_on_the_way_in() {
    let sealing = stage("round_trip").await;
    let sealed = sealing
        .outbound(message("tenant-1", "the order's events"))
        .await
        .unwrap();
    assert_ne!(sealed.payload(), b"the order's events");
    assert!(
        !sealed.payload().windows(5).any(|w| w == b"order"),
        "no plaintext on the wire"
    );
    assert_eq!(text(sealed.header(DEK_ALGORITHM).unwrap()), "AES-256-GCM");
    assert_eq!(
        text(sealed.header(DEK_BOUND_TO).unwrap()),
        "tenant_id,message_id"
    );
    assert!(sealed.header(DEK).is_some());
    assert_eq!(text(sealed.header(TENANT_ID).unwrap()), "tenant-1");

    let opened = sealing.inbound(sealed.clone()).await.unwrap();
    assert_eq!(opened.payload(), b"the order's events");
    for name in [DEK, DEK_ALGORITHM, DEK_BOUND_TO] {
        assert!(opened.header(name).is_none(), "{name} is gone");
    }
    assert_eq!(text(opened.header(TENANT_ID).unwrap()), "tenant-1");
    assert!(opened.header(MESSAGE_ID).is_some());

    // Two messages of one tenant get two keys.
    let again = sealing
        .outbound(message("tenant-1", "the order's events"))
        .await
        .unwrap();
    assert_ne!(again.header(DEK), sealed.header(DEK));
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn another_tenant_does_not_open_it() {
    let sealing = stage("other_tenant").await;
    let sealed = sealing
        .outbound(message("tenant-1", "secret"))
        .await
        .unwrap();
    // The other tenant has keys of its own.
    sealing
        .outbound(message("tenant-2", "its own"))
        .await
        .unwrap();
    let relabelled = sealed
        .without_header(TENANT_ID)
        .with_header(TENANT_ID, "tenant-2");
    let error = sealing.inbound(relabelled).await.unwrap_err();
    assert!(error.is::<Permanent>(), "{error}");
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn a_payload_moved_under_another_message_does_not_open() {
    let sealing = stage("moved").await;
    let a = sealing
        .outbound(identified(
            "tenant-1",
            "00000000-0000-4000-8000-00000000000a",
            "shipped",
        ))
        .await
        .unwrap();
    let b = identified(
        "tenant-1",
        "00000000-0000-4000-8000-00000000000b",
        "cancelled",
    );
    let error = sealing.inbound(moved(&a, b)).await.unwrap_err();
    assert!(error.is::<Permanent>(), "{error}");
    // The same message again, as at-least-once delivery brings it, opens.
    assert_eq!(
        sealing.inbound(a.clone()).await.unwrap().payload(),
        b"shipped"
    );
    assert_eq!(sealing.inbound(a).await.unwrap().payload(), b"shipped");
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn the_binding_is_the_sealing_side_s_and_travels_with_the_message() {
    // Two stages over one KMS: one bound to the tenant and the id, one to
    // the tenant alone.
    let master_key = Algorithm::Aes256Gcm.generate_key().unwrap();
    let kms = || kms_in(&master_key, "kek_stage_binding");
    fresh(&kms()).await;
    let by_identity = EnvelopeStage::new(PgSessionPool::new(pool()), kms());
    let by_tenant = EnvelopeStage::new(PgSessionPool::new(pool()), kms()).bound_to([TENANT_ID]);

    // A message with no id is refused under the default binding …
    let unidentified = Message::new(b"secret".to_vec()).with_header(TENANT_ID, "tenant-1");
    let error = by_identity
        .outbound(unidentified.clone())
        .await
        .unwrap_err();
    assert!(error.is::<Permanent>(), "{error}");
    // … and sealed by the stage bound to the tenant alone, which the other
    // opens, reading the binding from the message.
    let sealed = by_tenant.outbound(unidentified).await.unwrap();
    assert_eq!(text(sealed.header(DEK_BOUND_TO).unwrap()), "tenant_id");
    assert_eq!(
        by_identity.inbound(sealed).await.unwrap().payload(),
        b"secret"
    );
}

/// A stage that reuses a DEK seals so many messages under one key, then
/// draws a fresh one; every one opens, through a cache that unwraps each
/// key once.
#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn a_reused_dek_serves_so_many_messages_and_each_opens() {
    let master_key = Algorithm::Aes256Gcm.generate_key().unwrap();
    let kms = || kms_in(&master_key, "kek_stage_reuse");
    fresh(&kms()).await;
    let reuse = Reuse {
        messages: 2,
        lifetime: Duration::from_secs(3600),
    };
    let sealing = EnvelopeStage::new(PgSessionPool::new(pool()), kms())
        .paced(reuse, patient(reuse))
        .unwrap();
    let opening = EnvelopeStage::new(PgSessionPool::new(pool()), kms());

    let mut sealed = Vec::new();
    for i in 0..5u8 {
        let id = format!("00000000-0000-4000-8000-0000000000{i:02}");
        let tenant = if i < 4 { "tenant-1" } else { "tenant-2" };
        sealed.push(
            sealing
                .outbound(identified(tenant, &id, &format!("message {i}")))
                .await
                .unwrap(),
        );
    }
    let deks: Vec<&[u8]> = sealed.iter().map(|m| m.header(DEK).unwrap()).collect();
    assert_eq!(deks[0], deks[1], "two messages under one key");
    assert_ne!(deks[1], deks[2], "then a fresh one");
    assert_eq!(deks[2], deks[3]);
    assert_ne!(deks[3], deks[4], "another tenant, another key");

    for (i, message) in sealed.into_iter().enumerate() {
        let opened = opening.inbound(message).await.unwrap();
        assert_eq!(opened.payload(), format!("message {i}").as_bytes());
    }
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn a_message_without_a_tenant_is_refused_for_good() {
    let sealing = stage("no_tenant").await;
    let error = sealing
        .outbound(Message::new(b"secret".to_vec()))
        .await
        .unwrap_err();
    assert!(error.is::<Permanent>(), "{error}");
    let error = sealing
        .inbound(Message::new(b"secret".to_vec()))
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<Permanent>().map(Permanent::cause),
        Some(ascetic_ddd_dek::causes::MALFORMED),
        "{error}"
    );
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn a_shredded_tenant_s_messages_are_refused_for_good() {
    let sealing = stage("shredded").await;
    let sealed = sealing
        .outbound(message("tenant-1", "secret"))
        .await
        .unwrap();
    let kms = PgKeyManagementService::new(Algorithm::Aes256Gcm.generate_key().unwrap())
        .with_table(Identifier::new("kek_stage_shredded").unwrap());
    PgSessionPool::new(pool())
        .session(async |session| kms.delete_kek(&session, "tenant-1").await)
        .await
        .unwrap();
    let error = sealing.inbound(sealed).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<Permanent>().map(Permanent::cause),
        Some(ascetic_ddd_dek::causes::GONE),
        "{error}"
    );
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn a_kms_out_of_reach_is_a_failure_of_the_moment() {
    let kms = PgKeyManagementService::new(Algorithm::Aes256Gcm.generate_key().unwrap());
    let unreachable =
        PgSessionPool::new(pool_at("postgresql://nobody:nothing@127.0.0.1:1/nowhere"));
    let sealing = EnvelopeStage::new(unreachable, kms);
    let error = sealing
        .outbound(message("tenant-1", "secret"))
        .await
        .unwrap_err();
    assert!(!error.is::<Permanent>(), "{error}");
    // At the opening end a KMS out of reach answers no tenant: the inbox
    // holds the message over the stage (ADR-0040 decision 3).
    let sealed = stage("unreachable")
        .await
        .outbound(message("tenant-1", "secret"))
        .await
        .unwrap();
    let error = sealing.inbound(sealed).await.unwrap_err();
    let told = error
        .downcast_ref::<ascetic_ddd_bus::Unavailable>()
        .unwrap_or_else(|| panic!("unavailable: {error}"));
    assert_eq!(
        (told.cause(), told.scope()),
        (
            ascetic_ddd_dek::causes::UNAVAILABLE,
            ascetic_ddd_bus::Scope::Stage
        )
    );
}

/// The whole path of ADR-0002: the command's transaction seals into the
/// outbox, a bridge carries the bytes into the inbox, and the inbox's
/// consumer opens them for the handler. Both tables hold ciphertext; both
/// ends see the clear.
#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn the_outbox_and_the_inbox_hold_nothing_but_ciphertext() {
    let sealing = stage("end_to_end").await;
    let sessions = PgSessionPool::new(pool());
    let outbox = Arc::new(
        PgOutbox::new(PgSessionPool::new(pool()))
            .with_tables(
                Identifier::new("dek_stage_outbox").unwrap(),
                Identifier::new("dek_stage_outbox_offsets").unwrap(),
            )
            .with_loops(OutboxLoops {
                poll_interval: Duration::from_millis(20),
                ..OutboxLoops::default()
            }),
    );
    let inbox = Arc::new(
        PgInbox::new(PgSessionPool::new(pool()))
            .with_table(
                Identifier::new("dek_stage_inbox").unwrap(),
                Identifier::new("dek_stage_inbox_seq").unwrap(),
            )
            .with_loops(InboxLoops {
                poll_interval: Duration::from_millis(20),
                ..InboxLoops::default()
            }),
    );
    outbox.teardown().await.unwrap();
    outbox.migrate().await.unwrap();
    inbox.teardown().await.unwrap();
    inbox.migrate().await.unwrap();

    let mut bus = Bus::new();
    bus.register(OUTBOX_SCHEME, outbox.channel()).unwrap();
    bus.register(INBOX_SCHEME, inbox.channel()).unwrap();
    let bus = Arc::new(bus);
    let dispatcher = Bridge::new(Arc::clone(&bus))
        .run(
            "outbox://all",
            "dispatcher",
            Target::Header("destination".into()),
        )
        .unwrap();

    // The consuming end opens what it receives.
    let (received, mut inbound) = mpsc::unbounded_channel();
    let processing = inbox
        .consumer(|message: &Message| Ok(text(message.payload()).to_owned()))
        .through(Arc::new(ByDestination::over(
            Arc::clone(&sealing),
            ["inbox://orders"],
        )))
        .subscribe(move |_tx, payload: String| {
            let received = received.clone();
            async move {
                received.send(payload).ok();
            }
        })
        .unwrap();

    // The producing end seals inside the command's transaction.
    let placed = outbox
        .producer("inbox://orders/order-7", |payload: &String| {
            Message::new(payload.as_bytes())
                .with_header(TENANT_ID, "tenant-1")
                .with_header("stream_type", "Order")
                .with_header("stream_id", "order-7")
                .with_header("stream_position", "1")
                .with_header(MESSAGE_ID, "00000000-0000-4000-8000-000000000007")
        })
        .through(Arc::clone(&sealing) as Arc<dyn Stage>);
    sessions
        .session(async |session| {
            session
                .atomic(async |tx| {
                    placed
                        .publish(&tx, &"order placed in the clear".to_owned())
                        .await
                        .unwrap();
                    Ok::<_, SessionError>(())
                })
                .await
        })
        .await
        .unwrap();

    let delivered = tokio::time::timeout(Duration::from_secs(5), inbound.recv())
        .await
        .expect("delivered in time")
        .unwrap();
    assert_eq!(delivered, "order placed in the clear");

    // Neither table holds the clear; both hold the wrapped key beside it.
    let at_rest: Vec<(Vec<u8>, serde_json::Value)> = sessions
        .session(async |session| {
            let rows = session
                .connection()
                .query(
                    "SELECT payload, metadata FROM dek_stage_outbox \
                     UNION ALL SELECT payload, metadata FROM dek_stage_inbox",
                    &[],
                )
                .await
                .unwrap();
            Ok::<_, SessionError>(rows.iter().map(|row| (row.get(0), row.get(1))).collect())
        })
        .await
        .unwrap();
    assert_eq!(at_rest.len(), 2, "one row in the outbox, one in the inbox");
    for (payload, metadata) in &at_rest {
        assert!(
            !payload.windows(5).any(|w| w == b"clear"),
            "ciphertext at rest"
        );
        assert!(
            metadata.get(DEK).and_then(|v| v.as_str()).is_some(),
            "{metadata}"
        );
        assert_eq!(metadata[DEK_ALGORITHM], "AES-256-GCM");
    }
    dispatcher.cancel().await;
    processing.cancel().await;
}

/// Eight messages of a new tenant sealed at once through the stage, which
/// reaches the KMS outside any transaction: one KEK must come of it, not a
/// unique violation for the losers. The pool is warmed first, or the race
/// is lost to connection setup and the test proves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a live PostgreSQL"]
async fn eight_first_contacts_at_once_through_the_stage_make_one_kek() {
    let sealing = stage("eight_at_once").await;
    let warm = PgSessionPool::new(pool());
    let warming = (0..8).map(|_| {
        warm.session(async |session| {
            session
                .connection()
                .batch_execute("SELECT 1")
                .await
                .unwrap();
            Ok::<_, SessionError>(())
        })
    });
    for outcome in futures::future::join_all(warming).await {
        outcome.unwrap();
    }
    let sealings = (0..8).map(|i| {
        let sealing = Arc::clone(&sealing);
        tokio::spawn(async move {
            let id = format!("00000000-0000-4000-8000-0000000000e{i}");
            sealing
                .outbound(identified("tenant-9", &id, "at once"))
                .await
        })
    });
    let outcomes = futures::future::join_all(sealings).await;
    let failures: Vec<String> = outcomes
        .iter()
        .filter_map(|o| o.as_ref().unwrap().as_ref().err().map(|e| e.to_string()))
        .collect();
    assert!(failures.is_empty(), "{failures:?}");
    let keks: i64 = warm
        .session(async |session| {
            let row = session
                .connection()
                .query_one(
                    "SELECT count(*) FROM kek_stage_eight_at_once WHERE tenant_id = 'tenant-9'",
                    &[],
                )
                .await
                .unwrap();
            Ok::<_, SessionError>(row.get(0))
        })
        .await
        .unwrap();
    assert_eq!(keks, 1);
}

/// The channel both ends are built from: the contract's constant.
const CHANNEL: &str = "policy.lifecycle";

/// A stage over the KMS of `table` under `master`, serving `context`: what
/// the composition root builds per channel, at either end.
async fn stage_of(table: &str, master: &ascetic_ddd_kms::Key, context: &str) -> Arc<PgStage> {
    let kms = kms_in(master, table).with_derivation_context(context);
    let sessions = PgSessionPool::new(pool());
    kms.migrate(&sessions).await.unwrap();
    Arc::new(EnvelopeStage::new(sessions, kms))
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn the_channel_s_other_end_opens_what_was_sealed_for_it_and_no_other_channel_does() {
    let table = "kek_stage_channel";
    let master = Algorithm::Aes256Gcm.generate_key().unwrap();
    kms_in(&master, table)
        .teardown(&PgSessionPool::new(pool()))
        .await
        .unwrap();
    // The producer's stage and the consumer's: two instances, built apart,
    // from one constant.
    let producer = stage_of(table, &master, CHANNEL).await;
    let consumer = stage_of(table, &master, CHANNEL).await;
    let sealed = producer
        .outbound(message("tenant-1", "a policy was created"))
        .await
        .unwrap();
    assert_eq!(
        consumer.inbound(sealed.clone()).await.unwrap().payload(),
        b"a policy was created"
    );
    // Another channel's consumer, over the same key, is refused for good:
    // the DEK was drawn for the channel, and unwraps there and nowhere else.
    let other = stage_of(table, &master, "integration.command").await;
    let error = other.inbound(sealed).await.unwrap_err();
    assert!(error.is::<Permanent>(), "{error}");
}

/// The sealing of the channels, as a composition root builds it: the KMS
/// of `table` under `master`, an instance per channel serving the channel
/// as its context, making no key; as `Sealing::over` builds it, but
/// [`patient`].
fn sealing_of(table: &str, master: &ascetic_ddd_kms::Key, channels: &[&str]) -> Sealing {
    let master = master.clone();
    let table = Identifier::new(table).unwrap();
    let parameters = SealingParameters::default();
    Sealing::over_paced(
        Arc::new(PgSessionPool::new(pool())),
        channels.iter().copied(),
        SealingOptions::fitted(parameters)
            .paced(patient(parameters.reuse))
            .opened(Opening::fitted(parameters.cache, KEYS)),
        |_| Arc::new(()),
        move |channel| {
            PgKeyManagementService::new(master.clone())
                .with_table(table.clone())
                .with_derivation_context(channel)
                .managed_keys()
        },
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn the_sealing_of_the_channels_is_built_up_front_and_answers_for_those_alone() {
    use ascetic_ddd_kms::{KekOptions, KeyCustody as _};
    let table = "kek_stage_sealing";
    let master = Algorithm::Aes256Gcm.generate_key().unwrap();
    let custody = kms_in(&master, table);
    fresh(&custody).await;
    PgSessionPool::new(pool())
        .session(async |session| {
            session
                .atomic(async |tx| {
                    custody
                        .create_kek(&tx, "tenant-1", &KekOptions::default())
                        .await
                })
                .await
        })
        .await
        .unwrap();
    // The producer's sealing and the consumer's, built apart from one list.
    let channels = ["policy.lifecycle", "integration.command"];
    let producer = sealing_of(table, &master, &channels);
    let consumer = sealing_of(table, &master, &channels);
    assert_eq!(producer.channels().count(), 2);
    assert!(
        producer.of("policy.lifecycl").is_none(),
        "a typo is no channel"
    );
    let sealed = producer
        .of("policy.lifecycle")
        .unwrap()
        .outbound(message("tenant-1", "a policy was created"))
        .await
        .unwrap();
    assert_eq!(
        consumer
            .of("policy.lifecycle")
            .unwrap()
            .inbound(sealed.clone())
            .await
            .unwrap()
            .payload(),
        b"a policy was created"
    );
    // The other channel's stage, over the same key, is refused for good.
    let error = consumer
        .of("integration.command")
        .unwrap()
        .inbound(sealed)
        .await
        .unwrap_err();
    assert!(error.is::<Permanent>(), "{error}");
}

/// A key for `tenant-1` in a table of its own, by custody, for the tests
/// of the stage chosen by destination.
async fn tenant_with_a_key(table: &str) -> ascetic_ddd_kms::Key {
    use ascetic_ddd_kms::{KekOptions, KeyCustody as _};
    let master = Algorithm::Aes256Gcm.generate_key().unwrap();
    let custody = kms_in(&master, table);
    fresh(&custody).await;
    PgSessionPool::new(pool())
        .session(async |session| {
            session
                .atomic(async |tx| {
                    custody
                        .create_kek(&tx, "tenant-1", &KekOptions::default())
                        .await
                })
                .await
        })
        .await
        .unwrap();
    master
}

/// A row of an inbox that receives several channels: sealed at the
/// producer's end under its channel, bridged under the intake's name for
/// that channel, key and all.
fn row_of(sealed: Message, destination: &str) -> Message {
    sealed.with_header("destination", destination)
}

/// One inbox receives two channels; one stage, chosen by the row's
/// destination, opens each row with the stage of the channel it was sealed
/// under — and the key after the destination is left aside.
#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn one_stage_opens_the_rows_of_two_channels_by_their_destination() {
    let table = "kek_stage_by_destination";
    let master = tenant_with_a_key(table).await;
    let channels = ["device.lifecycle", "inbox://policy-commands"];
    let producers = sealing_of(table, &master, &channels);
    let consumer = sealing_of(table, &master, &channels)
        .by_destination([
            ("inbox://device.lifecycle", "device.lifecycle"),
            ("inbox://policy-commands", "inbox://policy-commands"),
        ])
        .unwrap();
    let mut destinations: Vec<&str> = consumer.destinations().collect();
    destinations.sort_unstable();
    assert_eq!(
        destinations,
        ["inbox://device.lifecycle", "inbox://policy-commands"]
    );

    let managed = producers
        .of("device.lifecycle")
        .unwrap()
        .outbound(identified(
            "tenant-1",
            "00000000-0000-4000-8000-000000000011",
            "device managed",
        ))
        .await
        .unwrap();
    let resolve = producers
        .of("inbox://policy-commands")
        .unwrap()
        .outbound(identified(
            "tenant-1",
            "00000000-0000-4000-8000-000000000012",
            "resolve bundle",
        ))
        .await
        .unwrap();

    let opened = consumer
        .inbound(row_of(managed, "inbox://device.lifecycle/tenant-1"))
        .await
        .unwrap();
    assert_eq!(text(opened.payload()), "device managed");
    let opened = consumer
        .inbound(row_of(resolve, "inbox://policy-commands/tenant-1"))
        .await
        .unwrap();
    assert_eq!(text(opened.payload()), "resolve bundle");
}

/// A row sealed under one channel but named for another's destination is
/// opened with the other's stage and does not open: the binding is the
/// channel's, and the verdict is for good.
#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn a_row_under_another_channel_s_destination_does_not_open() {
    let table = "kek_stage_by_destination_other";
    let master = tenant_with_a_key(table).await;
    let channels = ["device.lifecycle", "inbox://policy-commands"];
    let producers = sealing_of(table, &master, &channels);
    let consumer = sealing_of(table, &master, &channels)
        .by_destination([
            ("inbox://device.lifecycle", "device.lifecycle"),
            ("inbox://policy-commands", "inbox://policy-commands"),
        ])
        .unwrap();
    let managed = producers
        .of("device.lifecycle")
        .unwrap()
        .outbound(identified(
            "tenant-1",
            "00000000-0000-4000-8000-000000000013",
            "device managed",
        ))
        .await
        .unwrap();

    let error = consumer
        .inbound(row_of(managed, "inbox://policy-commands/tenant-1"))
        .await
        .unwrap_err();
    assert!(
        error.downcast_ref::<Permanent>().is_some(),
        "another channel's stage refuses for good: {error}"
    );
}

/// A row whose destination the stage was not built for, or without one, is
/// refused for good before any stage, and so before any KMS, is asked.
#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn a_destination_outside_the_map_is_refused_for_good() {
    let table = "kek_stage_by_destination_outside";
    let master = tenant_with_a_key(table).await;
    let sealing = sealing_of(table, &master, &["device.lifecycle"]);
    let consumer = sealing
        .by_destination([("inbox://device.lifecycle", "device.lifecycle")])
        .unwrap();
    let sealed = sealing
        .of("device.lifecycle")
        .unwrap()
        .outbound(identified(
            "tenant-1",
            "00000000-0000-4000-8000-000000000014",
            "device managed",
        ))
        .await
        .unwrap();

    let error = consumer
        .inbound(row_of(
            sealed.clone(),
            "inbox://telemetry.semantic/tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(error.downcast_ref::<Permanent>().is_some(), "{error}");
    assert!(
        error.to_string().contains("no stage for the destination"),
        "{error}"
    );
    let error = consumer.inbound(sealed).await.unwrap_err();
    assert!(error.downcast_ref::<Permanent>().is_some(), "{error}");
    assert!(
        error.to_string().contains("no `destination` header"),
        "{error}"
    );
}

/// A map naming a channel the sealing was not built for is refused at
/// construction, before any row arrives.
#[tokio::test]
#[ignore = "needs a live PostgreSQL"]
async fn a_map_naming_a_channel_the_sealing_lacks_is_refused_up_front() {
    let table = "kek_stage_by_destination_lacking";
    let master = tenant_with_a_key(table).await;
    let sealing = sealing_of(table, &master, &["device.lifecycle"]);
    let error = sealing
        .by_destination([("inbox://telemetry.semantic", "telemetry.semantic")])
        .expect_err("refused");
    assert_eq!(
        error,
        Unroutable::Unsealed(UnsealedChannel {
            destination: "inbox://telemetry.semantic".to_owned(),
            channel: "telemetry.semantic".to_owned(),
        })
    );
}
