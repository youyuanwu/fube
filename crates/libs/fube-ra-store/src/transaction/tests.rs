use super::*;
use crate::{sqlite_tests::Directory, ErrorKind, Identity, Lifecycle, Record, RecordId, Settings};
use std::{
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

#[derive(Clone, Copy)]
enum Provider {
    Memory,
    Sqlite,
}

const BOTH: [Provider; 2] = [Provider::Memory, Provider::Sqlite];

fn identity() -> Identity {
    Identity {
        deployment: "transaction-tests".into(),
        node: "fm".into(),
    }
}

impl Provider {
    async fn open(self, settings: Settings) -> (Store, Option<Directory>) {
        match self {
            Self::Memory => (Store::memory(settings).await.unwrap(), None),
            Self::Sqlite => {
                let directory = Directory::new();
                let store = Store::create_new(directory.db(), identity(), settings)
                    .await
                    .unwrap();
                (store, Some(directory))
            }
        }
    }
}

fn record(kind: &str, id: &str, value: &[u8]) -> Record {
    Record {
        key: RecordId::new(kind, id),
        value: value.to_vec(),
    }
}

async fn put(store: &Store, id: &str, value: &[u8]) -> CommitInfo {
    let mut transaction = store.create_transaction().await.unwrap();
    transaction.insert(record("test", id, value)).await.unwrap();
    transaction.commit().unwrap().wait().await.unwrap()
}

async fn rows(store: &Store) -> Vec<VersionedRecord> {
    let mut transaction = store.create_transaction().await.unwrap();
    let result = transaction
        .enumerate("test".into(), String::new())
        .await
        .unwrap();
    transaction.rollback().await.unwrap();
    result
}

#[tokio::test]
async fn shared_snapshots_staged_crud_ordering_and_atomic_revisions() {
    for provider in BOTH {
        let (store, _directory) = provider.open(Settings::default()).await;
        let mut old = store.create_transaction().await.unwrap();
        let mut transaction = store.create_transaction().await.unwrap();
        transaction
            .insert(record("test", "b", b"before"))
            .await
            .unwrap();
        transaction
            .insert(record("test", "a", b"one"))
            .await
            .unwrap();
        transaction
            .insert(record("other", "a", b"other"))
            .await
            .unwrap();
        let staged = transaction
            .read_exact(RecordId::new("test", "b"))
            .await
            .unwrap();
        assert_eq!(staged.sequence, None);
        transaction
            .update(record("test", "b", b"two"), VersionCheck::Any)
            .await
            .unwrap();
        assert!(rows(&store).await.is_empty());
        let sequence = transaction
            .commit()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .sequence
            .unwrap();
        assert!(old
            .enumerate("test".into(), String::new())
            .await
            .unwrap()
            .is_empty());
        assert_eq!(old.commit().unwrap().wait().await.unwrap().sequence, None);
        let committed = rows(&store).await;
        assert_eq!(
            committed
                .iter()
                .map(|r| r.record.key.id.as_str())
                .collect::<Vec<_>>(),
            ["a", "b"]
        );
        assert!(committed.iter().all(|r| r.sequence == Some(sequence)));
        assert_eq!(committed[1].record.value, b"two");
        let mut transaction = store.create_transaction().await.unwrap();
        assert_eq!(
            transaction
                .enumerate("test".into(), "b".into())
                .await
                .unwrap(),
            committed[1..]
        );
        transaction
            .delete(RecordId::new("test", "a"), VersionCheck::Exact(sequence))
            .await
            .unwrap();
        assert_eq!(
            transaction
                .read_exact(RecordId::new("test", "a"))
                .await
                .unwrap_err()
                .kind,
            ErrorKind::NotFound
        );
        transaction
            .insert(record("test", "a", b"replacement"))
            .await
            .unwrap();
        transaction.commit().unwrap().wait().await.unwrap();
        assert_eq!(rows(&store).await[0].record.value, b"replacement");
        assert!(store.close().await.unwrap().is_clean());
    }
}

#[tokio::test]
async fn shared_disjoint_writers_commit_but_overlapping_and_aba_writers_conflict() {
    for provider in BOTH {
        let (store, _directory) = provider.open(Settings::default()).await;
        let mut first = store.create_transaction().await.unwrap();
        let mut second = store.create_transaction().await.unwrap();
        first.insert(record("test", "a", b"one")).await.unwrap();
        second.insert(record("test", "b", b"two")).await.unwrap();
        let a = first
            .commit()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .sequence
            .unwrap();
        let b = second
            .commit()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .sequence
            .unwrap();
        assert!(b > a);
        let mut first = store.create_transaction().await.unwrap();
        let mut second = store.create_transaction().await.unwrap();
        first
            .update(record("test", "a", b"winner"), VersionCheck::Exact(a))
            .await
            .unwrap();
        second
            .update(record("test", "a", b"loser"), VersionCheck::Any)
            .await
            .unwrap();
        first.commit().unwrap().wait().await.unwrap();
        assert_eq!(
            second.commit().unwrap().wait().await.unwrap_err().kind,
            ErrorKind::Conflict
        );
        let mut before_aba = store.create_transaction().await.unwrap();
        assert_eq!(
            before_aba
                .read_exact(RecordId::new("test", "aba"))
                .await
                .unwrap_err()
                .kind,
            ErrorKind::NotFound
        );
        put(&store, "aba", b"temporary").await;
        let mut delete = store.create_transaction().await.unwrap();
        delete
            .delete(RecordId::new("test", "aba"), VersionCheck::Any)
            .await
            .unwrap();
        delete.commit().unwrap().wait().await.unwrap();
        before_aba
            .insert(record("test", "aba", b"stale"))
            .await
            .unwrap();
        assert_eq!(
            before_aba.commit().unwrap().wait().await.unwrap_err().kind,
            ErrorKind::Conflict
        );
        assert_eq!(rows(&store).await[0].record.value, b"winner");
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn shared_mutation_errors_are_rollback_only_and_drop_never_commits() {
    for provider in BOTH {
        let (store, _directory) = provider.open(Settings::default()).await;
        let sequence = put(&store, "a", b"original").await.sequence.unwrap();
        for error in [
            ErrorKind::Conflict,
            ErrorKind::NotFound,
            ErrorKind::InvalidInput,
        ] {
            let mut transaction = store.create_transaction().await.unwrap();
            transaction
                .insert(record("test", "staged", b"private"))
                .await
                .unwrap();
            let result = match error {
                ErrorKind::Conflict => {
                    transaction
                        .update(
                            record("test", "a", b"wrong"),
                            VersionCheck::Exact(SequenceNumber::new(sequence.get() + 1).unwrap()),
                        )
                        .await
                }
                ErrorKind::NotFound => {
                    transaction
                        .delete(RecordId::new("test", "missing"), VersionCheck::Any)
                        .await
                }
                _ => transaction.insert(record("", "bad", b"bad")).await,
            };
            assert_eq!(result.unwrap_err().kind, error);
            assert_eq!(transaction.commit().err().unwrap().kind, error);
        }
        let mut abandoned = store.create_transaction().await.unwrap();
        abandoned
            .insert(record("test", "abandoned", b"private"))
            .await
            .unwrap();
        drop(abandoned);
        assert_eq!(rows(&store).await.len(), 1);
        assert_eq!(store.stats().outstanding, 0);
        assert!(store.close().await.unwrap().is_clean());
    }
}

#[tokio::test]
async fn shared_accepted_commit_survives_observer_loss_and_close_drains() {
    for provider in BOTH {
        let (store, _directory) = provider.open(Settings::default()).await;
        let mut transaction = store.create_transaction().await.unwrap();
        transaction
            .insert(record("test", "a", b"one"))
            .await
            .unwrap();
        let (entered, release) = store.shared().hooks.pause();
        let commit = transaction.commit().unwrap();
        entered.await.unwrap();
        assert_eq!(store.stats().outstanding, 1);
        assert!(store.stats().queued_bytes > 0);
        assert!(rows(&store).await.is_empty());
        drop(commit);
        let mut closing = Box::pin(store.close());
        tokio::select! {
            _ = &mut closing => panic!("close must retain the accepted commit"),
            _ = tokio::task::yield_now() => {}
        }
        drop(closing);
        assert_eq!(
            store.create_transaction().await.err().unwrap().kind,
            ErrorKind::Closed
        );
        release.send(()).unwrap();
        let report = store.close().await.unwrap();
        assert!(report.is_clean());
        assert_eq!(report.accepted, 1);
        assert_eq!(report.succeeded, 1);
        assert_eq!(store.stats().outstanding, 0);
    }
}

#[tokio::test]
async fn shared_commit_timeout_fences_until_same_owned_work_resolves() {
    for provider in BOTH {
        let (store, _directory) = provider
            .open(Settings {
                operation_timeout: Duration::from_millis(100),
                close_timeout: Duration::from_millis(20),
                ..Settings::default()
            })
            .await;
        let mut transaction = store.create_transaction().await.unwrap();
        transaction
            .insert(record("test", "a", b"late"))
            .await
            .unwrap();
        let (entered, release) = store.shared().hooks.pause();
        let commit = transaction.commit().unwrap();
        entered.await.unwrap();
        assert_eq!(commit.wait().await.unwrap_err().kind, ErrorKind::Unknown);
        assert!(matches!(commit.status(), CommitStatus::Unknown(_)));
        assert_eq!(store.stats().lifecycle, Lifecycle::Fenced);
        assert_eq!(
            store.create_transaction().await.err().unwrap().kind,
            ErrorKind::Fenced
        );
        assert_eq!(store.close().await.unwrap_err().kind, ErrorKind::Unknown);
        release.send(()).unwrap();
        assert!(commit
            .resolve(Duration::from_secs(3))
            .await
            .unwrap()
            .sequence
            .is_some());
        assert!(!store.close().await.unwrap().is_clean());
    }
}

#[tokio::test]
async fn shared_failed_atomic_commit_never_publishes_any_rows() {
    for provider in BOTH {
        let (store, _directory) = provider.open(Settings::default()).await;
        put(&store, "a", b"original").await;
        let mut transaction = store.create_transaction().await.unwrap();
        transaction
            .update(record("test", "a", b"changed"), VersionCheck::Any)
            .await
            .unwrap();
        transaction
            .insert(record("test", "b", b"new"))
            .await
            .unwrap();
        store.shared().hooks.fail.store(true, Ordering::SeqCst);
        assert_eq!(
            transaction.commit().unwrap().wait().await.unwrap_err().kind,
            ErrorKind::Io
        );
        let current = rows(&store).await;
        assert_eq!(current.len(), 1);
        assert_eq!(current[0].record.value, b"original");
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn shared_capacity_expiry_enumeration_and_close_retire_transactions() {
    for provider in BOTH {
        let (store, _directory) = provider
            .open(Settings {
                max_outstanding: 1,
                operation_timeout: Duration::from_millis(100),
                ..Settings::default()
            })
            .await;
        let mut held = store.create_transaction().await.unwrap();
        assert_eq!(
            store.create_transaction().await.err().unwrap().kind,
            ErrorKind::Capacity
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            held.read_exact(RecordId::new("test", "a"))
                .await
                .unwrap_err()
                .kind,
            ErrorKind::NotExecuted
        );
        let mut held = store.create_transaction().await.unwrap();
        assert!(store.close().await.unwrap().is_clean());
        assert_eq!(
            held.insert(record("test", "a", b"closed"))
                .await
                .unwrap_err()
                .kind,
            ErrorKind::Closed
        );
        held.rollback().await.unwrap();
        let (store, _directory) = provider
            .open(Settings {
                max_records: 2,
                max_snapshot_bytes: 140,
                ..Settings::default()
            })
            .await;
        put(&store, "a", b"one").await;
        put(&store, "b", b"two").await;
        let mut transaction = store.create_transaction().await.unwrap();
        assert_eq!(
            transaction
                .enumerate("test".into(), String::new())
                .await
                .unwrap_err()
                .kind,
            ErrorKind::Capacity
        );
        transaction.rollback().await.unwrap();
        let mut transaction = store.create_transaction().await.unwrap();
        assert_eq!(
            transaction
                .insert(record("test", "c", b"three"))
                .await
                .unwrap_err()
                .kind,
            ErrorKind::Capacity
        );
        transaction.rollback().await.unwrap();
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn sqlite_reopen_preserves_deleted_revision_and_rejects_foreign_ownership() {
    let directory = Directory::new();
    let store = Store::create_new(directory.db(), identity(), Settings::default())
        .await
        .unwrap();
    let first = put(&store, "a", b"persisted").await.sequence.unwrap();
    assert_eq!(
        Store::open_existing(directory.db(), identity(), Settings::default())
            .await
            .err()
            .unwrap()
            .kind,
        ErrorKind::Busy
    );
    store.close().await.unwrap();
    let store = Store::open_existing(directory.db(), identity(), Settings::default())
        .await
        .unwrap();
    assert_eq!(rows(&store).await[0].sequence, Some(first));
    let mut transaction = store.create_transaction().await.unwrap();
    transaction
        .delete(RecordId::new("test", "a"), VersionCheck::Any)
        .await
        .unwrap();
    let deleted = transaction
        .commit()
        .unwrap()
        .wait()
        .await
        .unwrap()
        .sequence
        .unwrap();
    store.close().await.unwrap();
    let store = Store::open_existing(directory.db(), identity(), Settings::default())
        .await
        .unwrap();
    assert!(rows(&store).await.is_empty());
    assert!(put(&store, "a", b"new").await.sequence.unwrap() > deleted);
    store.close().await.unwrap();
    let mut foreign = identity();
    foreign.node = "another-fm".into();
    assert_eq!(
        Store::open_existing(directory.db(), foreign, Settings::default())
            .await
            .err()
            .unwrap()
            .kind,
        ErrorKind::Incompatible
    );
    let store = Store::open_existing(directory.db(), identity(), Settings::default())
        .await
        .unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_native_commit_veto_preserves_rows_and_metadata() {
    let directory = Directory::new();
    let store = Store::create_new(directory.db(), identity(), Settings::default())
        .await
        .unwrap();
    let first = put(&store, "a", b"original").await.sequence.unwrap();
    let mut transaction = store.create_transaction().await.unwrap();
    transaction
        .update(record("test", "a", b"vetoed"), VersionCheck::Any)
        .await
        .unwrap();
    transaction
        .insert(record("test", "b", b"also vetoed"))
        .await
        .unwrap();
    store
        .shared()
        .hooks
        .commit_veto
        .store(true, Ordering::SeqCst);
    assert!(transaction.commit().unwrap().wait().await.is_err());
    assert_eq!(rows(&store).await[0].sequence, Some(first));
    assert_eq!(
        put(&store, "b", b"next").await.sequence.unwrap().get(),
        first.get() + 1
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn shared_byte_limits_and_deletion_history_reclaim_without_losing_aba_fencing() {
    for provider in BOTH {
        let (store, _directory) = provider
            .open(Settings {
                max_queued_bytes: 700,
                ..Settings::default()
            })
            .await;
        let mut transaction = store.create_transaction().await.unwrap();
        assert_eq!(
            store.create_transaction().await.err().unwrap().kind,
            ErrorKind::Capacity
        );
        assert_eq!(
            transaction
                .insert(record("test", "large", &[0; 256]))
                .await
                .unwrap_err()
                .kind,
            ErrorKind::Capacity
        );
        transaction.rollback().await.unwrap();
        assert_eq!(store.stats().queued_bytes, 0);
        store.close().await.unwrap();
        let (store, _directory) = provider
            .open(Settings {
                max_records: 1,
                ..Settings::default()
            })
            .await;
        put(&store, "a", b"one").await;
        let mut old = store.create_transaction().await.unwrap();
        let mut deletion = store.create_transaction().await.unwrap();
        deletion
            .delete(RecordId::new("test", "a"), VersionCheck::Any)
            .await
            .unwrap();
        deletion.commit().unwrap().wait().await.unwrap();
        let mut transaction = store.create_transaction().await.unwrap();
        transaction
            .insert(record("test", "b", b"two"))
            .await
            .unwrap();
        assert_eq!(
            transaction.commit().unwrap().wait().await.unwrap_err().kind,
            ErrorKind::Capacity
        );
        assert_eq!(
            old.read_exact(RecordId::new("test", "a"))
                .await
                .unwrap()
                .record
                .value,
            b"one"
        );
        old.rollback().await.unwrap();
        put(&store, "b", b"two").await;
        assert_eq!(rows(&store).await[0].record.key.id, "b");
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn shared_abandoned_and_concurrent_close_keep_owned_cleanup() {
    for provider in BOTH {
        let (store, directory) = provider
            .open(Settings {
                close_timeout: Duration::from_millis(20),
                ..Settings::default()
            })
            .await;
        let (entered, release) = store.shared().hooks.pause_cleanup();
        let mut closing = Box::pin(store.close());
        tokio::select! {
            _ = &mut closing => panic!("cleanup must remain held"),
            result = entered => result.unwrap(),
        }
        drop(closing);
        let clone = store.clone();
        let (first, second) = tokio::join!(store.close(), clone.close());
        assert_eq!(first.unwrap_err().kind, ErrorKind::Unknown);
        assert_eq!(second.unwrap_err().kind, ErrorKind::Unknown);
        if let Some(directory) = &directory {
            assert_eq!(
                Store::open_existing(directory.db(), identity(), Settings::default())
                    .await
                    .err()
                    .unwrap()
                    .kind,
                ErrorKind::Busy
            );
        }
        release.send(()).unwrap();
        assert!(store.close().await.unwrap().is_clean());
    }
}

#[tokio::test]
async fn sqlite_cancelled_or_expired_bootstrap_retains_path_until_cleanup() {
    for timeout in [false, true] {
        let directory = Directory::new();
        let hooks = Arc::new(crate::tests::Hooks::default());
        let (entered, reached) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        *crate::supervisor::lock(&hooks.bootstrap) = Some(crate::tests::Gate {
            entered,
            release: released,
        });
        let mut opening = Box::pin(Store::start(
            Some(local::DiskConfig {
                path: directory.db(),
                identity: identity(),
                create: true,
            }),
            Settings {
                bootstrap_timeout: Duration::from_millis(40),
                ..Settings::default()
            },
            hooks,
        ));
        tokio::select! {
            _ = &mut opening => panic!("bootstrap must remain owned"),
            result = reached => result.unwrap(),
        }
        if timeout {
            assert_eq!(opening.await.err().unwrap().kind, ErrorKind::Unknown);
        } else {
            drop(opening);
        }
        assert_eq!(
            Store::open_existing(directory.db(), identity(), Settings::default())
                .await
                .err()
                .unwrap()
                .kind,
            ErrorKind::Busy
        );
        release.send(()).unwrap();
        let reopened = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                match Store::open_existing(directory.db(), identity(), Settings::default()).await {
                    Ok(store) => break store,
                    Err(error) if error.kind == ErrorKind::Busy => {
                        tokio::time::sleep(Duration::from_millis(5)).await
                    }
                    Err(error) => panic!("unexpected reopen error: {error}"),
                }
            }
        })
        .await
        .unwrap();
        assert!(reopened.close().await.unwrap().is_clean());
    }
}

#[tokio::test]
async fn sqlite_transaction_format_is_separate_from_ra_records_and_lowered_limits_reject() {
    let directory = Directory::new();
    let ra = crate::Store::create_new(directory.db(), identity(), Settings::default())
        .await
        .unwrap();
    ra.close().await.unwrap();
    assert_eq!(
        Store::open_existing(directory.db(), identity(), Settings::default())
            .await
            .err()
            .unwrap()
            .kind,
        ErrorKind::Incompatible
    );
    let directory = Directory::new();
    let store = Store::create_new(directory.db(), identity(), Settings::default())
        .await
        .unwrap();
    put(&store, "a", b"data").await;
    store.close().await.unwrap();
    assert_eq!(
        crate::Store::open_existing(directory.db(), identity(), Settings::default())
            .await
            .err()
            .unwrap()
            .kind,
        ErrorKind::Incompatible
    );
    assert_eq!(
        Store::create_new(directory.db(), identity(), Settings::default())
            .await
            .err()
            .unwrap()
            .kind,
        ErrorKind::Conflict
    );
    assert_eq!(
        Store::open_existing(
            directory.db(),
            identity(),
            Settings {
                max_value_bytes: 1,
                ..Settings::default()
            }
        )
        .await
        .err()
        .unwrap()
        .kind,
        ErrorKind::Capacity
    );
    let store = Store::open_existing(directory.db(), identity(), Settings::default())
        .await
        .unwrap();
    assert_eq!(rows(&store).await[0].record.value, b"data");
    store.close().await.unwrap();
}

async fn eventually_open(directory: &Directory) -> Store {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match Store::open_existing(directory.db(), identity(), Settings::default()).await {
                Ok(store) => break store,
                Err(error) if error.kind == ErrorKind::Busy => {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(error) => panic!("unexpected reopen error: {error}"),
            }
        }
    })
    .await
    .unwrap()
}

#[test]
fn shared_accepted_commits_survive_caller_runtime_destruction() {
    for provider in BOTH {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (store, directory, commit, release) = runtime.block_on(async {
            let (store, directory) = provider.open(Settings::default()).await;
            let mut transaction = store.create_transaction().await.unwrap();
            transaction
                .insert(record("test", "a", b"runtime independent"))
                .await
                .unwrap();
            let (entered, release) = store.shared().hooks.pause();
            let commit = transaction.commit().unwrap();
            entered.await.unwrap();
            (store, directory, commit, release)
        });
        drop(runtime);
        release.send(()).unwrap();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                commit.wait().await.unwrap();
                assert!(store.close().await.unwrap().is_clean());
                if let Some(directory) = &directory {
                    let reopened = eventually_open(directory).await;
                    assert_eq!(
                        rows(&reopened).await[0].record.value,
                        b"runtime independent"
                    );
                    reopened.close().await.unwrap();
                }
            });
    }
}

#[tokio::test]
async fn sqlite_abandoning_all_observers_still_commits_and_closes() {
    let (store, directory) = Provider::Sqlite.open(Settings::default()).await;
    let directory = directory.unwrap();
    let mut transaction = store.create_transaction().await.unwrap();
    transaction
        .insert(record("test", "a", b"no observers"))
        .await
        .unwrap();
    let (entered, release) = store.shared().hooks.pause();
    let commit = transaction.commit().unwrap();
    entered.await.unwrap();
    drop(commit);
    drop(store);
    assert_eq!(
        Store::open_existing(directory.db(), identity(), Settings::default())
            .await
            .err()
            .unwrap()
            .kind,
        ErrorKind::Busy
    );
    release.send(()).unwrap();
    let reopened = eventually_open(&directory).await;
    assert_eq!(rows(&reopened).await[0].record.value, b"no observers");
    reopened.close().await.unwrap();
}

#[test]
fn sqlite_uncertain_commit_child() {
    let Some(path) = std::env::var_os("FUBE_TRANSACTION_QUARANTINE_DB") else {
        return;
    };
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let store = Store::create_new(&path, identity(), Settings::default())
                .await
                .unwrap();
            let mut transaction = store.create_transaction().await.unwrap();
            transaction
                .insert(record("test", "a", b"committed before loss"))
                .await
                .unwrap();
            let close_failure = std::env::var("FUBE_TRANSACTION_FAILURE_MODE").unwrap() == "close";
            if close_failure {
                store
                    .shared()
                    .hooks
                    .fail_close
                    .store(true, Ordering::SeqCst);
            } else {
                store
                    .shared()
                    .hooks
                    .panic_after_commit
                    .store(true, Ordering::SeqCst);
            }
            let commit = transaction.commit().unwrap();
            if close_failure {
                commit.wait().await.unwrap();
            } else {
                assert_eq!(commit.wait().await.unwrap_err().kind, ErrorKind::Unknown);
            }
            assert_eq!(store.close().await.unwrap_err().kind, ErrorKind::Unknown);
            assert_eq!(store.stats().outstanding, usize::from(!close_failure));
            assert_eq!(
                Store::open_existing(&path, identity(), Settings::default())
                    .await
                    .err()
                    .unwrap()
                    .kind,
                ErrorKind::Busy
            );
        });
}

#[test]
fn sqlite_uncertain_commit_quarantines_path_until_process_exit() {
    for mode in ["commit", "close"] {
        let directory = Directory::new();
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "transaction::tests::sqlite_uncertain_commit_child",
                "--nocapture",
            ])
            .env("FUBE_TRANSACTION_QUARANTINE_DB", directory.db())
            .env("FUBE_TRANSACTION_FAILURE_MODE", mode)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let store = eventually_open(&directory).await;
                assert_eq!(rows(&store).await[0].record.value, b"committed before loss");
                store.close().await.unwrap();
            });
    }
}
