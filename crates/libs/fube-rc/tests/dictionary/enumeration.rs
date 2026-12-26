use super::*;
use fube_rc::{EnumerationMode, StateSerializer};
use std::cmp::Reverse;

const NAMED: &str = "fabric:/rank";
const DEFAULT: &str = "fabric:/rank/child";

struct Keys;
impl StateSerializer<Reverse<i32>> for Keys {
    fn write(&self, key: &Reverse<i32>) -> Result<Vec<u8>> {
        Int32Serializer.write(&key.0)
    }
    fn read(&self, bytes: &[u8]) -> Result<Reverse<i32>> {
        Int32Serializer.read(bytes).map(Reverse)
    }
}

struct Packet(u8, Vec<u8>);
struct Codec(u8);

impl StateSerializer<Packet> for Codec {
    fn write(&self, value: &Packet) -> Result<Vec<u8>> {
        if value.0 != self.0 {
            return Err(Error::InvalidInput("wrong packet serializer"));
        }
        let mut bytes = vec![self.0];
        bytes.extend(&value.1);
        Ok(bytes)
    }

    fn read(&self, bytes: &[u8]) -> Result<Packet> {
        let payload = bytes
            .strip_prefix(&[self.0])
            .ok_or(Error::InvalidInput("wrong packet tag"))?;
        Ok(Packet(self.0, payload.to_vec()))
    }
}

pub(crate) fn register(factory: &mut ReliableStateFactory) -> Result<()> {
    factory.register_dictionary("Rank.v1", Arc::new(Keys), Arc::new(Codec(0)))?;
    assert!(factory.try_add_state_serializer(None, Arc::new(Codec(1))));
    assert!(factory.try_add_state_serializer(Some(NAMED), Arc::new(Codec(2))));
    assert!(!factory.try_add_state_serializer(Some(NAMED), Arc::new(Codec(3))));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cursors_merge_pending_changes_without_following_later_commits() -> Result<()> {
    let (_host, manager, numbers) = primary(Uuid::new_v4()).await?;
    let seed = manager.create_transaction()?;
    for key in [1, 3, 4] {
        numbers
            .add(seed.clone(), key, key * 10, immediate())
            .await?;
    }
    seed.commit().await?;
    seed.dispose()?;

    let reader = manager.create_transaction()?;
    numbers.add(reader.clone(), 2, 20, immediate()).await?;
    numbers.try_remove(reader.clone(), 3, immediate()).await?;
    let mut keys = numbers.create_key_enumerator(reader.clone()).await?;
    let mut visited = Vec::new();
    let mut rows = numbers
        .create_filtered_enumerator(
            reader.clone(),
            |key| {
                visited.push(*key);
                *key < 4
            },
            EnumerationMode::Unordered,
        )
        .await?;
    let writer = manager.create_transaction()?;
    numbers.set(writer.clone(), 1, 11, immediate()).await?;
    numbers.add(writer.clone(), 5, 50, immediate()).await?;
    writer.commit().await?;
    writer.dispose()?;

    let canceled = Cancellation::default();
    canceled.cancel();
    assert_eq!(
        keys.move_next(canceled).await.unwrap_err().kind(),
        ErrorKind::Canceled
    );
    assert!(keys.current().is_err());
    let mut observed = Vec::new();
    while keys.move_next(Cancellation::default()).await? {
        observed.push(*keys.current()?);
    }
    observed.sort();
    assert_eq!(observed, [1, 2, 4]);
    let mut selected = Vec::new();
    while rows.move_next(Cancellation::default()).await? {
        let (key, value) = rows.current()?;
        selected.push((*key, *value));
    }
    selected.sort();
    assert_eq!(selected, [(1, 10), (2, 20)]);
    assert!(rows.current().is_err());
    visited.sort();
    assert_eq!(visited, [1, 2, 4]);
    let mut invalidated = numbers.create_key_enumerator(reader.clone()).await?;
    reader.dispose()?;
    assert!(invalidated
        .move_next(Cancellation::default())
        .await
        .is_err());
    Ok(())
}

async fn verify(manager: &ReliableStateManager) -> Result<()> {
    let tx = manager.create_transaction()?;
    for (name, tag) in [(NAMED, 2), (DEFAULT, 1)] {
        let map = manager
            .try_get_dictionary::<Reverse<i32>, Packet>(name)?
            .unwrap();
        let mut keys = map
            .create_key_enumerator_with_mode(tx.clone(), EnumerationMode::Ordered)
            .await?;
        let mut observed = Vec::new();
        while keys.move_next(Cancellation::default()).await? {
            observed.push(keys.current()?.0);
        }
        assert_eq!(observed, [256, 8, 7, 4, 3, -2]);
        let mut rows = map
            .create_filtered_enumerator(tx.clone(), |key| key.0 % 2 == 0, EnumerationMode::Ordered)
            .await?;
        let mut selected = Vec::new();
        while rows.move_next(Cancellation::default()).await? {
            let (key, value) = rows.current()?;
            assert_eq!(value.0, tag);
            assert!(value.1.iter().all(|&byte| byte == key.0 as u8));
            selected.push(key.0);
        }
        assert_eq!(selected, [256, 8, 4, -2]);
    }
    tx.dispose()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn named_serializers_and_key_order_survive_checkpoint_copy_and_reopen() -> Result<()> {
    let scratch = Scratch::new()?;
    let partition = Uuid::new_v4();
    let work = scratch.folder("source")?;
    {
        let (host, manager) = persisted_primary(partition, &work, 1).await?;
        let registry = work.join(format!("{}_1/StateManager.cpt", partition.simple()));
        let empty = fs::metadata(&registry)?.len();
        let named = manager
            .get_or_add_dictionary::<Reverse<i32>, Packet>(NAMED, Default::default())
            .await?;
        let default = manager
            .get_or_add_dictionary::<Reverse<i32>, Packet>(DEFAULT, Default::default())
            .await?;
        for key in [7, 0, 256, 8, -2, 3] {
            let tx = manager.create_transaction()?;
            named
                .add(
                    tx.clone(),
                    Reverse(key),
                    Packet(2, vec![key as u8; PAYLOAD]),
                    Default::default(),
                )
                .await?;
            default
                .add(
                    tx.clone(),
                    Reverse(key),
                    Packet(1, vec![key as u8]),
                    Default::default(),
                )
                .await?;
            tx.commit().await?;
            tx.dispose()?;
        }
        wait_for_checkpoint(&registry, empty).await;
        let tx = manager.create_transaction()?;
        for (map, tag) in [(&named, 2), (&default, 1)] {
            assert!(map
                .try_remove(tx.clone(), Reverse(0), immediate())
                .await?
                .is_some());
            map.add(tx.clone(), Reverse(4), Packet(tag, vec![4]), immediate())
                .await?;
        }
        tx.commit().await?;
        tx.dispose()?;
        verify(&manager).await?;
        let (secondary, peer, _) =
            join_secondary(partition, &host, &scratch.folder("peer")?).await?;
        verify(peer.manager.get().unwrap()).await?;
        secondary.drop_replica().await?;
    }
    let (host, manager) = persisted_primary(partition, &work, 2).await?;
    verify(&manager).await?;
    host.drop_replica().await
}
