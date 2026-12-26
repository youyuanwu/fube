use super::*;
use fube_runtime::{
    HealthInformation, HealthReportSendOption, LoadMetric, MoveCost,
    ServicePartitionAccessStatus as Access,
};

pub(super) struct WriteAccess(pub Mutex<Access>);
pub(super) struct AccessPartition {
    pub inner: Arc<dyn IStatefulServicePartition>,
    pub access: Arc<WriteAccess>,
}
impl IStatefulServicePartition for AccessPartition {
    fn get_partition_information(&self) -> Result<ServicePartitionInformation> {
        self.inner.get_partition_information()
    }
    fn get_read_status(&self) -> Result<Access> {
        self.inner.get_read_status()
    }
    fn get_write_status(&self) -> Result<Access> {
        Ok(*self.access.0.lock().unwrap())
    }
    fn report_load(&self, metrics: &[LoadMetric]) -> Result<()> {
        self.inner.report_load(metrics)
    }
    fn report_fault(&self, fault: FaultType) -> Result<()> {
        self.inner.report_fault(fault)
    }
    fn report_move_cost(&self, cost: MoveCost) -> Result<()> {
        self.inner.report_move_cost(cost)
    }
    fn report_partition_health(&self, health: &HealthInformation) -> Result<()> {
        self.inner.report_partition_health(health)
    }
    fn report_replica_health(&self, health: &HealthInformation) -> Result<()> {
        self.inner.report_replica_health(health)
    }
    fn report_partition_health2(
        &self,
        health: &HealthInformation,
        options: Option<&HealthReportSendOption>,
    ) -> Result<()> {
        self.inner.report_partition_health2(health, options)
    }
    fn report_replica_health2(
        &self,
        health: &HealthInformation,
        options: Option<&HealthReportSendOption>,
    ) -> Result<()> {
        self.inner.report_replica_health2(health, options)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_partition_forwards_live_access_and_faults_but_not_lifetime() {
    let id = uuid::Uuid::new_v4();
    let fixture = Fixture::start(id, 1, ReplicaRole::Primary, false).await;
    fixture.configure(vec![]).await;
    let partition = fixture.owner.get_stateful_partition();
    assert!(Arc::ptr_eq(
        &partition,
        &fixture.owner.get_stateful_partition()
    ));
    assert!(matches!(
        partition.get_partition_info().unwrap(),
        ServicePartitionInformation::Singleton(info) if info.id == id
    ));
    assert_eq!(partition.get_read_status().unwrap(), Access::Granted);
    assert_eq!(partition.get_write_status().unwrap(), Access::Granted);
    let reporter = partition.clone();
    fixture
        .native
        .execution()
        .try_reserve()
        .unwrap()
        .run_owned(move || {
            let error = reporter.report_fault(FaultType::Invalid).unwrap_err();
            assert_eq!(error.kind(), fube_runtime::ErrorKind::InvalidArgument);
            reporter.report_fault(FaultType::Transient)
        })
        .await
        .unwrap();

    drop(fixture.host);
    assert!(partition.get_partition_info().is_err());
    assert!(partition.get_read_status().is_err());
    assert!(partition.get_write_status().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_transaction_checks_write_access_at_submission_not_first_cache() {
    for delegating in [false, true] {
        let access = Arc::new(WriteAccess(Mutex::new(Access::Granted)));
        let fixture = Fixture::start_using_access(
            uuid::Uuid::new_v4(),
            1,
            ReplicaRole::Primary,
            delegating,
            Settings::default(),
            Some(access.clone()),
        )
        .await;
        fixture.configure(vec![]).await;
        fixture.add("fabric:/access").await;
        let root = fixture.owner.clone();
        let provider = fixture.provider("fabric:/access");
        for (status, expected) in [
            (Access::NotPrimary, fube_runtime::ErrorKind::NotPrimary),
            (
                Access::ReconfigurationPending,
                fube_runtime::ErrorKind::ReconfigurationPending,
            ),
            (
                Access::NoWriteQuorum,
                fube_runtime::ErrorKind::NoWriteQuorum,
            ),
        ] {
            let tx = root.create_transaction().unwrap();
            let input = tx.clone();
            let access = access.clone();
            let control = fixture.control.clone();
            let partition = root.get_stateful_partition();
            let id = provider.id;
            let error = fixture
                .native
                .execution()
                .try_reserve()
                .unwrap()
                .run_owned(move || {
                    *access.0.lock().unwrap() = status;
                    assert_eq!(partition.get_write_status()?, status);
                    assert_eq!(partition.get_read_status()?, Access::Granted);
                    let before = control.get_current_progress()?;
                    // Registration does not grant permission to submit Begin.
                    input.add_operation(
                        None,
                        None,
                        Some(OperationData::new(vec![vec![1]])?),
                        id,
                        None,
                    )?;
                    assert_eq!(control.get_current_progress()?, before);
                    let error = input
                        .add_operation(
                            None,
                            None,
                            Some(OperationData::new(vec![vec![2]])?),
                            id,
                            None,
                        )
                        .unwrap_err();
                    assert_eq!(control.get_current_progress()?, before);
                    *access.0.lock().unwrap() = Access::Granted;
                    Ok(error)
                })
                .await
                .unwrap();
            if status == Access::NotPrimary {
                // State Manager rejects Begin with FABRIC_E_NOT_PRIMARY before V1.
                assert_eq!(error.native_result_code() as u32, 0x80071bc6);
            } else {
                assert_eq!(error.kind(), expected);
            }
            tx.commit().await.unwrap();
            tx.dispose().unwrap();
        }
    }
}
