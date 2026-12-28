use super::*;
use crate::control::wire::Targets;
use fube_ra_store::Store;

/// The exact RA that completed the reserved stateless inventory exchange.
/// An activation cannot be attached to an incomplete or cancelled bootstrap.
pub struct StatelessStartup {
    executor: ra::Executor,
    admission: ra::Admission,
}

impl StatelessStartup {
    pub async fn bootstrap(
        targets: &mut Targets,
        binding: ra::RestartBinding,
        path: &Path,
        session: u128,
        description: NodeDescription,
        mut settings: ra::Settings,
        until: tokio::time::Instant,
    ) -> std::result::Result<(Self, Store), String> {
        Node::limit_settings(&mut settings, h::local::Profile::Stateless);
        let (store, mut executor) = binding
            .claim_stateless(path, session, settings)
            .await
            .map_err(|error| format!("{error:?}"))?;
        let (ack, _) = targets
            .bootstrap_ra(
                &binding.fm.source,
                &mut executor,
                description.clone(),
                until,
            )
            .await?;
        ack.validate_fresh_activated(&description.version)
            .map_err(|error| format!("{error:?}"))?;
        if executor.replica_upload_status() != ra::ReplicaUploadStatus::Complete {
            return Err("stateless inventory not reconciled".into());
        }
        Ok((
            Self {
                executor,
                admission: binding.initial_admission(),
            },
            store,
        ))
    }

    pub fn into_node(self, activation: Activation) -> Result<Node> {
        if activation.profile() != h::local::Profile::Stateless || activation.identity().is_some() {
            return Err(Error::Unsupported);
        }
        let authority = Arc::new(self.admission.fm_source.clone());
        Node::from_executor(activation, self.executor, self.admission, authority)
    }
}
