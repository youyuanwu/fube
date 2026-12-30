use super::*;
use crate::control::wire::Targets;
use fube_ra_store::Store;

/// The exact RA that completed the reserved volatile inventory exchange.
/// An activation cannot be attached to an incomplete or cancelled bootstrap.
pub struct VolatileStartup {
    executor: ra::Executor,
    admission: ra::Admission,
    profile: h::local::Profile,
}

impl VolatileStartup {
    pub async fn bootstrap(
        targets: &mut Targets,
        binding: ra::RestartBinding,
        path: &Path,
        session: u128,
        description: NodeDescription,
        settings: ra::Settings,
        until: tokio::time::Instant,
    ) -> std::result::Result<(Self, Store), String> {
        Self::bootstrap_volatile(
            targets,
            binding,
            path,
            ra::RestartSession::stateless(session),
            description,
            settings,
            until,
        )
        .await
    }

    pub async fn bootstrap_volatile(
        targets: &mut Targets,
        binding: ra::RestartBinding,
        path: &Path,
        session: ra::RestartSession,
        description: NodeDescription,
        mut settings: ra::Settings,
        until: tokio::time::Instant,
    ) -> std::result::Result<(Self, Store), String> {
        let profile = match session.profile {
            ra::RestartProfile::Stateless => h::local::Profile::Stateless,
            ra::RestartProfile::VolatileSingleton => h::local::Profile::VolatileStatefulFmPrimary,
            ra::RestartProfile::VolatileSecondary(_) => {
                h::local::Profile::VolatileStatefulExternalFm {
                    target: 3,
                    minimum: 2,
                }
            }
        };
        Node::limit_settings(&mut settings, profile);
        let (store, mut executor) = binding
            .claim_volatile(path, session, settings)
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
            return Err("volatile inventory not reconciled".into());
        }
        Ok((
            Self {
                executor,
                admission: binding.initial_admission(),
                profile,
            },
            store,
        ))
    }

    pub fn into_node(self, activation: Activation) -> Result<Node> {
        if activation.profile() != self.profile || activation.identity().is_some() {
            return Err(Error::Unsupported);
        }
        let authority = Arc::new(self.admission.fm_source.clone());
        Node::from_executor(activation, self.executor, self.admission, authority)
    }
}
