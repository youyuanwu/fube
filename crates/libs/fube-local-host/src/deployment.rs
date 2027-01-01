use crate::{
    manifest::{self, escape, Package},
    require, HostError, Result,
};
use std::{
    fs,
    path::{Path, PathBuf},
};

/// Exclusive run-root reservation. Keep this value even when `materialize` fails;
/// only its root is owned, never the source package or caller's parent.
#[derive(Debug)]
pub struct Deployment {
    pub root: PathBuf,
    pub deployment: PathBuf,
    pub work: PathBuf,
    pub code: PathBuf,
    pub application: PathBuf,
    pub executable: PathBuf,
    pub arguments: Vec<String>,
    pub working_directory: PathBuf,
    pub service_name: String,
}

fn require_outside_source(directory: &Path, package: &Package) -> Result<()> {
    require(
        !directory.starts_with(package.source_code.canonicalize()?),
        "deployment directory must be outside the source code package",
    )
}

/// Kept across physical host replacement. A matching pathname alone is not
/// proof that this is the directory reserved by the original launcher.
pub struct PersistedWork {
    path: PathBuf,
    directory: fs::File,
}

/// An independent descriptor pinned while the original launcher holds the lock.
pub struct WatchedWork(Option<PersistedWork>);

impl WatchedWork {
    pub fn observe(path: &Path, identity: (u64, u64)) -> Result<Self> {
        let work = PersistedWork {
            path: path.to_owned(),
            directory: fs::File::open(path)?,
        };
        work.path()?;
        require(work.identity()? == identity, "foreign persisted work")?;
        match work.directory.try_lock() {
            Err(fs::TryLockError::WouldBlock) => Ok(Self(Some(work))),
            Err(fs::TryLockError::Error(error)) => Err(error.into()),
            Ok(()) => Err(HostError("expected live persisted work owner".into())),
        }
    }

    pub fn claim(&mut self) -> Result<PersistedWork> {
        let work = self
            .0
            .as_ref()
            .ok_or_else(|| HostError("work already claimed".into()))?;
        work.directory.try_lock().map_err(std::io::Error::from)?;
        work.path()?;
        Ok(self.0.take().expect("checked above"))
    }
}

impl PersistedWork {
    pub fn identity(&self) -> Result<(u64, u64)> {
        use std::os::unix::fs::MetadataExt;
        let owned = self.directory.metadata()?;
        Ok((owned.dev(), owned.ino()))
    }

    pub fn path(&self) -> Result<&Path> {
        use std::os::unix::fs::MetadataExt;
        let current = self.path.symlink_metadata()?;
        require(
            current.is_dir() && (current.dev(), current.ino()) == self.identity()?,
            "persisted work directory changed",
        )?;
        Ok(&self.path)
    }
}

impl Deployment {
    pub fn reserve(parent: &Path, package: &Package) -> Result<Self> {
        let parent = parent.canonicalize()?;
        require_outside_source(&parent, package)?;
        let root = parent.join(format!("local-host-{}", uuid::Uuid::new_v4()));
        let deployment = root.join("deployment");
        let application = deployment.join(package.application_id());
        let code = application.join(format!(
            "{}.{}.{}",
            package.service_manifest, package.code_name, package.code_version
        ));
        let value = Self {
            executable: code.join(&package.program),
            arguments: package.arguments.clone(),
            working_directory: if package.working_folder == "Work" {
                application.join("work")
            } else {
                code.clone()
            },
            service_name: format!("{}/{}", package.application_name, package.service_name),
            work: root.join("node-work"),
            root,
            deployment,
            code,
            application,
        };
        // Last fallible operation: once the root exists the caller gets its owner.
        fs::create_dir(&value.root)?;
        Ok(value)
    }

    /// Reserve fresh application storage that `release` must never remove.
    pub fn reserve_persisted_work(&self, package: &Package, path: &Path) -> Result<PersistedWork> {
        use std::os::unix::fs::DirBuilderExt;
        let parent = path
            .parent()
            .ok_or_else(|| HostError("missing work parent".into()))?
            .canonicalize()?;
        require_outside_source(&parent, package)?;
        require(
            !parent.starts_with(&self.root),
            "persisted work must outlive the deployment",
        )?;
        let work = parent.join(
            path.file_name()
                .ok_or_else(|| HostError("missing work directory name".into()))?,
        );
        fs::DirBuilder::new().mode(0o700).create(&work)?;
        let directory = fs::File::open(&work)?;
        directory.try_lock().map_err(std::io::Error::from)?;
        Ok(PersistedWork {
            path: work,
            directory,
        })
    }

    pub fn materialize(&self, package: &Package) -> Result<()> {
        require_outside_source(&self.root.canonicalize()?, package)?;
        manifest::validate_tree(&package.source_code)?;
        for directory in [
            self.code.clone(),
            self.work.clone(),
            self.application.join("work"),
            self.application.join("log"),
            self.application.join("temp"),
        ] {
            fs::create_dir_all(directory)?;
        }
        fn copy(source: &Path, destination: &Path) -> Result<()> {
            for entry in fs::read_dir(source)? {
                let entry = entry?;
                let target = destination.join(entry.file_name());
                let meta = fs::symlink_metadata(entry.path())?;
                if meta.is_dir() {
                    fs::create_dir(&target)?;
                    copy(&entry.path(), &target)?;
                } else if meta.is_file() {
                    fs::copy(entry.path(), target)?;
                } else {
                    return Err(HostError(
                        "code package changed: symlink/nonregular file".into(),
                    ));
                }
            }
            Ok(())
        }
        copy(&package.source_code, &self.code)?;
        let namespace = manifest::NS;
        let types = package.types_xml();
        let code = package.code_xml();
        fs::write(
            self.application.join("App.1.0.xml"),
            format!(
                r#"<ApplicationPackage xmlns="{namespace}" ApplicationId="{}" ApplicationTypeName="{}" NameUri="{}" RolloutVersion="1.0"><DigestedEnvironment RolloutVersion="1.0"><Principals /><Policies /><Diagnostics /></DigestedEnvironment><DigestedCertificates RolloutVersion="1.0" /></ApplicationPackage>"#,
                escape(&package.application_id()),
                escape(&package.application_type),
                escape(&package.application_name)
            ),
        )?;
        let resources = package.endpoints_xml(true);
        fs::write(
            self.application
                .join(format!("{}.Package.Current.xml", package.service_manifest)),
            format!(
                r#"<ServicePackage xmlns="{namespace}" Name="{}" ManifestVersion="{}" RolloutVersion="1.0"><DigestedServiceTypes RolloutVersion="1.0">{types}</DigestedServiceTypes><DigestedCodePackage RolloutVersion="1.0">{code}</DigestedCodePackage><DigestedResources RolloutVersion="1.0"><DigestedEndpoints>{resources}</DigestedEndpoints></DigestedResources><Diagnostics /></ServicePackage>"#,
                escape(&package.service_manifest),
                escape(&package.manifest_version)
            ),
        )?;
        let endpoints = package.endpoints_xml(false);
        fs::write(
            self.application.join(format!(
                "{}.Manifest.{}.xml",
                package.service_manifest, package.manifest_version
            )),
            format!(
                r#"<ServiceManifest xmlns="{namespace}" Name="{}" Version="{}">{types}{code}<Resources><Endpoints>{endpoints}</Endpoints></Resources></ServiceManifest>"#,
                escape(&package.service_manifest),
                escape(&package.manifest_version)
            ),
        )?;
        fs::write(
            self.application
                .join(format!("{}.Endpoints.txt", package.service_manifest)),
            package.endpoint_file(),
        )?;
        fs::write(self.application.join("Application.Sids.txt"), "")?;
        Ok(())
    }

    /// Convenience for synchronous fixture callers. Production owners should
    /// reserve then materialize so a failed copy retains an inspectable owner.
    pub fn from_manifest(parent: &Path, package: &Package) -> Result<Self> {
        let value = Self::reserve(parent, package)?;
        if let Err(error) = value.materialize(package) {
            return match value.release() {
                Ok(()) => Err(error),
                Err(cleanup) => Err(HostError(format!(
                    "{error}; retained root {}: {cleanup}",
                    value.root.display()
                ))),
            };
        }
        Ok(value)
    }

    /// Caller must first prove process and authority retirement. This layer has
    /// no knowledge of IPC, usage or process state.
    pub fn release(&self) -> Result<()> {
        match fs::remove_dir_all(&self.root) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}
