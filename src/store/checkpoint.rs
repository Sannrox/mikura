use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::Write;
use std::path::Path;

use crate::acl::PropertyAcl;
use crate::codec::{read_str, read_u32, read_u64, take, write_str};
use crate::crypto::matches_tenant;
use crate::joins::{bounded_capacity, check_join_crc, crc32, Checkpoint, JoinMaps, LiveMeta};
use crate::log::{read_records_after_with_keys, LogWriter, SyncPolicy};

use crate::schema::{SchemaDescriptor, SCHEMA_KIND};

use super::{ActionCommit, LiveId, SetMember, Store};

type ActionCatalog = HashMap<(String, String), ActionCommit>;
type SchemaHistory = HashMap<(String, String), Vec<SchemaDescriptor>>;
type InstanceSchemaVersions = HashMap<(String, String, String), u32>;
pub(super) type LoadedLogCheckpoint = (
    Checkpoint,
    ActionCatalog,
    Option<SchemaHistory>,
    Option<InstanceSchemaVersions>,
);

pub(super) const CHECKPOINT_MAGIC: &[u8; 8] = crate::CHECKPOINT_FORMAT;

/// The commit point a log checkpoint was taken at, from the file's bytes
/// (body then CRC32). Takes bytes so a caller copies exactly what it checked.
pub(crate) fn checkpoint_stamp(bytes: &[u8]) -> Result<u32, String> {
    if let Some(stamp) = crate::crypto::sealed_stamp(bytes) {
        return Ok(stamp);
    }
    if bytes.len() < 16 {
        return Err("log checkpoint: too short".into());
    }
    let (body, crc) = bytes.split_at(bytes.len() - 4);
    check_join_crc(body, crc).map_err(|err| format!("log checkpoint: {err}"))?;
    if &body[..8] != CHECKPOINT_MAGIC {
        return Err("bad checkpoint magic".into());
    }
    let mut cur = &body[8..];
    read_u32(&mut cur)
}

impl Store {
    /// Snapshot live identity, join maps, and the Action-id catalog at the
    /// current commit point (ADR 0034).
    pub fn checkpoint(&mut self) -> Result<(), String> {
        self.require_committed()?;
        self.ensure_writable()?;
        if !self.writer.withheld().is_empty() {
            return Err("checkpoint requires unwrap grants for every tenant".into());
        }
        self.ensure_action_commits()?;
        self.ensure_schema_history()?;
        // Lazy first-use tables live on the join sidecar. A log-checkpoint-only
        // write serializes them into `{log}.ckpt` but reopen prefers a matching
        // sidecar, so unpersisted lazy must take the projection path.
        if self.dirty.is_empty()
            && self.has_checkpoint
            && !self.joins.values().any(JoinMaps::has_unpersisted_lazy)
        {
            self.persist_log_checkpoint()?;
        } else {
            self.persist_projection()?;
        }
        self.publish_manifest_checkpoint()
    }

    /// Collect unreferenced objects under this writer's authority (ADR 0047 §11).
    ///
    /// Maintenance is a write: the successor snapshot is the owner record and
    /// is checked before every delete. A second collector loses the swap and
    /// refuses. A segment is deleted only when the current snapshot does not
    /// name it and the writer that staged it has been fenced. Superblock logs
    /// have no object namespace; this is a no-op there.
    pub fn collect(&mut self) -> Result<(), String> {
        self.require_committed()?;
        self.ensure_writable()?;
        self.writer.collect_unreferenced()
    }

    /// Write live generations (including hidden rows) to `dst` and a log
    /// checkpoint that keeps the Action-id catalog. The source log is not
    /// modified. Default open keeps full history; this is the opt-in compact
    /// (ADR 0034).
    pub fn compact_to(&mut self, dst: &Path) -> Result<usize, String> {
        self.require_committed()?;
        self.ensure_writable()?;
        self.writer.revalidate_catalog()?;
        self.drop_revoked_tenants();
        if !self.writer.withheld().is_empty() {
            return Err("compact requires unwrap grants for every tenant".into());
        }
        if crate::log::objects_dir(&self.log).is_file() {
            return Err("cannot compact an object-backend log onto the file backend".into());
        }
        self.ensure_action_commits()?;
        self.ensure_schema_history()?;
        for path in [
            dst.to_path_buf(),
            crate::log::objects_dir(dst),
            Self::join_map_path(dst),
            Self::join_delta_path(dst),
            Self::checkpoint_path(dst),
            Self::checkpoint_prev_path(dst),
        ] {
            if path.exists() {
                return Err(format!("compact target {} already exists", path.display()));
            }
        }
        let mut records = Vec::with_capacity(self.identity.len());
        let mut schema_live = HashSet::new();
        let mut history_keys: Vec<_> = self.schema_history.keys().cloned().collect();
        history_keys.sort();
        for (namespace, kind) in history_keys {
            if let Some(id) = self.find_live(&namespace, SCHEMA_KIND, &kind) {
                schema_live.insert(id);
            }
            let rows = self
                .schema_history
                .get(&(namespace.clone(), kind.clone()))
                .cloned()
                .unwrap_or_default();
            for (index, desc) in rows.iter().enumerate() {
                let mut record = desc.to_record(namespace.clone())?;
                if index + 1 == rows.len() {
                    if let Ok(live) =
                        self.load_stored(&namespace, SCHEMA_KIND, &kind, &PropertyAcl::allow_all())
                    {
                        if !live.hidden {
                            record.gen = live.gen;
                            record.action_id = live.action_id;
                        }
                    }
                }
                records.push(record);
            }
        }
        let mut ids: Vec<_> = self.identity.keys().cloned().collect();
        ids.sort();
        for id in ids {
            if schema_live.contains(&id) {
                let hidden = self.identity.get(&id).is_some_and(|meta| meta.hidden);
                if !hidden {
                    continue;
                }
            }
            let (namespace, kind, key) = {
                let (namespace, kind, key) = self.live_strings(id)?;
                (namespace.to_string(), kind.to_string(), key.to_string())
            };
            records.push(self.load_stored(&namespace, &kind, &key, &PropertyAcl::allow_all())?);
        }
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default();
        let staging =
            Self::sidecar_path(dst, &format!(".compacting-{}-{nonce}", std::process::id()));
        let written = (|| {
            let mut writer = if let Some(keys) = self.writer.keys_arc() {
                LogWriter::create_with_keys(&staging, SyncPolicy::Group(32), (*keys).clone())?
            } else {
                LogWriter::create(&staging, SyncPolicy::Group(32))?
            };
            for record in &records {
                writer.append_record(record).map_err(|error| {
                    format!(
                        "cannot compact {}/{}/{}: {error}",
                        record.namespace, record.kind, record.key
                    )
                })?;
            }
            writer.flush()?;
            let pages = writer.committed_pages();
            let seal_dek = writer.store_dek().cloned();
            let tenant_deks = writer.deks().clone();
            drop(writer);
            self.write_log_checkpoint_at(&staging, pages, seal_dek.as_ref(), Some(&tenant_deks))?;
            let staged_ckpt = Self::checkpoint_path(&staging);
            let dst_ckpt = Self::checkpoint_path(dst);
            std::fs::hard_link(&staged_ckpt, &dst_ckpt)
                .map_err(|e| format!("publish {}: {e}", dst_ckpt.display()))?;
            if let Err(error) = crate::log::publish_log(&staging, dst) {
                let _ = std::fs::remove_file(&dst_ckpt);
                return Err(format!("publish {}: {error}", dst.display()));
            }
            let _ = std::fs::remove_file(&staged_ckpt);
            Ok(())
        })();
        crate::log::remove_log(&staging);
        let _ = std::fs::remove_file(Self::checkpoint_path(&staging));
        written.map(|()| records.len())
    }

    fn require_committed(&self) -> Result<(), String> {
        self.writer.ensure_usable()?;
        if self.writer.has_pending() {
            Err("uncommitted pages; commit first".into())
        } else {
            Ok(())
        }
    }

    /// Join-sidecar open clears the in-memory Action catalog. Reload it from
    /// `{log}.ckpt` so compact still refuses a superseded Action id (ADR 0034).
    pub(super) fn restore_action_catalog(&mut self, pages: u32) -> Result<(), String> {
        for path in [
            Self::checkpoint_path(&self.log),
            Self::checkpoint_prev_path(&self.log),
        ] {
            if !path.exists() {
                continue;
            }
            match load_log_checkpoint(&path, &self.writer) {
                Ok((loaded, actions, history, versions)) if loaded.pages <= pages => {
                    self.action_commits = actions;
                    if let Some(history) = history {
                        self.schema_history = history;
                        self.schema_history_from_checkpoint = true;
                    }
                    if let Some(versions) = versions {
                        raise_instance_schema_versions(
                            &self.joins,
                            &self.ns,
                            &mut self.identity,
                            versions,
                        );
                    }
                    self.action_commits_from_log = true;
                    if loaded.pages < pages {
                        for record in read_records_after_with_keys(
                            &self.log,
                            loaded.pages,
                            self.writer.keys(),
                        )? {
                            self.remember_action(&record);
                            if record.kind == SCHEMA_KIND && !record.hidden {
                                if let Ok(desc) = SchemaDescriptor::from_record(&record) {
                                    self.remember_schema(&record.namespace, desc);
                                }
                            }
                        }
                    }
                    return Ok(());
                }
                Ok(_) | Err(_) => continue,
            }
        }
        self.restore_derived_action_catalog(pages)
    }

    fn restore_derived_action_catalog(&mut self, pages: u32) -> Result<(), String> {
        let Some((loaded, actions, history, versions)) = self.load_named_checkpoint()? else {
            return Ok(());
        };
        if loaded.pages > pages {
            return Ok(());
        }
        self.action_commits = actions;
        if let Some(history) = history {
            self.schema_history = history;
            self.schema_history_from_checkpoint = true;
        }
        if let Some(versions) = versions {
            raise_instance_schema_versions(&self.joins, &self.ns, &mut self.identity, versions);
        }
        self.action_commits_from_log = true;
        Ok(())
    }

    fn publish_manifest_checkpoint(&mut self) -> Result<(), String> {
        let pages = self.writer.committed_pages();
        if pages == 0 {
            return Ok(());
        }
        let path = Self::checkpoint_path(&self.log);
        if !path.is_file() {
            return Ok(());
        }
        let bytes = std::fs::read(&path).map_err(|e| e.to_string())?;
        if checkpoint_stamp(&bytes)? != pages {
            return Ok(());
        }
        let projection = Self::join_map_path(&self.log)
            .is_file()
            .then(|| std::fs::read(Self::join_map_path(&self.log)))
            .transpose()
            .map_err(|e| e.to_string())?;
        self.writer
            .publish_checkpoint(pages, &bytes, projection.as_deref())
    }

    pub(super) fn persist_log_checkpoint(&self) -> Result<(), String> {
        if !self.action_commits_from_log {
            return Ok(());
        }
        if self.paged.is_some() {
            return Ok(());
        }
        if !self.writer.withheld().is_empty() {
            return Ok(());
        }
        self.write_log_checkpoint_at(
            &self.log,
            self.writer.committed_pages(),
            self.writer.store_dek(),
            Some(self.writer.deks()),
        )
    }

    /// Pre-0035 `MKCKPT01` body: projection and Action catalog, no schema
    /// history trailer. Crate tests use this to prove recovery rewrites a
    /// complete trailer before the next open trusts it.
    #[cfg(test)]
    pub(crate) fn persist_legacy_log_checkpoint_without_schema_history(
        &self,
    ) -> Result<(), String> {
        if !self.action_commits_from_log {
            return Err("action catalog is not from the log".into());
        }
        let pages = self.writer.committed_pages();
        let mut body = Vec::new();
        body.extend_from_slice(CHECKPOINT_MAGIC);
        body.extend_from_slice(&pages.to_le_bytes());
        self.encode_projection_after_magic(&mut body)?;
        self.encode_action_commits(&mut body)?;
        let path = Self::checkpoint_path(&self.log);
        let tmp = Self::checkpoint_tmp_path(&self.log);
        let mut file = File::create(&tmp).map_err(|e| e.to_string())?;
        file.write_all(&body).map_err(|e| e.to_string())?;
        file.write_all(&crc32(&body).to_le_bytes())
            .map_err(|e| e.to_string())?;
        file.sync_data().map_err(|e| e.to_string())?;
        crate::durable::rename(&tmp, &path)
    }

    fn write_log_checkpoint_at(
        &self,
        log: &Path,
        pages: u32,
        dek: Option<&crate::crypto::Dek>,
        tenant_deks: Option<&HashMap<String, crate::crypto::Dek>>,
    ) -> Result<(), String> {
        let payload = if let Some(store_dek) = dek {
            let deks =
                tenant_deks.ok_or_else(|| "encrypted checkpoint needs tenant keys".to_string())?;
            let mut plains = BTreeMap::new();
            for tenant in self.live_tenants() {
                let mut body = Vec::new();
                body.extend_from_slice(CHECKPOINT_MAGIC);
                body.extend_from_slice(&pages.to_le_bytes());
                self.encode_projection_after_magic_for(&mut body, Some(&tenant))?;
                self.encode_action_commits_for(&mut body, Some(&tenant))?;
                self.encode_schema_history_for(&mut body, Some(&tenant))?;
                self.encode_instance_schema_versions_for(&mut body, Some(&tenant))?;
                self.encode_instance_source_versions_for(&mut body, Some(&tenant))?;
                plains.insert(tenant, body);
            }
            Store::seal_partitioned(store_dek, deks, pages, plains)?
        } else {
            let mut body = Vec::new();
            body.extend_from_slice(CHECKPOINT_MAGIC);
            body.extend_from_slice(&pages.to_le_bytes());
            self.encode_projection_after_magic(&mut body)?;
            self.encode_action_commits(&mut body)?;
            self.encode_schema_history(&mut body)?;
            self.encode_instance_schema_versions(&mut body)?;
            self.encode_instance_source_versions_for(&mut body, None)?;
            let mut payload = body.clone();
            payload.extend_from_slice(&crc32(&body).to_le_bytes());
            payload
        };
        let path = Self::checkpoint_path(log);
        let tmp = Self::checkpoint_tmp_path(log);
        let prev = Self::checkpoint_prev_path(log);
        let mut file = File::create(&tmp).map_err(|e| e.to_string())?;
        file.write_all(&payload).map_err(|e| e.to_string())?;
        file.sync_data().map_err(|e| e.to_string())?;
        if path.exists() {
            let _ = std::fs::remove_file(&prev);
            std::fs::rename(&path, &prev).map_err(|e| e.to_string())?;
        }
        // One directory sync covers both renames.
        crate::durable::rename(&tmp, &path)
    }

    pub(super) fn adopt_log_checkpoint(&mut self, pages: u32) -> Result<bool, String> {
        for path in [
            Self::checkpoint_path(&self.log),
            Self::checkpoint_prev_path(&self.log),
        ] {
            if !path.exists() {
                continue;
            }
            match load_log_checkpoint(&path, &self.writer) {
                Ok((loaded, actions, history, _)) if loaded.pages <= pages => {
                    let from = loaded.pages;
                    self.adopt_checkpoint(loaded)?;
                    self.action_commits = actions;
                    if let Some(history) = history {
                        self.schema_history = history;
                        self.schema_history_from_checkpoint = true;
                    }
                    self.action_commits_from_log = true;
                    // `replay_tail` checks the log still covers `from`
                    // (truncated files fail closed). It does not CRC pages
                    // `1..=from`: the checkpoint checksum binds that snapshot.
                    // Prefix CRC on every open would make restart proportional
                    // to history (ADR 0034). Delete the checkpoint to rebuild
                    // from the log. Then rewrite the join sidecar so a
                    // rejected or missing joins file cannot be adopted later.
                    self.replay_tail(from)?;
                    self.has_checkpoint = false;
                    self.persist_projection()?;
                    return Ok(true);
                }
                Ok(_) | Err(_) => continue,
            }
        }
        Ok(false)
    }

    /// Load the snapshot-named checkpoint object. Corrupt, stale, or missing
    /// derived bytes are skipped (never authority). Storage unavailability
    /// fails closed.
    pub(super) fn load_named_checkpoint(&self) -> Result<Option<LoadedLogCheckpoint>, String> {
        let key = self.writer.checkpoint_object_key();
        if key.is_empty() || !self.writer.has_object_store() {
            return Ok(None);
        }
        let bytes = match self.writer.get_object(key) {
            Ok(bytes) => bytes,
            Err(error) if crate::objects::object_missing(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        match decode_log_checkpoint_bytes(&bytes, &self.writer) {
            Ok(loaded)
                if crate::objects::derived_covers(
                    key,
                    self.writer.snapshot_version(),
                    loaded.0.pages,
                ) =>
            {
                Ok(Some(loaded))
            }
            Ok(_) | Err(_) => Ok(None),
        }
    }

    fn encode_action_commits(&self, body: &mut Vec<u8>) -> Result<(), String> {
        self.encode_action_commits_for(body, None)
    }

    fn encode_action_commits_for(
        &self,
        body: &mut Vec<u8>,
        tenant: Option<&str>,
    ) -> Result<(), String> {
        let mut ids: Vec<_> = self
            .action_commits
            .keys()
            .filter(|(namespace, _)| matches_tenant(namespace, tenant))
            .cloned()
            .collect();
        ids.sort();
        let n = u32::try_from(ids.len()).map_err(|_| "too many action commits".to_string())?;
        body.extend_from_slice(&n.to_le_bytes());
        for id in ids {
            let commit = self
                .action_commits
                .get(&id)
                .ok_or_else(|| "missing action commit".to_string())?;
            write_str(body, &id.0)?;
            write_str(body, &id.1)?;
            write_str(body, &commit.kind)?;
            write_str(body, &commit.key)?;
            body.extend_from_slice(&commit.gen.to_le_bytes());
            body.push(u8::from(commit.hidden));
            body.push(u8::from(commit.hide_applied));
            encode_props(body, &commit.props)?;
            let mn = u32::try_from(commit.members.len())
                .map_err(|_| "too many change-set members".to_string())?;
            body.extend_from_slice(&mn.to_le_bytes());
            for member in &commit.members {
                body.push(u8::from(member.hide));
                write_str(body, &member.kind)?;
                write_str(body, &member.key)?;
                match &member.props {
                    None => body.push(0),
                    Some(props) => {
                        body.push(1);
                        encode_props(body, props)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn encode_schema_history(&self, body: &mut Vec<u8>) -> Result<(), String> {
        self.encode_schema_history_for(body, None)
    }

    fn encode_schema_history_for(
        &self,
        body: &mut Vec<u8>,
        tenant: Option<&str>,
    ) -> Result<(), String> {
        let mut keys: Vec<_> = self
            .schema_history
            .keys()
            .filter(|(namespace, _)| matches_tenant(namespace, tenant))
            .cloned()
            .collect();
        keys.sort();
        let n = u32::try_from(keys.len()).map_err(|_| "too many schema kinds".to_string())?;
        body.extend_from_slice(&n.to_le_bytes());
        for key in keys {
            let rows = self
                .schema_history
                .get(&key)
                .ok_or_else(|| "missing schema history".to_string())?;
            write_str(body, &key.0)?;
            write_str(body, &key.1)?;
            let rn =
                u32::try_from(rows.len()).map_err(|_| "too many schema versions".to_string())?;
            body.extend_from_slice(&rn.to_le_bytes());
            for desc in rows {
                encode_props(body, &desc.to_record(key.0.clone())?.props)?;
            }
        }
        Ok(())
    }

    pub(super) fn encode_instance_schema_versions(&self, body: &mut Vec<u8>) -> Result<(), String> {
        self.encode_instance_schema_versions_for(body, None)
    }

    pub(super) fn encode_instance_schema_versions_for(
        &self,
        body: &mut Vec<u8>,
        tenant: Option<&str>,
    ) -> Result<(), String> {
        let mut rows: Vec<_> = self
            .identity
            .iter()
            .filter(|(id, meta)| {
                meta.schema_version > 1 && matches_tenant(self.ns_name(id.0), tenant)
            })
            .map(|(id, meta)| (*id, meta.schema_version))
            .collect();
        rows.sort_by_key(|a| a.0);
        let n = u32::try_from(rows.len()).map_err(|_| "too many identities".to_string())?;
        body.extend_from_slice(&n.to_le_bytes());
        for (id, version) in rows {
            let (namespace, kind, key) = self.live_strings(id)?;
            write_str(body, namespace)?;
            write_str(body, kind)?;
            write_str(body, key)?;
            body.extend_from_slice(&version.to_le_bytes());
        }
        Ok(())
    }

    /// Optional last section of a checkpoint or join body: identities with
    /// a source version (ADR 0056). Omitted when none has one, so bodies
    /// without versions stay byte-identical.
    pub(super) fn encode_instance_source_versions_for(
        &self,
        body: &mut Vec<u8>,
        tenant: Option<&str>,
    ) -> Result<(), String> {
        let mut rows: Vec<_> = self
            .identity
            .iter()
            .filter(|(id, meta)| {
                meta.source_version > 0 && matches_tenant(self.ns_name(id.0), tenant)
            })
            .map(|(id, meta)| (*id, meta.source_version))
            .collect();
        if rows.is_empty() {
            return Ok(());
        }
        rows.sort_by_key(|a| a.0);
        let n = u32::try_from(rows.len()).map_err(|_| "too many identities".to_string())?;
        body.extend_from_slice(&n.to_le_bytes());
        for (id, version) in rows {
            let (namespace, kind, key) = self.live_strings(id)?;
            write_str(body, namespace)?;
            write_str(body, kind)?;
            write_str(body, key)?;
            body.extend_from_slice(&version.to_le_bytes());
        }
        Ok(())
    }

    /// Read [`Self::encode_instance_source_versions_for`] when present.
    pub(super) fn apply_instance_source_versions(
        cur: &mut &[u8],
        joins: &HashMap<String, JoinMaps>,
        ns: &[String],
        identity: &mut HashMap<LiveId, LiveMeta>,
    ) -> Result<(), String> {
        if cur.is_empty() {
            return Ok(());
        }
        let n = read_u32(cur)? as usize;
        for _ in 0..n {
            let namespace = read_str(cur)?;
            let kind = read_str(cur)?;
            let key = read_str(cur)?;
            let version = read_u64(cur)?;
            if version == 0 {
                return Err("source version must be at least 1".into());
            }
            let id = resolve_version_id(joins, ns, &namespace, &kind, &key)
                .ok_or_else(|| format!("source version for unknown {namespace}/{kind}/{key}"))?;
            identity
                .get_mut(&id)
                .ok_or_else(|| format!("source version for unknown {namespace}/{kind}/{key}"))?
                .source_version = version;
        }
        Ok(())
    }
}

fn encode_props(body: &mut Vec<u8>, props: &HashMap<String, String>) -> Result<(), String> {
    let cn = u32::try_from(props.len()).map_err(|_| "too many properties".to_string())?;
    body.extend_from_slice(&cn.to_le_bytes());
    let mut names: Vec<_> = props.keys().cloned().collect();
    names.sort();
    for name in names {
        write_str(body, &name)?;
        write_str(
            body,
            props
                .get(&name)
                .ok_or_else(|| "missing property".to_string())?,
        )?;
    }
    Ok(())
}

fn decode_props(cur: &mut &[u8]) -> Result<HashMap<String, String>, String> {
    let cn = read_u32(cur)? as usize;
    let mut props = HashMap::with_capacity(bounded_capacity::<(String, String)>(cn, cur.len()));
    for _ in 0..cn {
        let name = read_str(cur)?;
        let value = read_str(cur)?;
        props.insert(name, value);
    }
    Ok(props)
}

fn load_log_checkpoint(path: &Path, writer: &LogWriter) -> Result<LoadedLogCheckpoint, String> {
    let bytes = std::fs::read(path).map_err(|e| format!("log checkpoint: {e}"))?;
    decode_log_checkpoint_bytes(&bytes, writer)
}

fn decode_log_checkpoint_bytes(
    bytes: &[u8],
    writer: &LogWriter,
) -> Result<LoadedLogCheckpoint, String> {
    if writer.keys().is_some() && !crate::crypto::is_sealed(bytes) {
        return Err("encrypted log requires a sealed checkpoint".into());
    }
    if crate::crypto::is_sealed(bytes) {
        let (pages, slices) = Store::open_partitioned(writer, bytes)
            .map_err(|err| format!("log checkpoint: {err}"))?;
        let mut loaded = Checkpoint {
            pages,
            joins: HashMap::new(),
            ns: Vec::new(),
            identity: HashMap::new(),
            hidden_props: HashMap::new(),
        };
        let mut actions = HashMap::new();
        let mut history = SchemaHistory::new();
        let mut versions = InstanceSchemaVersions::new();
        for body in slices {
            merge_checkpoint_body(
                &mut loaded,
                &mut actions,
                &mut history,
                &mut versions,
                &body,
            )?;
        }
        let history = if history.is_empty() {
            None
        } else {
            Some(history)
        };
        let versions = if versions.is_empty() {
            None
        } else {
            Some(versions)
        };
        if let Some(versions) = versions.as_ref() {
            set_instance_schema_versions(
                &loaded.joins,
                &loaded.ns,
                &mut loaded.identity,
                versions.clone(),
            );
        }
        return Ok((loaded, actions, history, versions));
    }
    let checksummed = bytes;
    if checksummed.len() < 12 {
        return Err("log checkpoint: too short".into());
    }
    let (body, crc_bytes) = checksummed.split_at(checksummed.len() - 4);
    check_join_crc(body, crc_bytes).map_err(|err| format!("log checkpoint: {err}"))?;
    parse_checkpoint_body(body)
}

fn merge_checkpoint_body(
    loaded: &mut Checkpoint,
    actions: &mut ActionCatalog,
    history: &mut SchemaHistory,
    versions: &mut InstanceSchemaVersions,
    body: &[u8],
) -> Result<(), String> {
    let (slice, slice_actions, slice_history, slice_versions) = parse_checkpoint_body(body)?;
    if loaded.joins.is_empty() && loaded.identity.is_empty() {
        loaded.pages = slice.pages;
    } else if loaded.pages != slice.pages {
        return Err("tenant checkpoint page mismatch".into());
    }
    for (namespace, maps) in slice.joins {
        if loaded.joins.contains_key(&namespace) {
            return Err(format!("duplicate namespace {namespace}"));
        }
        loaded.joins.insert(namespace, maps);
    }
    loaded.merge_live(slice.ns, slice.identity, slice.hidden_props);
    actions.extend(slice_actions);
    if let Some(rows) = slice_history {
        history.extend(rows);
    }
    if let Some(rows) = slice_versions {
        versions.extend(rows);
    }
    Ok(())
}

fn parse_checkpoint_body(body: &[u8]) -> Result<LoadedLogCheckpoint, String> {
    if body.len() < 12 || &body[..8] != CHECKPOINT_MAGIC {
        return Err("bad checkpoint magic".into());
    }
    let mut cur = &body[8..];
    let pages = read_u32(&mut cur)?;
    let (joins, ns, mut identity, hidden_props) = Store::decode_projection_after_magic(&mut cur)?;
    let actions = decode_action_commits(&mut cur)?;
    let history = if cur.is_empty() {
        None
    } else {
        Some(decode_schema_history(&mut cur)?)
    };
    let versions = if cur.is_empty() {
        None
    } else {
        Some(Store::decode_instance_schema_versions(&mut cur)?)
    };
    if let Some(versions) = versions.as_ref() {
        Store::apply_instance_schema_versions(&joins, &ns, &mut identity, versions.clone());
    }
    Store::apply_instance_source_versions(&mut cur, &joins, &ns, &mut identity)?;
    if !cur.is_empty() {
        return Err("trailing checkpoint bytes".into());
    }
    Ok((
        Checkpoint {
            pages,
            joins,
            ns,
            identity,
            hidden_props,
        },
        actions,
        history,
        versions,
    ))
}

impl Store {
    pub(super) fn decode_instance_schema_versions(
        cur: &mut &[u8],
    ) -> Result<InstanceSchemaVersions, String> {
        read_instance_schema_versions(cur)
    }

    pub(super) fn apply_instance_schema_versions(
        joins: &HashMap<String, JoinMaps>,
        ns: &[String],
        identity: &mut HashMap<LiveId, LiveMeta>,
        versions: InstanceSchemaVersions,
    ) {
        set_instance_schema_versions(joins, ns, identity, versions);
    }
}

fn read_instance_schema_versions(cur: &mut &[u8]) -> Result<InstanceSchemaVersions, String> {
    let n = read_u32(cur)? as usize;
    let mut out = HashMap::with_capacity(bounded_capacity::<((String, String, String), u32)>(
        n,
        cur.len(),
    ));
    for _ in 0..n {
        let namespace = read_str(cur)?;
        let kind = read_str(cur)?;
        let key = read_str(cur)?;
        let version = read_u32(cur)?;
        out.insert(
            (namespace, kind, key),
            if version == 0 { 1 } else { version },
        );
    }
    Ok(out)
}

fn resolve_version_id(
    joins: &HashMap<String, JoinMaps>,
    ns: &[String],
    namespace: &str,
    kind: &str,
    key: &str,
) -> Option<LiveId> {
    let ns_id = ns.iter().position(|name| name == namespace)? as u32;
    let maps = joins.get(namespace)?;
    Some((
        ns_id,
        maps.intern_existing(kind)?,
        maps.intern_existing(key)?,
    ))
}

fn set_instance_schema_versions(
    joins: &HashMap<String, JoinMaps>,
    ns: &[String],
    identity: &mut HashMap<LiveId, LiveMeta>,
    versions: InstanceSchemaVersions,
) {
    for ((namespace, kind, key), version) in versions {
        let Some(id) = resolve_version_id(joins, ns, &namespace, &kind, &key) else {
            continue;
        };
        if let Some(meta) = identity.get_mut(&id) {
            meta.schema_version = version;
        }
    }
}

/// Applies an older checkpoint's versions without lowering newer ones. The
/// projection is already loaded and may hold later generations; an
/// instance's schema version only grows, so the higher value is current.
fn raise_instance_schema_versions(
    joins: &HashMap<String, JoinMaps>,
    ns: &[String],
    identity: &mut HashMap<LiveId, LiveMeta>,
    versions: InstanceSchemaVersions,
) {
    for ((namespace, kind, key), version) in versions {
        let Some(id) = resolve_version_id(joins, ns, &namespace, &kind, &key) else {
            continue;
        };
        if let Some(meta) = identity.get_mut(&id) {
            meta.schema_version = meta.schema_version.max(version);
        }
    }
}

fn decode_schema_history(cur: &mut &[u8]) -> Result<SchemaHistory, String> {
    let n = read_u32(cur)? as usize;
    let mut out = HashMap::with_capacity(bounded_capacity::<(
        (String, String),
        Vec<SchemaDescriptor>,
    )>(n, cur.len()));
    for _ in 0..n {
        let namespace = read_str(cur)?;
        let kind = read_str(cur)?;
        let rn = read_u32(cur)? as usize;
        let mut rows = Vec::with_capacity(bounded_capacity::<SchemaDescriptor>(rn, cur.len()));
        for _ in 0..rn {
            let props = decode_props(cur)?;
            let desc = SchemaDescriptor::from_record(&super::ObjectRecord {
                gen: 0,
                namespace: namespace.clone(),
                kind: SCHEMA_KIND.to_string(),
                key: kind.clone(),
                hidden: false,
                action_id: None,
                props,
                schema_version: 1,
                source_version: 0,
            })?;
            rows.push(desc);
        }
        out.insert((namespace, kind), rows);
    }
    Ok(out)
}

fn decode_action_commits(cur: &mut &[u8]) -> Result<ActionCatalog, String> {
    let n = read_u32(cur)? as usize;
    let mut out = HashMap::with_capacity(bounded_capacity::<((String, String), ActionCommit)>(
        n,
        cur.len(),
    ));
    for _ in 0..n {
        let namespace = read_str(cur)?;
        let id = read_str(cur)?;
        let kind = read_str(cur)?;
        let key = read_str(cur)?;
        let gen = read_u64(cur)?;
        let hidden = take::<1>(cur)?[0] != 0;
        let hide_applied = take::<1>(cur)?[0] != 0;
        let props = decode_props(cur)?;
        let mn = read_u32(cur)? as usize;
        let mut members = Vec::with_capacity(bounded_capacity::<SetMember>(mn, cur.len()));
        for _ in 0..mn {
            let hide = take::<1>(cur)?[0] != 0;
            let member_kind = read_str(cur)?;
            let member_key = read_str(cur)?;
            let has_props = take::<1>(cur)?[0] != 0;
            let member_props = if has_props {
                Some(decode_props(cur)?)
            } else {
                None
            };
            members.push(SetMember {
                hide,
                kind: member_kind,
                key: member_key,
                props: member_props,
            });
        }
        let key_id = (namespace.clone(), id);
        if out.contains_key(&key_id) {
            return Err("duplicate action commit".into());
        }
        out.insert(
            key_id,
            ActionCommit {
                namespace,
                kind,
                key,
                gen,
                hidden,
                hide_applied,
                props,
                members,
            },
        );
    }
    Ok(out)
}
