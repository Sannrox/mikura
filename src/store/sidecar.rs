use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::Write;
use std::path::Path;

use crate::codec::{read_str, read_u32, read_u64, take, write_str};
use crate::crypto::{matches_tenant, Dek};
use crate::joins::{
    append_checksummed, bounded_capacity, check_join_crc, checksummed_body, crc32,
    read_checksummed, write_checksummed, Checkpoint, JoinMaps, LiveMeta, ACTION_NONE,
    JOIN_DELTA_MAGIC, JOIN_DELTA_MAGIC_SOURCED, JOIN_DELTA_MAGIC_V5, JOIN_MAGIC,
};
use crate::log::{read_records_after_with_keys, LogWriter};
use crate::JOIN_FORMAT_V5;

use super::{LiveId, Store};

pub(super) type ProjectionBody = (
    HashMap<String, JoinMaps>,
    Vec<String>,
    HashMap<LiveId, LiveMeta>,
    HashMap<LiveId, Vec<(u32, u32)>>,
);

impl Store {
    /// Last join-sidecar page stamp written or loaded by this process.
    /// Missing sidecar files count as stamp 0 without reading the projection.
    pub fn sidecar_stamp_pages(&self) -> u32 {
        let checkpoint = Self::join_map_path(&self.log).exists();
        let delta = Self::join_delta_path(&self.log).exists();
        match (checkpoint, delta) {
            (false, _) => 0,
            (true, false) => self.sidecar_checkpoint_stamp,
            (true, true) => self
                .sidecar_delta_stamp
                .unwrap_or(self.sidecar_checkpoint_stamp),
        }
    }

    pub(super) fn persist_projection(&mut self) -> Result<(), String> {
        let pages = self.writer.committed_pages();
        if self.serving_budget.is_some() {
            if self.writer.keys().is_some() {
                return Err("serving budget is not available on encrypted stores".into());
            }
            if !self.writer.withheld().is_empty() {
                return Ok(());
            }
            if self.paged.is_some() && self.dirty.is_empty() && self.has_checkpoint {
                self.finish_projection_persist();
                return Ok(());
            }
            self.publish_paged_checkpoint(pages)?;
            self.adopt_published_projection(pages)?;
            return Ok(());
        }
        if self.writer.keys().is_some() {
            self.writer.revalidate_catalog()?;
            self.drop_revoked_tenants();
            if !self.writer.withheld().is_empty() {
                // Partial grants must not overwrite a complete snapshot.
                return Ok(());
            }
            self.rewrite_checkpoint(pages)?;
            return Ok(());
        }
        if self.needs_checkpoint_rewrite() {
            self.rewrite_checkpoint(pages)?;
            return Ok(());
        }
        let bytes = self.write_delta(pages)?;
        self.adopt_delta(pages, bytes)
    }

    /// An unencrypted persist that cannot append a delta frame. Measures
    /// live on the checkpoint, not on delta frames: first-use lazy rollups
    /// must rewrite the checkpoint or they vanish on reopen. A missing
    /// checkpoint or a dirty set above a quarter of the identities compacts.
    pub(super) fn needs_checkpoint_rewrite(&self) -> bool {
        self.joins.values().any(JoinMaps::has_unpersisted_lazy)
            || !self.has_checkpoint
            || self.dirty.len().saturating_mul(4) > self.identity.len().max(1)
    }

    /// Record a delta frame [`Self::write_delta`] appended at `pages`, then
    /// compact when the delta has grown past its bound.
    pub(super) fn adopt_delta(&mut self, pages: u32, bytes: u64) -> Result<(), String> {
        self.delta_bytes = bytes;
        self.sidecar_delta_stamp = Some(pages);
        self.dirty.clear();
        if self.delta_bytes > self.delta_compact_bytes {
            self.rewrite_checkpoint(pages)?;
            return Ok(());
        }
        self.note_projection_persisted();
        Ok(())
    }

    /// Persist the sidecar when due, or immediately when `force` (close,
    /// checkpoint catch-up). Skip when the in-memory projection already
    /// matches a persisted sidecar, or when uncommitted pages are still
    /// held: those maps must not be stamped at the last commit point.
    pub(super) fn maybe_persist_projection(&mut self, force: bool) -> Result<(), String> {
        if self.writer.has_pending() || !self.projection_persist_due(force) {
            return Ok(());
        }
        self.persist_projection()
    }

    pub(super) fn projection_persist_due(&self, force: bool) -> bool {
        if self.joins.values().any(JoinMaps::has_unpersisted_lazy) {
            return true;
        }
        if self.dirty.is_empty() && self.has_checkpoint {
            return false;
        }
        force
            || !self.has_checkpoint
            || self.sidecar_commits_since_persist >= self.sidecar_persist_commits
            || self.sidecar_last_persist.elapsed() >= self.sidecar_persist_interval
    }

    fn note_projection_persisted(&mut self) {
        self.sidecar_commits_since_persist = 0;
        self.sidecar_last_persist = std::time::Instant::now();
    }

    pub(super) fn finish_projection_persist(&mut self) {
        self.note_projection_persisted();
        for joins in self.joins.values_mut() {
            joins.adopt_lazy_rollups();
        }
    }

    fn rewrite_checkpoint(&mut self, pages: u32) -> Result<(), String> {
        self.persist_checkpoint(pages)?;
        self.adopt_published_projection(pages)
    }

    /// Publish a complete replacement sidecar (`{log}.joins.tmp` then rename)
    /// without touching the serving maps. Callers adopt after the name switch.
    pub(super) fn publish_checkpoint(&self, pages: u32) -> Result<(), String> {
        self.persist_checkpoint(pages)
    }

    /// Switch metadata (and the budgeted page file) to a sidecar already
    /// published beside the previous one. The previous maps or `PagedFile`
    /// stay reachable until this store drops them.
    pub(super) fn adopt_published_projection(&mut self, pages: u32) -> Result<(), String> {
        self.sidecar_checkpoint_stamp = pages;
        self.sidecar_delta_stamp = None;
        let _ = std::fs::remove_file(Self::join_delta_path(&self.log));
        self.dirty.clear();
        self.has_checkpoint = true;
        self.delta_bytes = 0;
        if let Some(budget) = self.serving_budget {
            self.attach_serving_sidecar(&Self::join_map_path(&self.log), budget)?;
        } else {
            self.ensure_schema_history()?;
            self.persist_log_checkpoint()?;
        }
        self.finish_projection_persist();
        Ok(())
    }

    pub(super) fn encode_projection_after_magic(&self, body: &mut Vec<u8>) -> Result<(), String> {
        self.encode_projection_after_magic_for(body, None)
    }

    pub(super) fn encode_projection_after_magic_for(
        &self,
        body: &mut Vec<u8>,
        tenant: Option<&str>,
    ) -> Result<(), String> {
        let mut namespaces: Vec<_> = self
            .joins
            .keys()
            .filter(|namespace| matches_tenant(namespace, tenant))
            .cloned()
            .collect();
        namespaces.sort();
        let ns_n =
            u32::try_from(namespaces.len()).map_err(|_| "too many namespaces".to_string())?;
        body.extend_from_slice(&ns_n.to_le_bytes());
        for namespace in namespaces {
            write_str(body, &namespace)?;
            let joins = self
                .joins
                .get(&namespace)
                .ok_or_else(|| "missing namespace joins".to_string())?;
            let n = u32::try_from(joins.intern.len())
                .map_err(|_| "too many interned strings".to_string())?;
            body.extend_from_slice(&n.to_le_bytes());
            for value in &joins.intern {
                write_str(body, value)?;
            }
            let ns_id = self.ns_ix.get(&namespace).copied();
            let mut ids: Vec<_> = self
                .identity
                .keys()
                .copied()
                .filter(|id| Some(id.0) == ns_id)
                .collect();
            ids.sort();
            let kn = u32::try_from(ids.len()).map_err(|_| "too many identities".to_string())?;
            body.extend_from_slice(&kn.to_le_bytes());
            for id in ids {
                let meta = self
                    .identity
                    .get(&id)
                    .ok_or_else(|| "missing identity".to_string())?;
                let kind_id = id.1;
                let key_id = id.2;
                body.extend_from_slice(&kind_id.to_le_bytes());
                body.extend_from_slice(&key_id.to_le_bytes());
                body.extend_from_slice(&meta.gen.to_le_bytes());
                body.push(u8::from(meta.hidden));
                let owned = if meta.hidden {
                    self.hidden_props.get(&id).cloned().unwrap_or_default()
                } else {
                    joins
                        .owned
                        .get(&(kind_id, key_id))
                        .cloned()
                        .unwrap_or_default()
                };
                let cn =
                    u32::try_from(owned.len()).map_err(|_| "too many properties".to_string())?;
                body.extend_from_slice(&cn.to_le_bytes());
                for (prop_id, value_id) in owned {
                    body.extend_from_slice(&prop_id.to_le_bytes());
                    body.extend_from_slice(&value_id.to_le_bytes());
                }
                let action_intern = meta.action_id.unwrap_or(ACTION_NONE);
                body.extend_from_slice(&action_intern.to_le_bytes());
            }
            joins.write_measures(body)?;
        }
        Ok(())
    }

    fn persist_checkpoint(&self, pages: u32) -> Result<(), String> {
        if self.serving_budget.is_some() {
            return self.publish_paged_checkpoint(pages);
        }
        if let Some(store_dek) = self.writer.store_dek() {
            let mut plains = BTreeMap::new();
            for tenant in self.live_tenants() {
                let mut body = Vec::new();
                body.extend_from_slice(JOIN_MAGIC);
                body.extend_from_slice(&pages.to_le_bytes());
                self.encode_projection_after_magic_for(&mut body, Some(&tenant))?;
                self.encode_instance_schema_versions_for(&mut body, Some(&tenant))?;
                self.encode_instance_source_versions_for(&mut body, Some(&tenant))?;
                plains.insert(tenant, body);
            }
            let sealed = Self::seal_partitioned(store_dek, self.writer.deks(), pages, plains)?;
            let path = Self::join_map_path(&self.log);
            let tmp = path.with_extension("tmp");
            let mut file = File::create(&tmp).map_err(|e| e.to_string())?;
            file.write_all(&sealed).map_err(|e| e.to_string())?;
            file.sync_data().map_err(|e| e.to_string())?;
            return crate::durable::rename(&tmp, &path);
        }
        let mut body = Vec::new();
        body.extend_from_slice(JOIN_MAGIC);
        body.extend_from_slice(&pages.to_le_bytes());
        self.encode_projection_after_magic(&mut body)?;
        self.encode_instance_schema_versions(&mut body)?;
        self.encode_instance_source_versions_for(&mut body, None)?;
        write_checksummed(&Self::join_map_path(&self.log), &body)
    }

    pub(super) fn persist_paged_checkpoint(&mut self, pages: u32) -> Result<(), String> {
        if self.writer.withheld().is_empty() {
            self.publish_paged_checkpoint(pages)?;
            self.adopt_published_projection(pages)
        } else {
            Ok(())
        }
    }

    /// Encode the live maps into a new page file beside `{log}.joins` and
    /// publish it with one rename. Serving maps stay as they are until
    /// [`Self::adopt_published_projection`].
    pub(super) fn publish_paged_checkpoint(&self, pages: u32) -> Result<(), String> {
        if self.writer.keys().is_some() {
            return Err("serving budget is not available on encrypted stores".into());
        }
        if !self.writer.withheld().is_empty() {
            return Ok(());
        }
        let bytes = crate::paged::encode(
            pages,
            &self.ns,
            &self.identity,
            &self.hidden_props,
            &self.joins,
        )?;
        crate::paged::persist_pages(&Self::join_map_path(&self.log), &bytes)?;
        Ok(())
    }

    pub(super) fn seal_partitioned(
        store_dek: &Dek,
        deks: &std::collections::HashMap<String, Dek>,
        pages: u32,
        plains: BTreeMap<String, Vec<u8>>,
    ) -> Result<Vec<u8>, String> {
        let mut parts = BTreeMap::new();
        for (tenant, body) in plains {
            let dek = deks
                .get(&tenant)
                .ok_or_else(|| format!("missing tenant dek {tenant}"))?;
            let mut checksummed = body.clone();
            checksummed.extend_from_slice(&crc32(&body).to_le_bytes());
            parts.insert(tenant, crate::crypto::seal_blob(dek, pages, &checksummed)?);
        }
        let index = crate::crypto::encode_parts(&parts)?;
        let mut payload = index.clone();
        payload.extend_from_slice(&crc32(&index).to_le_bytes());
        crate::crypto::seal_blob(store_dek, pages, &payload)
    }

    pub(super) fn open_partitioned(
        writer: &LogWriter,
        sealed: &[u8],
    ) -> Result<(u32, Vec<Vec<u8>>), String> {
        let store_dek = writer
            .store_dek()
            .ok_or_else(|| "partitioned snapshot requires keys".to_string())?;
        let (stamp, checksummed) = crate::crypto::open_blob(store_dek, sealed)?;
        if checksummed.len() < 12 {
            return Err("partitioned snapshot too short".into());
        }
        let (index, crc_bytes) = checksummed.split_at(checksummed.len() - 4);
        check_join_crc(index, crc_bytes)?;
        let parts = crate::crypto::decode_parts(index)?;
        let mut opened = Vec::new();
        for (tenant, blob) in parts {
            let Some(dek) = writer.tenant_dek(&tenant) else {
                continue;
            };
            let (_, plain) = crate::crypto::open_blob(dek, &blob)?;
            if plain.len() < 12 {
                return Err("tenant snapshot too short".into());
            }
            let (body, crc_bytes) = plain.split_at(plain.len() - 4);
            check_join_crc(body, crc_bytes)?;
            opened.push(body.to_vec());
        }
        Ok((stamp, opened))
    }

    /// Append the dirty set as one delta frame stamped `pages` and return
    /// the delta file length. Reads the projection only, so the split commit
    /// path writes it while readers continue (#261).
    pub(super) fn write_delta(&self, pages: u32) -> Result<u64, String> {
        let mut ids: Vec<_> = self.dirty.iter().cloned().collect();
        ids.sort();
        let sources: Vec<u64> = ids
            .iter()
            .map(|id| self.identity.get(id).map_or(0, |meta| meta.source_version))
            .collect();
        let sourced = sources.iter().any(|&version| version > 0);
        let mut body = Vec::new();
        body.extend_from_slice(if sourced {
            JOIN_DELTA_MAGIC_SOURCED
        } else {
            JOIN_DELTA_MAGIC
        });
        body.extend_from_slice(&pages.to_le_bytes());
        let n = u32::try_from(ids.len()).map_err(|_| "too many dirty rows".to_string())?;
        body.extend_from_slice(&n.to_le_bytes());
        let mut versions = Vec::with_capacity(ids.len());
        for id in &ids {
            let meta = self
                .identity
                .get(id)
                .ok_or_else(|| "missing dirty identity".to_string())?;
            let (namespace, kind, key) = self.live_strings(*id)?;
            write_str(&mut body, namespace)?;
            write_str(&mut body, kind)?;
            write_str(&mut body, key)?;
            body.extend_from_slice(&meta.gen.to_le_bytes());
            body.push(u8::from(meta.hidden));
            versions.push(meta.schema_version.max(1));
            let joins = self
                .joins
                .get(namespace)
                .ok_or_else(|| "missing namespace joins".to_string())?;
            let props = if meta.hidden {
                self.hidden_props
                    .get(id)
                    .map(|owned| Store::materialize_owned(joins, owned))
                    .unwrap_or_default()
            } else {
                joins.row_props(kind, key)
            };
            let cn = u32::try_from(props.len()).map_err(|_| "too many properties".to_string())?;
            body.extend_from_slice(&cn.to_le_bytes());
            let mut names: Vec<_> = props.keys().cloned().collect();
            names.sort();
            for name in names {
                write_str(&mut body, &name)?;
                write_str(
                    &mut body,
                    props
                        .get(&name)
                        .ok_or_else(|| "missing dirty prop".to_string())?,
                )?;
            }
            write_str(
                &mut body,
                meta.action_id
                    .map(|action| {
                        joins
                            .intern_get(action)
                            .ok_or_else(|| "missing intern action".to_string())
                    })
                    .transpose()?
                    .unwrap_or(""),
            )?;
        }
        for version in versions {
            body.extend_from_slice(&version.to_le_bytes());
        }
        if sourced {
            for version in sources {
                body.extend_from_slice(&version.to_le_bytes());
            }
        }
        let path = Self::join_delta_path(&self.log);
        if path.exists() {
            let len = std::fs::metadata(&path).map_err(|e| e.to_string())?.len();
            if len > self.delta_bytes {
                let file = std::fs::OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .map_err(|e| e.to_string())?;
                file.set_len(self.delta_bytes).map_err(|e| e.to_string())?;
                file.sync_data().map_err(|e| e.to_string())?;
            }
        }
        append_checksummed(&path, &body)?;
        std::fs::metadata(&path)
            .map(|meta| meta.len())
            .map_err(|e| e.to_string())
    }

    pub(super) fn decode_projection_after_magic(cur: &mut &[u8]) -> Result<ProjectionBody, String> {
        let ns_n = read_u32(cur)? as usize;
        let mut all_joins =
            HashMap::with_capacity(bounded_capacity::<(String, JoinMaps)>(ns_n, cur.len()));
        let mut ns = Vec::with_capacity(bounded_capacity::<String>(ns_n, cur.len()));
        let mut identity = HashMap::new();
        let mut hidden_props = HashMap::new();
        for _ in 0..ns_n {
            let namespace = read_str(cur)?;
            if namespace.is_empty() {
                return Err("namespace required".into());
            }
            if all_joins.contains_key(&namespace) {
                return Err(format!("duplicate namespace {namespace}"));
            }
            let ns_id = intern_ns_name(&mut ns, &namespace)?;
            let intern_n = read_u32(cur)? as usize;
            let mut joins = JoinMaps::default();
            joins
                .intern
                .reserve(bounded_capacity::<String>(intern_n, cur.len()));
            for i in 0..intern_n {
                let value = read_str(cur)?;
                joins.intern_ix.insert(value.clone(), i as u32);
                joins.intern.push(value);
            }
            let id_n = read_u32(cur)? as usize;
            for _ in 0..id_n {
                let kind_id = read_u32(cur)?;
                let key_id = read_u32(cur)?;
                let gen = read_u64(cur)?;
                let hidden = take::<1>(cur)?[0] != 0;
                let cn = read_u32(cur)? as usize;
                let mut owned = Vec::with_capacity(bounded_capacity::<(u32, u32)>(cn, cur.len()));
                if joins.intern.get(kind_id as usize).is_none() {
                    return Err("bad intern kind".into());
                }
                if joins.intern.get(key_id as usize).is_none() {
                    return Err("bad intern key".into());
                }
                for _ in 0..cn {
                    let prop_id = read_u32(cur)?;
                    let value_id = read_u32(cur)?;
                    if joins.intern.get(prop_id as usize).is_none() {
                        return Err("bad intern prop".into());
                    }
                    if joins.intern.get(value_id as usize).is_none() {
                        return Err("bad intern value".into());
                    }
                    owned.push((prop_id, value_id));
                }
                let action_intern = read_u32(cur)?;
                let action_id = if action_intern == ACTION_NONE {
                    None
                } else {
                    if joins.intern_get(action_intern).is_none() {
                        return Err("bad intern action".into());
                    }
                    Some(action_intern)
                };
                let id = (ns_id, kind_id, key_id);
                identity.insert(
                    id,
                    LiveMeta {
                        gen,
                        hidden,
                        action_id,
                        schema_version: 1,
                        source_version: 0,
                    },
                );
                if hidden {
                    hidden_props.insert(id, owned);
                } else {
                    joins.insert_visible_ids(kind_id, key_id, owned)?;
                }
            }
            joins.read_measures(cur)?;
            all_joins.insert(namespace, joins);
        }
        Ok((all_joins, ns, identity, hidden_props))
    }

    fn load_checkpoint(path: &Path, writer: &LogWriter) -> Result<Checkpoint, String> {
        let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
        if writer.keys().is_some() && !crate::crypto::is_sealed(&bytes) {
            return Err("encrypted log requires a sealed snapshot".into());
        }
        if crate::paged::is_paged_magic(&bytes) {
            return crate::paged::decode_path(path);
        }
        if crate::crypto::is_sealed(&bytes) || writer.keys().is_some() {
            return Self::decode_projection_bytes(&bytes, writer);
        }
        let body = read_checksummed(path)?;
        let mut loaded = Checkpoint {
            pages: 0,
            joins: HashMap::new(),
            ns: Vec::new(),
            identity: HashMap::new(),
            hidden_props: HashMap::new(),
        };
        Self::merge_join_body(&mut loaded, &body)?;
        Ok(loaded)
    }

    fn decode_projection_bytes(bytes: &[u8], writer: &LogWriter) -> Result<Checkpoint, String> {
        if writer.keys().is_some() && !crate::crypto::is_sealed(bytes) {
            return Err("encrypted log requires a sealed snapshot".into());
        }
        if crate::crypto::is_sealed(bytes) {
            if let Some(dek) = writer.store_dek() {
                if let Ok((_, inner)) = crate::crypto::open_blob(dek, bytes) {
                    if crate::paged::is_paged_magic(&inner) {
                        return Self::checkpoint_from_paged_bytes(&inner);
                    }
                }
            }
            let (pages, slices) = Self::open_partitioned(writer, bytes)?;
            let mut loaded = Checkpoint {
                pages,
                joins: HashMap::new(),
                ns: Vec::new(),
                identity: HashMap::new(),
                hidden_props: HashMap::new(),
            };
            for body in slices {
                Self::merge_join_body(&mut loaded, &body)?;
            }
            return Ok(loaded);
        }
        if crate::paged::is_paged_magic(bytes) {
            return Self::checkpoint_from_paged_bytes(bytes);
        }
        let body = checksummed_body(bytes)?;
        let mut loaded = Checkpoint {
            pages: 0,
            joins: HashMap::new(),
            ns: Vec::new(),
            identity: HashMap::new(),
            hidden_props: HashMap::new(),
        };
        Self::merge_join_body(&mut loaded, body)?;
        Ok(loaded)
    }

    fn checkpoint_from_paged_bytes(bytes: &[u8]) -> Result<Checkpoint, String> {
        let dir = std::env::temp_dir().join(format!(
            "mikura-paged-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let path = dir.join("joins");
        crate::paged::persist_pages(&path, bytes)?;
        let loaded = crate::paged::decode_path(&path);
        let _ = std::fs::remove_dir_all(&dir);
        loaded
    }

    fn merge_join_body(loaded: &mut Checkpoint, body: &[u8]) -> Result<(), String> {
        if body.len() < 12 || (&body[..8] != JOIN_MAGIC && &body[..8] != JOIN_FORMAT_V5) {
            return Err("bad join magic".into());
        }
        let mut cur = &body[8..];
        let pages = read_u32(&mut cur)?;
        if loaded.joins.is_empty() && loaded.identity.is_empty() {
            loaded.pages = pages;
        } else if loaded.pages != pages {
            return Err("tenant snapshot page mismatch".into());
        }
        let (joins, ns, mut identity, hidden_props) =
            Self::decode_projection_after_magic(&mut cur)?;
        if !cur.is_empty() {
            Store::apply_instance_schema_versions(
                &joins,
                &ns,
                &mut identity,
                Store::decode_instance_schema_versions(&mut cur)?,
            );
        }
        Store::apply_instance_source_versions(&mut cur, &joins, &ns, &mut identity)?;
        if !cur.is_empty() {
            return Err("trailing join bytes".into());
        }
        for (namespace, maps) in joins {
            if loaded.joins.contains_key(&namespace) {
                return Err(format!("duplicate namespace {namespace}"));
            }
            loaded.joins.insert(namespace, maps);
        }
        loaded.merge_live(ns, identity, hidden_props);
        Ok(())
    }

    fn apply_delta(&mut self, path: &Path) -> Result<u32, String> {
        let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
        if bytes.len() < 12 {
            return Err("join sidecar too short".into());
        }
        let mut cur = bytes.as_slice();
        let mut pages = None;
        let mut good = 0usize;
        while !cur.is_empty() {
            let before = cur.len();
            match take_delta_frame(&mut cur) {
                Ok(body) => {
                    pages = Some(self.apply_delta_body(body)?);
                    good += before - cur.len();
                }
                Err(err) if pages.is_some() && is_torn_tail(&err) => break,
                Err(err) => return Err(err),
            }
        }
        self.delta_bytes = good as u64;
        let pages = pages.ok_or_else(|| "join sidecar too short".to_string())?;
        self.sidecar_delta_stamp = Some(pages);
        Ok(pages)
    }

    fn apply_delta_body(&mut self, body: &[u8]) -> Result<u32, String> {
        let trailers = delta_frame_trailers(body)?;
        let mut cur = &body[8..];
        let (pages, rows) = read_delta_rows(&mut cur, trailers)?;
        if !cur.is_empty() {
            return Err("trailing join bytes".into());
        }
        for row in rows {
            let action_id = if row.action.is_empty() {
                None
            } else {
                Some(self.joins_for_write(&row.namespace)?.intern(&row.action))
            };
            let schema_namespace = row.namespace.clone();
            let schema_kind = row.kind.clone();
            let schema_key = row.key.clone();
            let id = self.intern_live(&row.namespace, &row.kind, &row.key)?;
            self.install_live(
                id,
                LiveMeta {
                    gen: row.gen,
                    hidden: row.hidden,
                    action_id,
                    schema_version: row.schema_version,
                    source_version: row.source_version,
                },
                row.props,
            )?;
            self.maybe_refresh_schema(&schema_namespace, &schema_kind, &schema_key)?;
        }
        Ok(pages)
    }

    pub(super) fn install_projection(&mut self) -> Result<(), String> {
        let sidecar = Self::join_map_path(&self.log);
        let delta = Self::join_delta_path(&self.log);
        let pages = self.writer.committed_pages();
        let encrypted = self.writer.keys().is_some();
        if encrypted && delta.exists() {
            let _ = std::fs::remove_file(&delta);
        }
        let apply_delta = !encrypted && delta.exists();
        // Superblock `committed_pages` is not proof the file still holds those
        // pages. A matching sidecar or checkpoint must not skip this check.
        let _ = read_records_after_with_keys(&self.log, pages, self.writer.keys())?;
        if sidecar.exists() {
            if self.serving_budget.is_some()
                && !apply_delta
                && self.try_adopt_existing_paged(&sidecar, pages)?
            {
                self.restore_action_catalog(pages)?;
                return Ok(());
            }
            let loaded = Self::load_checkpoint(&sidecar, &self.writer)?;
            if loaded.pages == pages && !apply_delta {
                self.adopt_checkpoint(loaded)?;
                self.restore_action_catalog(pages)?;
                return Ok(());
            }
            if loaded.pages <= pages {
                let loaded_pages = loaded.pages;
                self.adopt_checkpoint(loaded)?;
                let mut from = loaded_pages;
                if apply_delta {
                    let delta_pages = self.apply_delta(&delta)?;
                    if delta_pages == pages {
                        self.restore_action_catalog(pages)?;
                        return Ok(());
                    }
                    if delta_pages > loaded_pages && delta_pages < pages {
                        from = delta_pages;
                    } else {
                        self.replay_from_log()?;
                        self.restore_action_catalog(pages)?;
                        self.has_checkpoint = false;
                        return self.persist_projection();
                    }
                } else if loaded_pages == pages {
                    self.restore_action_catalog(pages)?;
                    return Ok(());
                }
                self.restore_action_catalog(pages)?;
                self.replay_tail(from)?;
                self.has_checkpoint = false;
                return self.persist_projection();
            }
        } else if delta.exists() {
            let _ = std::fs::remove_file(&delta);
        }
        if self.adopt_log_checkpoint(pages)? {
            return Ok(());
        }
        if self.adopt_derived_objects(pages)? {
            return Ok(());
        }
        self.replay_from_log()?;
        self.restore_action_catalog(pages)?;
        self.has_checkpoint = false;
        self.persist_projection()
    }

    /// Snapshot-named checkpoint and projection objects (ADR 0047 §9).
    /// Missing, corrupt, or version-mismatched derived bytes are skipped.
    fn adopt_derived_objects(&mut self, pages: u32) -> Result<bool, String> {
        let projection = self
            .load_named_projection()?
            .filter(|loaded| loaded.pages <= pages);
        let checkpoint = self
            .load_named_checkpoint()?
            .filter(|(loaded, _, _, _)| loaded.pages <= pages);
        let from = if let Some(loaded) = projection {
            let from = loaded.pages;
            self.adopt_checkpoint(loaded)?;
            from
        } else if let Some((loaded, actions, history, _)) = checkpoint {
            let from = loaded.pages;
            self.adopt_checkpoint(loaded)?;
            self.action_commits = actions;
            if let Some(history) = history {
                self.schema_history = history;
                self.schema_history_from_checkpoint = true;
            }
            self.action_commits_from_log = true;
            from
        } else {
            return Ok(false);
        };
        self.restore_action_catalog(from)?;
        if from < pages {
            self.replay_tail(from)?;
            self.has_checkpoint = false;
            self.persist_projection()?;
        }
        Ok(true)
    }

    fn load_named_projection(&self) -> Result<Option<Checkpoint>, String> {
        let key = self.writer.projection_object_key();
        if key.is_empty() || !self.writer.has_object_store() {
            return Ok(None);
        }
        let bytes = match self.writer.get_object(key) {
            Ok(bytes) => bytes,
            Err(error) if crate::objects::object_missing(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        match Self::decode_projection_bytes(&bytes, &self.writer) {
            Ok(loaded)
                if crate::objects::derived_covers(
                    key,
                    self.writer.snapshot_version(),
                    loaded.pages,
                ) =>
            {
                Ok(Some(loaded))
            }
            Ok(_) | Err(_) => Ok(None),
        }
    }

    pub(super) fn adopt_checkpoint(&mut self, loaded: Checkpoint) -> Result<(), String> {
        self.joins = loaded.joins;
        self.ns = loaded.ns;
        self.rebuild_ns_ix();
        self.identity = loaded.identity;
        self.hidden_props = loaded.hidden_props;
        self.has_checkpoint = true;
        self.sidecar_checkpoint_stamp = loaded.pages;
        self.sidecar_delta_stamp = None;
        self.action_commits.clear();
        self.action_commits_from_log = false;
        self.adopt_declared_measures()
    }
}

fn is_torn_tail(err: &str) -> bool {
    err.contains("too short") || err.contains("bad join magic")
}

fn take_delta_frame<'a>(cur: &mut &'a [u8]) -> Result<&'a [u8], String> {
    if cur.len() < 12 {
        return Err("join sidecar too short".into());
    }
    let body_len = delta_frame_body_len(cur)?;
    let total = body_len
        .checked_add(4)
        .ok_or_else(|| "join sidecar too short".to_string())?;
    if cur.len() < total {
        return Err("join sidecar too short".into());
    }
    let (frame, rest) = cur.split_at(total);
    let (body, crc_bytes) = frame.split_at(body_len);
    check_join_crc(body, crc_bytes)?;
    *cur = rest;
    Ok(body)
}

/// Per-row trailers a delta frame carries, by magic.
#[derive(Clone, Copy)]
struct DeltaTrailers {
    /// One schema version u32 per row (ADR 0035).
    versioned: bool,
    /// Then one source version u64 per row (ADR 0056).
    sourced: bool,
}

fn delta_frame_trailers(bytes: &[u8]) -> Result<DeltaTrailers, String> {
    let (versioned, sourced) = match bytes.get(..8) {
        Some(magic) if magic == JOIN_DELTA_MAGIC_SOURCED => (true, true),
        Some(magic) if magic == JOIN_DELTA_MAGIC => (true, false),
        Some(magic) if magic == JOIN_DELTA_MAGIC_V5 => (false, false),
        _ => return Err("bad join magic".into()),
    };
    Ok(DeltaTrailers { versioned, sourced })
}

fn delta_frame_body_len(bytes: &[u8]) -> Result<usize, String> {
    if bytes.len() < 16 {
        return Err("bad join magic".into());
    }
    let trailers = delta_frame_trailers(bytes)?;
    let mut cur = &bytes[8..];
    let (_, n) = skip_delta_rows(&mut cur)?;
    let width = 4 * usize::from(trailers.versioned) + 8 * usize::from(trailers.sourced);
    if width > 0 {
        let trailer = n
            .checked_mul(width)
            .ok_or_else(|| "join sidecar too short".to_string())?;
        if cur.len() < trailer {
            return Err("join sidecar too short".into());
        }
        cur = &cur[trailer..];
    }
    Ok(bytes.len() - cur.len())
}

fn skip_delta_rows(cur: &mut &[u8]) -> Result<(u32, usize), String> {
    let pages = read_u32(cur)?;
    let n = read_u32(cur)? as usize;
    for _ in 0..n {
        let _namespace = read_str(cur)?;
        let _kind = read_str(cur)?;
        let _key = read_str(cur)?;
        let _gen = read_u64(cur)?;
        let _hidden = take::<1>(cur)?;
        let cn = read_u32(cur)? as usize;
        for _ in 0..cn {
            let _name = read_str(cur)?;
            let _value = read_str(cur)?;
        }
        let _action = read_str(cur)?;
    }
    Ok((pages, n))
}

struct DeltaRow {
    namespace: String,
    kind: String,
    key: String,
    gen: u64,
    hidden: bool,
    props: HashMap<String, String>,
    action: String,
    schema_version: u32,
    source_version: u64,
}

fn read_delta_rows(
    cur: &mut &[u8],
    trailers: DeltaTrailers,
) -> Result<(u32, Vec<DeltaRow>), String> {
    let pages = read_u32(cur)?;
    let n = read_u32(cur)? as usize;
    let mut rows = Vec::with_capacity(bounded_capacity::<DeltaRow>(n, cur.len()));
    for _ in 0..n {
        let namespace = read_str(cur)?;
        let kind = read_str(cur)?;
        let key = read_str(cur)?;
        let gen = read_u64(cur)?;
        let hidden = take::<1>(cur)?[0] != 0;
        let cn = read_u32(cur)? as usize;
        let mut props = HashMap::with_capacity(bounded_capacity::<(String, String)>(cn, cur.len()));
        for _ in 0..cn {
            let name = read_str(cur)?;
            let value = read_str(cur)?;
            props.insert(name, value);
        }
        let action = read_str(cur)?;
        rows.push(DeltaRow {
            namespace,
            kind,
            key,
            gen,
            hidden,
            props,
            action,
            schema_version: 1,
            source_version: 0,
        });
    }
    if trailers.versioned {
        for row in &mut rows {
            row.schema_version = read_u32(cur)?;
            if row.schema_version == 0 {
                row.schema_version = 1;
            }
        }
    }
    if trailers.sourced {
        for row in &mut rows {
            row.source_version = read_u64(cur)?;
        }
    }
    Ok((pages, rows))
}

fn intern_ns_name(ns: &mut Vec<String>, name: &str) -> Result<u32, String> {
    if let Some(i) = ns.iter().position(|existing| existing == name) {
        return Ok(i as u32);
    }
    let id = u32::try_from(ns.len()).map_err(|_| "too many namespaces".to_string())?;
    ns.push(name.to_string());
    Ok(id)
}
