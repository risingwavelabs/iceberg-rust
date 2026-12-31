// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::marker::PhantomData;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};

use futures::StreamExt;
use uuid::Uuid;

use super::manifest_filter::FilteredFileRemoval;
use super::snapshot::{DefaultManifestProcess, SnapshotProducer, data_file_identity};
use crate::error::Result;
use crate::spec::{
    DataContentType, DataFile, FormatVersion, ManifestContentType, ManifestEntry, ManifestFile,
    ManifestStatus, Operation, UNASSIGNED_SEQUENCE_NUMBER, is_computed_summary_property,
};
use crate::table::Table;
use crate::transaction::snapshot::SnapshotProduceOperation;
use crate::transaction::{ActionCommit, TransactionAction};

const DEFAULT_MANIFEST_LOAD_CONCURRENCY: usize = 16;

/// Error context key that a commit rejected by [`ReplaceFilesAction::validate_from_snapshot_id`]
/// repeats once per replaced data file that a newer row-level delete applies to.
pub const CONFLICTING_DATA_FILE_CONTEXT_KEY: &str = "conflicting_data_file";

/// Which snapshot [`Operation`] a file replacement records.
///
/// `rewrite_files` and `overwrite_files` differ only in this value
pub(crate) trait ReplaceFilesMode: Send + Sync + 'static {
    const OPERATION: Operation;
    const ENABLE_APPEND_RETRY_REUSE: bool;
}

/// Files were added and removed without changing table data (compaction,
/// changing file format, relocating files).
pub struct Rewrite;

/// Files were added and removed in a logical overwrite.
pub struct Overwrite;

impl ReplaceFilesMode for Rewrite {
    const OPERATION: Operation = Operation::Replace;
    const ENABLE_APPEND_RETRY_REUSE: bool = true;
}

impl ReplaceFilesMode for Overwrite {
    const OPERATION: Operation = Operation::Overwrite;
    const ENABLE_APPEND_RETRY_REUSE: bool = false;
}

/// A blanket `impl<M: ReplaceFilesMode> SnapshotProduceOperation for M` would
/// collide with `impl SnapshotProduceOperation for FastAppendOperation`: the
/// compiler cannot prove `FastAppendOperation` will never implement
/// `ReplaceFilesMode`. This wrapper carries the shared implementation instead.
pub(crate) struct ReplaceFilesOperation<M: ReplaceFilesMode> {
    current_manifests: Option<Vec<ManifestFile>>,
    affected_manifest_paths: Option<HashSet<String>>,
    manifest_load_concurrency: usize,
    deleted_entries: Mutex<Option<Vec<ManifestEntry>>>,
    _mode: PhantomData<M>,
}

impl<M: ReplaceFilesMode> ReplaceFilesOperation<M> {
    pub(crate) fn new() -> Self {
        Self {
            current_manifests: None,
            affected_manifest_paths: None,
            manifest_load_concurrency: DEFAULT_MANIFEST_LOAD_CONCURRENCY,
            deleted_entries: Mutex::new(None),
            _mode: PhantomData,
        }
    }

    fn with_current_manifests(
        current_manifests: Vec<ManifestFile>,
        affected_manifest_paths: Option<HashSet<String>>,
        manifest_load_concurrency: usize,
    ) -> Self {
        Self {
            current_manifests: Some(current_manifests),
            affected_manifest_paths,
            manifest_load_concurrency,
            deleted_entries: Mutex::new(None),
            _mode: PhantomData,
        }
    }

    async fn current_manifests(
        &self,
        snapshot_produce: &SnapshotProducer<'_>,
    ) -> Result<Vec<ManifestFile>> {
        if let Some(manifests) = &self.current_manifests {
            return Ok(manifests.clone());
        }

        let Some(snapshot) = snapshot_produce
            .table
            .metadata()
            .snapshot_for_ref(snapshot_produce.target_branch())
        else {
            return Ok(vec![]);
        };

        Ok(snapshot_produce
            .table
            .manifest_list_reader(snapshot)
            .load()
            .await?
            .entries()
            .to_vec())
    }
}

impl<M: ReplaceFilesMode> SnapshotProduceOperation for ReplaceFilesOperation<M> {
    fn operation(&self) -> Operation {
        M::OPERATION
    }

    async fn delete_entries(
        &self,
        snapshot_produce: &SnapshotProducer<'_>,
    ) -> Result<Vec<ManifestEntry>> {
        if snapshot_produce.removed_data_file_identities.is_empty()
            && snapshot_produce.removed_delete_file_identities.is_empty()
        {
            return Ok(vec![]);
        }

        if let Some(deleted_entries) = self
            .deleted_entries
            .lock()
            .expect("replace-files deleted entries poisoned")
            .as_ref()
            .cloned()
        {
            return Ok(deleted_entries);
        }

        // generate delete manifest entries from removed files
        if snapshot_produce
            .table
            .metadata()
            .snapshot_for_ref(snapshot_produce.target_branch())
            .is_some()
        {
            let gen_manifest_entry = |old_entry: &Arc<ManifestEntry>| {
                let mut entry = old_entry.as_ref().clone();
                entry.status = ManifestStatus::Deleted;
                entry
            };

            let mut deleted_entries = Vec::new();

            for manifest_file in self.current_manifests(snapshot_produce).await? {
                if !snapshot_produce.has_removed_files_for_manifest_type(manifest_file.content) {
                    continue;
                }

                let manifest = manifest_file
                    .load_manifest(snapshot_produce.table.file_io())
                    .await?;

                for entry in manifest.entries() {
                    if entry.is_alive()
                        && entry.content_type() == DataContentType::Data
                        && snapshot_produce
                            .removed_data_file_identities
                            .contains(&data_file_identity(entry.data_file()))
                    {
                        deleted_entries.push(gen_manifest_entry(entry));
                    }

                    if entry.is_alive()
                        && (entry.content_type() == DataContentType::PositionDeletes
                            || entry.content_type() == DataContentType::EqualityDeletes)
                        && snapshot_produce
                            .removed_delete_file_identities
                            .contains(&data_file_identity(entry.data_file()))
                    {
                        deleted_entries.push(gen_manifest_entry(entry));
                    }
                }
            }

            Ok(deleted_entries)
        } else {
            Ok(vec![])
        }
    }

    async fn existing_manifest(
        &self,
        snapshot_produce: &mut SnapshotProducer<'_>,
    ) -> Result<Vec<ManifestFile>> {
        if snapshot_produce
            .table
            .metadata()
            .snapshot_for_ref(snapshot_produce.target_branch())
            .is_none()
        {
            return Ok(vec![]);
        }

        let current_manifests = self.current_manifests(snapshot_produce).await?;

        if snapshot_produce.removed_data_file_identities.is_empty()
            && snapshot_produce.removed_delete_file_identities.is_empty()
        {
            return Ok(current_manifests);
        }

        let mut existing_files = Vec::new();
        let mut deleted_entries = Vec::new();
        let mut delete_survivors: BTreeMap<i32, Vec<ManifestEntry>> = BTreeMap::new();
        let file_io = snapshot_produce.table.file_io().clone();
        let mut manifests =
            futures::stream::iter(current_manifests.into_iter().filter(|manifest| {
                // Drop old deletion-only manifests; retained snapshots keep their references.
                // This commit's deletion entries are written separately.
                manifest.has_added_files() || manifest.has_existing_files()
            }))
            .map(|manifest_file| {
                let file_io = file_io.clone();
                let should_load = snapshot_produce
                    .has_removed_files_for_manifest_type(manifest_file.content)
                    && self
                        .affected_manifest_paths
                        .as_ref()
                        .is_none_or(|paths| paths.contains(&manifest_file.manifest_path));
                async move {
                    let manifest = if should_load {
                        Some(manifest_file.load_manifest(&file_io).await?)
                    } else {
                        None
                    };
                    Result::Ok((manifest_file, manifest))
                }
            })
            .buffered(self.manifest_load_concurrency);

        while let Some(manifest) = manifests.next().await {
            let (manifest_file, manifest) = manifest?;
            let Some(manifest) = manifest else {
                existing_files.push(manifest_file);
                continue;
            };
            let found_deleted_files: HashSet<_> = manifest
                .entries()
                .iter()
                .filter_map(|entry| {
                    let identity = data_file_identity(entry.data_file());
                    if entry.is_alive()
                        && (snapshot_produce
                            .removed_data_file_identities
                            .contains(&identity)
                            || snapshot_produce
                                .removed_delete_file_identities
                                .contains(&identity))
                    {
                        let mut deleted_entry = entry.as_ref().clone();
                        deleted_entry.status = ManifestStatus::Deleted;
                        deleted_entries.push(deleted_entry);
                        Some(identity)
                    } else {
                        None
                    }
                })
                .collect();

            if found_deleted_files.is_empty() {
                existing_files.push(manifest_file.clone());
            } else {
                // Rewrite the manifest file without the deleted data files
                let survives = |entry: &ManifestEntry| {
                    entry.is_alive()
                        && !found_deleted_files.contains(&data_file_identity(entry.data_file()))
                };

                if manifest_file.content == ManifestContentType::Deletes {
                    delete_survivors
                        .entry(manifest_file.partition_spec_id)
                        .or_default()
                        .extend(
                            manifest
                                .entries()
                                .iter()
                                .filter(|entry| survives(entry))
                                .map(|entry| entry.as_ref().clone()),
                        );
                } else if manifest.entries().iter().any(|entry| survives(entry)) {
                    let mut manifest_writer = snapshot_produce.new_manifest_writer(
                        manifest_file.content,
                        manifest_file.partition_spec_id,
                    )?;

                    for entry in manifest.entries() {
                        // Carry survivors forward as `Existing`: `add_entry` would
                        // restamp them as `Added` under the new snapshot and drop
                        // their file sequence number.
                        if survives(entry) {
                            manifest_writer.add_existing_entry(entry.as_ref().clone())?;
                        }
                    }

                    existing_files.push(manifest_writer.write_manifest_file().await?);
                }
            }
        }

        // Delete manifests are never merged by manifest merging, and a commit that replaces
        // deletion vectors usually touches many of them. Rewriting each one separately keeps the
        // delete-manifest count growing with every commit, so every later commit and scan opens
        // more files. Writing the survivors of all touched delete manifests into one manifest per
        // spec writes the same entries but shrinks that count.
        for (partition_spec_id, survivors) in delete_survivors {
            if survivors.is_empty() {
                continue;
            }
            let mut manifest_writer = snapshot_produce
                .new_manifest_writer(ManifestContentType::Deletes, partition_spec_id)?;
            for entry in survivors {
                // Keep survivors `Existing` with their original sequence numbers.
                manifest_writer.add_existing_entry(entry)?;
            }
            existing_files.push(manifest_writer.write_manifest_file().await?);
        }

        *self
            .deleted_entries
            .lock()
            .expect("replace-files deleted entries poisoned") = Some(deleted_entries);

        Ok(existing_files)
    }
}

#[derive(Clone)]
struct PreparedRewriteFiles {
    /// The exact parent manifests whose contents produced `output_manifests`.
    source_manifests: Vec<ManifestFile>,
    output_manifests: Vec<ManifestFile>,
    deleted_entries: Vec<ManifestEntry>,
    /// Delete files the delete filter manager dropped while producing `output_manifests`,
    /// kept so a retry that reuses them still counts the removals in its summary.
    filtered_delete_files: Vec<FilteredFileRemoval>,
    format_version: FormatVersion,
    last_sequence_number: i64,
}

struct RewriteFilesState {
    /// Identity and output artifacts shared by transaction retry attempts.
    commit_uuid: Option<Uuid>,
    proposed_snapshot_id: Option<i64>,
    manifest_counter: Arc<AtomicU64>,
    manifest_list_attempt: i64,
    prepared: Option<PreparedRewriteFiles>,
}

impl Default for RewriteFilesState {
    fn default() -> Self {
        Self {
            commit_uuid: None,
            proposed_snapshot_id: None,
            manifest_counter: Arc::new(AtomicU64::new(0)),
            manifest_list_attempt: 0,
            prepared: None,
        }
    }
}

/// Transaction action that replaces one set of files with another.
///
/// `M` is sealed to [`Rewrite`] and [`Overwrite`] via the [`RewriteFilesAction`] /
/// [`OverwriteFilesAction`] type aliases below; `ReplaceFilesMode` itself stays
/// `pub(crate)` so no other type can be substituted for `M`.
#[allow(private_bounds)]
pub struct ReplaceFilesAction<M: ReplaceFilesMode> {
    // below are properties used to create SnapshotProducer when commit
    commit_uuid: Option<Uuid>,
    snapshot_properties: HashMap<String, String>,
    inherit_parent_snapshot_properties: bool,
    added_data_files: Vec<DataFile>,
    added_delete_files: Vec<DataFile>,
    removed_data_files: Vec<DataFile>,
    removed_delete_files: Vec<DataFile>,
    snapshot_id: Option<i64>,
    new_data_file_sequence_number: Option<i64>,
    delete_file_cleanup_min_data_sequence_number: Option<i64>,
    target_branch: Option<String>,
    enable_delete_filter_manager: bool,
    check_file_existence: bool,
    manifest_load_concurrency: usize,
    starting_snapshot_id: Option<i64>,

    state: Mutex<RewriteFilesState>,

    _mode: PhantomData<M>,
}

/// Rewrites files without changing table data — compaction and friends.
pub type RewriteFilesAction = ReplaceFilesAction<Rewrite>;

/// Rewrites files as a logical overwrite.
///
/// Manifest merging is enabled by default and can be overridden by snapshot properties.
pub type OverwriteFilesAction = ReplaceFilesAction<Overwrite>;

#[allow(private_bounds)]
impl<M: ReplaceFilesMode> ReplaceFilesAction<M> {
    pub fn new() -> Self {
        Self {
            commit_uuid: None,
            snapshot_properties: HashMap::new(),
            inherit_parent_snapshot_properties: false,
            added_data_files: Vec::new(),
            added_delete_files: Vec::new(),
            removed_data_files: Vec::new(),
            removed_delete_files: Vec::new(),
            snapshot_id: None,
            new_data_file_sequence_number: None,
            delete_file_cleanup_min_data_sequence_number: None,
            target_branch: None,
            enable_delete_filter_manager: true,
            check_file_existence: false,
            manifest_load_concurrency: DEFAULT_MANIFEST_LOAD_CONCURRENCY,
            starting_snapshot_id: None,
            state: Mutex::new(RewriteFilesState::default()),
            _mode: PhantomData,
        }
    }

    /// Add data files to the snapshot.
    pub fn add_data_files(mut self, data_files: impl IntoIterator<Item = DataFile>) -> Self {
        for file in data_files {
            match file.content_type() {
                DataContentType::Data => self.added_data_files.push(file),
                DataContentType::PositionDeletes | DataContentType::EqualityDeletes => {
                    self.added_delete_files.push(file)
                }
            }
        }

        self
    }

    /// Add remove files to the snapshot.
    pub fn delete_files(mut self, remove_data_files: impl IntoIterator<Item = DataFile>) -> Self {
        for file in remove_data_files {
            match file.content_type() {
                DataContentType::Data => self.removed_data_files.push(file),
                DataContentType::PositionDeletes | DataContentType::EqualityDeletes => {
                    self.removed_delete_files.push(file)
                }
            }
        }

        self
    }

    /// Set snapshot summary properties.
    pub fn set_snapshot_properties(&mut self, properties: HashMap<String, String>) -> &mut Self {
        self.snapshot_properties = properties;

        self
    }

    /// Set commit UUID for the snapshot.
    pub fn set_commit_uuid(&mut self, commit_uuid: Uuid) -> &mut Self {
        self.commit_uuid = Some(commit_uuid);
        self
    }

    /// Set snapshot id
    pub fn set_snapshot_id(mut self, snapshot_id: i64) -> Self {
        self.snapshot_id = Some(snapshot_id);
        self
    }

    /// Enable or disable filtering obsolete delete entries for this snapshot.
    ///
    /// Filtering is enabled by default so replacing a data file also drops
    /// deletion vectors that can no longer apply to any live file.
    pub fn set_enable_delete_filter_manager(mut self, enable_delete_filter_manager: bool) -> Self {
        self.enable_delete_filter_manager = enable_delete_filter_manager;
        self
    }

    pub fn set_target_branch(mut self, target_branch: String) -> Self {
        self.target_branch = Some(target_branch);
        self
    }

    // If the compaction should use the sequence number of the snapshot at compaction start time for
    // new data files, instead of using the sequence number of the newly produced snapshot.
    // This avoids commit conflicts with updates that add newer equality deletes at a higher sequence number.
    pub fn set_new_data_file_sequence_number(mut self, seq: i64) -> Self {
        self.new_data_file_sequence_number = Some(seq);
        self
    }

    /// Set the minimum data sequence used to retire older delete files.
    ///
    /// If omitted, the minimum sequence from all data manifests is used. An
    /// override must not exceed the data sequence of any live data file to which
    /// an existing delete may apply.
    pub fn set_delete_file_cleanup_min_data_sequence_number(mut self, seq: i64) -> Self {
        self.delete_file_cleanup_min_data_sequence_number = Some(seq);
        self
    }

    pub fn set_check_file_existence(mut self, check: bool) -> Self {
        self.check_file_existence = check;
        self
    }

    /// Validate that no delete file targeting a removed data file was committed after
    /// `snapshot_id`, which should be the snapshot this operation read.
    ///
    /// An operation that rewrites data files materializes the deletes that applied at the snapshot
    /// it read. If a concurrent writer adds deletes for one of the data files being removed, those
    /// deletes are never materialized, and removing the data file retires the new delete file as
    /// dangling — resurrecting the rows it deleted. Setting this makes the commit fail instead, so
    /// the operation can be retried against the current snapshot.
    ///
    /// The check runs on every commit attempt, against the branch head that attempt commits on,
    /// in both rewrite and overwrite mode. It follows Java's `validateNoNewDeletesForDataFiles`:
    ///
    /// - Only deletes with a data sequence number above the starting snapshot's count, on any
    ///   snapshot of the branch after it. Java reads only `overwrite` and `delete` snapshots;
    ///   here, as in iceberg-go, snapshots are not filtered by operation, because
    ///   [`FastAppendAction`](crate::transaction::FastAppendAction) commits delete files as
    ///   `append`.
    /// - A position delete or deletion vector conflicts with the data file it references, by
    ///   `referenced_data_file` or by equal `file_path` bounds. Any other position delete
    ///   conflicts with every removed data file in its partition.
    /// - An equality delete conflicts when it would not apply to the added files, that is
    ///   when its data sequence number is not greater than theirs. With
    ///   [`set_new_data_file_sequence_number`](Self::set_new_data_file_sequence_number) set to the
    ///   sequence number of `snapshot_id`, new equality deletes still apply to added files in the
    ///   removed file's partition spec and do not conflict. A partition-scoped equality delete
    ///   applies only to data files with its spec id and partition, so when an added file uses
    ///   another spec, it conflicts in two cases: it applies to the removed file, or it does not
    ///   apply to the removed file because the spec differs but applies to an added file. Java
    ///   does not check equality deletes when the sequence number is pinned, so it accepts both.
    ///
    /// The commit fails with a non-retryable [`ErrorKind::PreconditionFailed`](crate::ErrorKind::PreconditionFailed) error that repeats
    /// [`CONFLICTING_DATA_FILE_CONTEXT_KEY`] once per conflicting data file.
    ///
    /// # Scope — a same-branch rewrite guard, not a general write-coordination mechanism
    ///
    /// This is a conflict check for one commit against the branch it is committing to. It requires
    /// `snapshot_id` to be an ancestor of that branch's current snapshot, so it is only meaningful
    /// for operations that read and write the *same* branch — ordinary compaction, and a
    /// copy-on-write rewrite performed on its own branch (e.g. an `ingestion` branch), are both
    /// in scope.
    ///
    /// It is **not** a guard for publishing one branch's result into another. A copy-on-write
    /// *publish* step (e.g. fast-forwarding or merging `ingestion` into `main`) is an authoritative
    /// overwrite of the target branch, not a rewrite that read it — the source branch's snapshot is
    /// not an ancestor of the target, so passing it here would either fail the ancestry check for
    /// the wrong reason or, if the check were loosened to allow it, reject valid publishes by
    /// comparing sequence numbers with no relationship to each other. Publish ordering belongs to
    /// the caller (e.g. lease fencing in the orchestrating scheduler), not to this check.
    ///
    /// It is also not a substitute for out-of-band write coordination between multiple writers that
    /// must agree on a commit before either applies it (for example, a combined-commit protocol
    /// between a compactor and an external index maintainer). This only detects a conflict after
    /// the fact, at commit time, for a single actor's own rewrite.
    pub fn validate_from_snapshot_id(mut self, snapshot_id: i64) -> Self {
        self.starting_snapshot_id = Some(snapshot_id);
        self
    }

    /// Set the maximum number of manifest bodies loaded concurrently.
    ///
    /// This limit is currently fully honored only by [`RewriteFilesAction`].
    pub fn set_manifest_load_concurrency(mut self, limit: usize) -> Self {
        assert!(
            limit > 0,
            "manifest load concurrency must be greater than zero"
        );
        self.manifest_load_concurrency = limit;
        self
    }

    async fn current_manifests(&self, table: &Table) -> Result<Vec<ManifestFile>> {
        let target_branch = self
            .target_branch
            .as_deref()
            .unwrap_or(crate::spec::MAIN_BRANCH);
        let Some(snapshot) = table.metadata().snapshot_for_ref(target_branch) else {
            return Ok(vec![]);
        };

        Ok(table
            .manifest_list_reader(snapshot)
            .load()
            .await?
            .entries()
            .to_vec())
    }

    /// Summary properties for a snapshot committed on top of `table`'s target branch.
    fn snapshot_properties(&self, table: &Table) -> HashMap<String, String> {
        if !self.inherit_parent_snapshot_properties {
            return self.snapshot_properties.clone();
        }

        let target_branch = self
            .target_branch
            .as_deref()
            .unwrap_or(crate::spec::MAIN_BRANCH);
        let mut properties: HashMap<String, String> = table
            .metadata()
            .snapshot_for_ref(target_branch)
            .map(|parent| {
                parent
                    .summary()
                    .additional_properties
                    .iter()
                    .filter(|(key, _)| !is_computed_summary_property(key))
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect()
            })
            .unwrap_or_default();
        properties.extend(self.snapshot_properties.clone());
        properties
    }

    fn new_snapshot_producer<'a>(
        &self,
        table: &'a Table,
        commit_uuid: Uuid,
        snapshot_id: Option<i64>,
        manifest_counter: Option<Arc<AtomicU64>>,
    ) -> Result<SnapshotProducer<'a>> {
        let mut snapshot_producer = SnapshotProducer::new(
            table,
            commit_uuid,
            snapshot_id,
            self.snapshot_properties(table),
            self.added_data_files.clone(),
            self.added_delete_files.clone(),
            self.removed_data_files.clone(),
            self.removed_delete_files.clone(),
        );

        if let Some(manifest_counter) = manifest_counter {
            snapshot_producer.set_manifest_counter(manifest_counter);
        }
        if let Some(seq) = self.new_data_file_sequence_number {
            snapshot_producer.set_new_data_file_sequence_number(seq);
        }
        if let Some(seq) = self.delete_file_cleanup_min_data_sequence_number {
            snapshot_producer.set_delete_file_cleanup_min_data_sequence_number(seq);
        }
        if let Some(branch) = &self.target_branch {
            snapshot_producer.set_target_branch(branch.clone());
        }
        if self.enable_delete_filter_manager {
            snapshot_producer.enable_delete_filter_manager(self.manifest_load_concurrency)?;
        }

        Ok(snapshot_producer)
    }

    async fn append_only_delta(
        &self,
        table: &Table,
        prepared: &PreparedRewriteFiles,
        current_manifests: &[ManifestFile],
    ) -> Result<Option<Vec<ManifestFile>>> {
        if table.metadata().format_version() != prepared.format_version {
            return Ok(None);
        }

        let current_by_path: HashMap<&str, &ManifestFile> = current_manifests
            .iter()
            .map(|manifest| (manifest.manifest_path.as_str(), manifest))
            .collect();
        if prepared.source_manifests.iter().any(|source| {
            current_by_path
                .get(source.manifest_path.as_str())
                .is_none_or(|current| *current != source)
        }) {
            return Ok(None);
        }

        let source_paths: HashSet<&str> = prepared
            .source_manifests
            .iter()
            .map(|manifest| manifest.manifest_path.as_str())
            .collect();
        let delta: Vec<ManifestFile> = current_manifests
            .iter()
            .filter(|manifest| !source_paths.contains(manifest.manifest_path.as_str()))
            .cloned()
            .collect();

        // Backdated data requires full preparation. Delete manifests are checked entry by entry
        // below because newer equality and referenced position deletes can be carried forward.
        if delta.iter().any(|manifest| {
            manifest.min_sequence_number == UNASSIGNED_SEQUENCE_NUMBER
                || match manifest.content {
                    ManifestContentType::Data => {
                        manifest.min_sequence_number < prepared.last_sequence_number
                    }
                    ManifestContentType::Deletes => {
                        manifest.min_sequence_number <= prepared.last_sequence_number
                    }
                }
        }) {
            return Ok(None);
        }

        let removed_identities: HashSet<_> = self
            .removed_data_files
            .iter()
            .chain(self.removed_delete_files.iter())
            .map(data_file_identity)
            .collect();
        let removed_data_paths: HashSet<&str> = self
            .removed_data_files
            .iter()
            .map(|file| file.file_path())
            .collect();
        let added_identities: HashSet<_> = self
            .added_data_files
            .iter()
            .chain(self.added_delete_files.iter())
            .map(data_file_identity)
            .collect();

        for manifest_file in &delta {
            let manifest = manifest_file.load_manifest(table.file_io()).await?;
            for entry in manifest.entries() {
                if entry.status() != ManifestStatus::Added {
                    return Ok(None);
                }
                let file = entry.data_file();
                if removed_identities.contains(&data_file_identity(file))
                    || removed_data_paths.contains(file.file_path())
                    || (self.check_file_existence
                        && added_identities.contains(&data_file_identity(file)))
                {
                    return Ok(None);
                }

                if manifest_file.content == ManifestContentType::Deletes {
                    match file.content_type() {
                        DataContentType::EqualityDeletes => {
                            let Some(new_data_sequence_number) = self.new_data_file_sequence_number
                            else {
                                return Ok(None);
                            };
                            if entry.sequence_number().is_none_or(|sequence_number| {
                                sequence_number <= new_data_sequence_number
                            }) {
                                return Ok(None);
                            }
                        }
                        DataContentType::PositionDeletes => {
                            if file.referenced_data_file().is_none_or(|referenced| {
                                removed_data_paths.contains(referenced.as_str())
                            }) {
                                return Ok(None);
                            }
                        }
                        DataContentType::Data => return Ok(None),
                    }
                }
            }
        }

        Ok(Some(delta))
    }
}

/// Snapshot ids on the branch after `starting_snapshot_id`, up to and including `head_id`.
///
/// Like Java's `validationHistory`, the starting snapshot only needs to be reachable through
/// parent ids: it may already be expired.
fn snapshot_ids_after(
    table: &Table,
    head_id: i64,
    starting_snapshot_id: i64,
) -> Result<HashSet<i64>> {
    if head_id == starting_snapshot_id {
        return Ok(HashSet::new());
    }
    let ancestors: Vec<(i64, Option<i64>)> =
        crate::util::snapshot::ancestors_of(&table.metadata_ref(), head_id)
            .map(|snapshot| (snapshot.snapshot_id(), snapshot.parent_snapshot_id()))
            .collect();
    match ancestors
        .iter()
        .position(|(_, parent_id)| *parent_id == Some(starting_snapshot_id))
    {
        Some(last) => Ok(ancestors[..=last].iter().map(|(id, _)| *id).collect()),
        None => Err(crate::Error::new(
            crate::ErrorKind::PreconditionFailed,
            format!(
                "Cannot validate replaced files: starting snapshot {starting_snapshot_id} is not \
                 an ancestor of the target branch head {head_id}"
            ),
        )),
    }
}

/// Whether `entry` is a live delete that a snapshot after the starting snapshot added with a newer
/// data sequence number. Like Java, entries that keep an older sequence number (for example from a
/// rewrite of existing delete files) are not new deletes.
fn is_new_delete(
    entry: &ManifestEntry,
    new_snapshot_ids: &HashSet<i64>,
    starting_sequence_number: i64,
) -> bool {
    entry.is_alive()
        && entry
            .snapshot_id()
            .is_some_and(|id| new_snapshot_ids.contains(&id))
        && entry
            .sequence_number()
            .is_none_or(|sequence_number| sequence_number > starting_sequence_number)
}

/// Paths of `replaced` data files whose rows `delete` would remove differently once they move to
/// the `added` data files. Missing or incompatible metrics count as a possible match.
fn data_files_hit_by_new_delete<'a>(
    replaced: &'a [DataFile],
    added: &[DataFile],
    delete: &ManifestEntry,
    added_data_sequence_number: i64,
) -> Vec<&'a str> {
    let delete_file = delete.data_file();
    let same_partition = |data_file: &DataFile| {
        data_file.partition_spec_id == delete_file.partition_spec_id
            && data_file.partition() == delete_file.partition()
    };
    let is_global = delete_file.partition().fields().is_empty();
    let may_match = |file: &DataFile| {
        crate::delete_file_index::can_contain_eq_deletes_for_file(file, delete_file)
    };
    let applies_to_added_data = delete
        .sequence_number()
        .is_some_and(|sequence_number| sequence_number > added_data_sequence_number);
    let (added_outside_delete_spec, applies_to_some_added_file) = if delete_file.content_type()
        == DataContentType::EqualityDeletes
        && applies_to_added_data
        && !is_global
    {
        (
            added
                .iter()
                .any(|file| file.partition_spec_id != delete_file.partition_spec_id),
            added
                .iter()
                .any(|file| same_partition(file) && may_match(file)),
        )
    } else {
        (false, false)
    };
    let applies = |data_file: &DataFile| match delete_file.content_type() {
        // As in Java's `DeleteFileIndex` and iceberg-go: a delete for one file applies to that
        // path, any other position delete to every data file in its partition, without `file_path`
        // range pruning. Added files have new paths, so a position delete never moves to them.
        DataContentType::PositionDeletes => match delete_file.referenced_data_file().or_else(|| {
            crate::delete_file_index::try_infer_single_referenced_data_file_from_bounds(delete_file)
        }) {
            Some(referenced) => referenced == data_file.file_path(),
            None => same_partition(data_file),
        },
        // An equality delete keeps applying to added data with a lower data sequence number. This
        // gives Java's `ignoreEqualityDeletes` result: no conflict when the added files keep the
        // starting snapshot's sequence number, a conflict when they get a new one. Unlike Java, a
        // pinned rewrite into another partition spec conflicts, because the reader matches a
        // partition-scoped equality delete by spec id: the delete can stop applying to the moved
        // rows, or start applying to them.
        DataContentType::EqualityDeletes => {
            may_match(data_file)
                && match (applies_to_added_data, is_global) {
                    (false, true) => true,
                    (false, false) => same_partition(data_file),
                    (true, true) => false,
                    (true, false) => {
                        (same_partition(data_file) && added_outside_delete_spec)
                            || (data_file.partition_spec_id != delete_file.partition_spec_id
                                && applies_to_some_added_file)
                    }
                }
        }
        DataContentType::Data => false,
    };
    replaced
        .iter()
        .filter(|data_file| applies(data_file))
        .map(DataFile::file_path)
        .collect()
}

#[allow(private_bounds)]
impl<M: ReplaceFilesMode> ReplaceFilesAction<M> {
    /// Fail if a delete added to the target branch after the starting snapshot applies to a
    /// replaced data file (Java `validateNoNewDeletesForDataFiles`).
    ///
    /// Reads only delete manifests in `current_manifests` that were written after the starting
    /// snapshot: any live delete added later is in one of them, including deletes that a later
    /// commit carried into a merged manifest as `Existing`.
    async fn validate_no_new_deletes_for_replaced_files(
        &self,
        table: &Table,
        current_manifests: &[ManifestFile],
    ) -> Result<()> {
        let Some(starting_snapshot_id) = self.starting_snapshot_id else {
            return Ok(());
        };
        if self.removed_data_files.is_empty() {
            return Ok(());
        }
        let target_branch = self
            .target_branch
            .as_deref()
            .unwrap_or(crate::spec::MAIN_BRANCH);
        let Some(head) = table.metadata().snapshot_for_ref(target_branch) else {
            return Err(crate::Error::new(
                crate::ErrorKind::PreconditionFailed,
                format!(
                    "Cannot validate replaced files: target branch {target_branch} has no snapshot"
                ),
            ));
        };
        let new_snapshot_ids = snapshot_ids_after(table, head.snapshot_id(), starting_snapshot_id)?;
        if new_snapshot_ids.is_empty() {
            return Ok(());
        }

        let added_data_sequence_number = self
            .new_data_file_sequence_number
            .unwrap_or_else(|| table.metadata().next_sequence_number());
        // An expired starting snapshot counts every entry as new, as in Java.
        let starting_sequence_number = table
            .metadata()
            .snapshot_by_id(starting_snapshot_id)
            .map_or(0, |snapshot| snapshot.sequence_number());
        let candidate_manifests: Vec<ManifestFile> = current_manifests
            .iter()
            .filter(|manifest| {
                manifest.content == ManifestContentType::Deletes
                    && new_snapshot_ids.contains(&manifest.added_snapshot_id)
                    && (manifest.has_added_files() || manifest.has_existing_files())
            })
            .cloned()
            .collect();
        let file_io = table.file_io().clone();
        let manifests: Vec<_> = futures::stream::iter(candidate_manifests)
            .map(|manifest_file| {
                let file_io = file_io.clone();
                async move { manifest_file.load_manifest(&file_io).await }
            })
            .buffer_unordered(self.manifest_load_concurrency)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<_>>()?;

        let conflicting_paths: std::collections::BTreeSet<&str> = manifests
            .iter()
            .flat_map(|manifest| manifest.entries())
            .filter(|entry| is_new_delete(entry, &new_snapshot_ids, starting_sequence_number))
            .flat_map(|entry| {
                data_files_hit_by_new_delete(
                    &self.removed_data_files,
                    &self.added_data_files,
                    entry,
                    added_data_sequence_number,
                )
            })
            .collect();
        if conflicting_paths.is_empty() {
            return Ok(());
        }

        let error = crate::Error::new(
            crate::ErrorKind::PreconditionFailed,
            format!(
                "Cannot commit: row-level deletes added after starting snapshot \
                 {starting_snapshot_id} apply to {} replaced data files",
                conflicting_paths.len()
            ),
        )
        .with_retryable(false)
        .with_context("starting snapshot id", starting_snapshot_id.to_string());
        Err(conflicting_paths.into_iter().fold(error, |error, path| {
            error.with_context(CONFLICTING_DATA_FILE_CONTEXT_KEY, path)
        }))
    }
}

impl ReplaceFilesAction<Rewrite> {
    /// Copy the custom summary properties of the target branch head onto the new snapshot.
    ///
    /// The head is read every time the action is applied, including transaction retries that
    /// rebase onto a newer head, so the values always come from the snapshot that becomes this
    /// commit's parent. A rewrite leaves table data unchanged, so writer-owned markers on the
    /// parent, such as a commit watermark, still describe the new snapshot. Properties computed
    /// by snapshot production (`added-*`, `total-*`, partition summaries) are not copied, and
    /// properties from [`Self::set_snapshot_properties`] take precedence.
    pub fn set_inherit_parent_snapshot_properties(mut self, inherit: bool) -> Self {
        self.inherit_parent_snapshot_properties = inherit;
        self
    }
}

#[async_trait::async_trait]
impl<M: ReplaceFilesMode> TransactionAction for ReplaceFilesAction<M> {
    async fn commit(self: Arc<Self>, table: &Table) -> Result<ActionCommit> {
        if let Some(snapshot_id) = self.snapshot_id
            && table.metadata().snapshot_by_id(snapshot_id).is_some()
        {
            return Err(crate::Error::new(
                crate::ErrorKind::DataInvalid,
                format!("Snapshot id {snapshot_id} already exists"),
            ));
        }

        if let Some(sequence_number) = self.new_data_file_sequence_number {
            let next_sequence_number = table.metadata().next_sequence_number();
            if sequence_number < 0 || sequence_number > next_sequence_number {
                return Err(crate::Error::new(
                    crate::ErrorKind::DataInvalid,
                    format!(
                        "New data file sequence number {sequence_number} must be between 0 and \
                         the new snapshot sequence number {next_sequence_number}"
                    ),
                ));
            }
        }

        if let Some(sequence_number) = self.delete_file_cleanup_min_data_sequence_number {
            let last_sequence_number = table.metadata().last_sequence_number();
            if sequence_number < 0 || sequence_number > last_sequence_number {
                return Err(crate::Error::new(
                    crate::ErrorKind::DataInvalid,
                    format!(
                        "Delete file cleanup minimum data sequence number {sequence_number} must \
                         be between 0 and the table's last sequence number {last_sequence_number}"
                    ),
                ));
            }

            if !self.added_data_files.is_empty() {
                let added_data_sequence_number = self
                    .new_data_file_sequence_number
                    .unwrap_or(last_sequence_number);
                if sequence_number > added_data_sequence_number {
                    return Err(crate::Error::new(
                        crate::ErrorKind::DataInvalid,
                        format!(
                            "Delete file cleanup minimum data sequence number {sequence_number} \
                             must not exceed the added data file sequence number \
                             {added_data_sequence_number}"
                        ),
                    ));
                }
            }
        }

        if !M::ENABLE_APPEND_RETRY_REUSE {
            // TODO: Propagate manifest_load_concurrency through overwrite validation and manifest
            // processing instead of using their independent defaults.
            let snapshot_producer = self.new_snapshot_producer(
                table,
                self.commit_uuid.unwrap_or_else(Uuid::now_v7),
                self.snapshot_id,
                None,
            )?;
            snapshot_producer.validate_added_files(&self.added_data_files)?;
            snapshot_producer.validate_added_files(&self.added_delete_files)?;
            if self.check_file_existence {
                snapshot_producer.validate_data_file_changes().await?;
            }
            if self.starting_snapshot_id.is_some() {
                let current_manifests = self.current_manifests(table).await?;
                self.validate_no_new_deletes_for_replaced_files(table, &current_manifests)
                    .await?;
            }
            return snapshot_producer
                .commit(ReplaceFilesOperation::<M>::new(), DefaultManifestProcess)
                .await;
        }

        let (commit_uuid, proposed_snapshot_id, manifest_counter, prepared, manifest_list_attempt) = {
            let mut state = self.state.lock().expect("rewrite-files state poisoned");
            let commit_uuid = self
                .commit_uuid
                .or(state.commit_uuid)
                .unwrap_or_else(Uuid::now_v7);
            state.commit_uuid = Some(commit_uuid);
            let manifest_list_attempt = state.manifest_list_attempt;
            state.manifest_list_attempt += 1;
            (
                commit_uuid,
                self.snapshot_id.or(state.proposed_snapshot_id),
                Arc::clone(&state.manifest_counter),
                state.prepared.clone(),
                manifest_list_attempt,
            )
        };

        let mut snapshot_producer = self.new_snapshot_producer(
            table,
            commit_uuid,
            proposed_snapshot_id,
            Some(manifest_counter),
        )?;
        {
            let mut state = self.state.lock().expect("rewrite-files state poisoned");
            state.proposed_snapshot_id = Some(snapshot_producer.snapshot_id());
        }

        snapshot_producer.validate_added_files(&self.added_data_files)?;
        snapshot_producer.validate_added_files(&self.added_delete_files)?;

        let current_manifests = self.current_manifests(table).await?;
        // Runs on every attempt because each attempt can rebase onto a newer head.
        self.validate_no_new_deletes_for_replaced_files(table, &current_manifests)
            .await?;
        let is_retry = prepared.is_some();

        if let Some(prepared) = prepared
            && let Some(delta) = self
                .append_only_delta(table, &prepared, &current_manifests)
                .await?
        {
            snapshot_producer.set_actual_deleted_entries(prepared.deleted_entries.clone());
            let summary = snapshot_producer
                .prepare_summary(
                    &ReplaceFilesOperation::<M>::new(),
                    &prepared.filtered_delete_files,
                )
                .map_err(|err| {
                    crate::Error::new(
                        crate::ErrorKind::Unexpected,
                        "Failed to create snapshot summary.",
                    )
                    .with_source(err)
                })?;
            let mut output_manifests = prepared.output_manifests;
            output_manifests.extend(delta);
            {
                let mut state = self.state.lock().expect("rewrite-files state poisoned");
                state.prepared = Some(PreparedRewriteFiles {
                    source_manifests: current_manifests,
                    output_manifests: output_manifests.clone(),
                    deleted_entries: prepared.deleted_entries,
                    filtered_delete_files: prepared.filtered_delete_files,
                    format_version: table.metadata().format_version(),
                    last_sequence_number: table.metadata().last_sequence_number(),
                });
            }
            return snapshot_producer
                .commit_prepared(output_manifests, summary, manifest_list_attempt)
                .await;
        }

        // A cache-invalidating retry must prove that every planned input still
        // exists before it can safely add the already-produced replacement.
        let affected_manifest_paths = if self.check_file_existence {
            Some(
                snapshot_producer
                    .validate_data_file_changes_with_manifests(
                        &current_manifests,
                        self.manifest_load_concurrency,
                    )
                    .await?,
            )
        } else if is_retry {
            Some(
                snapshot_producer
                    .validate_removed_data_files_with_manifests(
                        &current_manifests,
                        self.manifest_load_concurrency,
                    )
                    .await?,
            )
        } else {
            None
        };
        let operation = ReplaceFilesOperation::<M>::with_current_manifests(
            current_manifests.clone(),
            affected_manifest_paths,
            self.manifest_load_concurrency,
        );
        // Manifests must be prepared before summary because `prepare_summary`
        // requires `actual_deleted_entries` populated by `prepare_manifests` to
        // accurately record deleted files and row counts (including duplicate entries).
        let output_manifests = snapshot_producer
            .prepare_manifests(&operation, &DefaultManifestProcess)
            .await?;
        let filtered_delete_files = snapshot_producer.filtered_delete_files(&output_manifests);
        let summary = snapshot_producer
            .prepare_summary(&operation, &filtered_delete_files)
            .map_err(|err| {
                crate::Error::new(
                    crate::ErrorKind::Unexpected,
                    "Failed to create snapshot summary.",
                )
                .with_source(err)
            })?;
        {
            let mut state = self.state.lock().expect("rewrite-files state poisoned");
            state.prepared = Some(PreparedRewriteFiles {
                source_manifests: current_manifests,
                output_manifests: output_manifests.clone(),
                deleted_entries: snapshot_producer
                    .actual_deleted_entries()
                    .map(|e| e.to_vec())
                    .unwrap_or_default(),
                filtered_delete_files,
                format_version: table.metadata().format_version(),
                last_sequence_number: table.metadata().last_sequence_number(),
            });
        }

        snapshot_producer
            .commit_prepared(output_manifests, summary, manifest_list_attempt)
            .await
    }
}

impl<M: ReplaceFilesMode> Default for ReplaceFilesAction<M> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};

    use uuid::Uuid;

    use super::{
        Overwrite, PreparedRewriteFiles, ReplaceFilesMode, ReplaceFilesOperation, Rewrite,
    };
    use crate::catalog::MockCatalog;
    use crate::memory::tests::new_memory_catalog;
    use crate::spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, Literal,
        MAIN_BRANCH, ManifestContentType, ManifestEntry, ManifestFile, ManifestListWriter,
        ManifestStatus, ManifestWriterBuilder, NestedField, Operation, PrimitiveType, Schema,
        Snapshot, SnapshotRef, SnapshotReference, SnapshotRetention, Struct, Summary,
        TableProperties, Type, UnboundPartitionSpec,
    };
    use crate::table::Table;
    #[cfg(feature = "encryption")]
    use crate::test_utils::make_encrypted_table;
    use crate::transaction::snapshot::{SnapshotProduceOperation, SnapshotProducer};
    use crate::transaction::tests::{
        PARENT_SEQUENCE_NUMBER, PARENT_SNAPSHOT_ID, REMOVED_DELETE_FILE, RETAINED_DELETE_FILE,
        make_v2_minimal_table, make_v2_table_with_delete_manifest, make_v3_minimal_table,
        make_v3_minimal_table_in_catalog, position_delete_file,
    };
    use crate::transaction::{ApplyTransactionAction, Transaction, TransactionAction};
    use crate::{Error, ErrorKind, TableRequirement, TableUpdate};

    fn retry_test_table() -> Table {
        let base = make_v2_minimal_table();
        let metadata_location =
            "memory:///test/location/metadata/1-00000000-0000-0000-0000-000000000001.metadata.json";
        let metadata = base
            .metadata()
            .clone()
            .into_builder(Some(metadata_location.to_string()))
            .set_location("memory:///test/location".to_string())
            .set_properties(HashMap::from([
                ("commit.retry.min-wait-ms".to_string(), "1".to_string()),
                ("commit.retry.max-wait-ms".to_string(), "1".to_string()),
                (
                    "commit.retry.total-timeout-ms".to_string(),
                    "1000".to_string(),
                ),
                ("commit.retry.num-retries".to_string(), "2".to_string()),
            ]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        base.with_metadata(Arc::new(metadata))
            .with_metadata_location(metadata_location.to_string())
    }

    fn retry_test_data_file(path: &str) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(10)
            .partition_spec_id(0)
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap()
    }

    fn retry_test_equality_delete_file(path: &str) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::EqualityDeletes)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(0)
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .equality_ids(Some(vec![1]))
            .build()
            .unwrap()
    }

    fn retry_test_position_delete_file(path: &str, referenced_data_file: Option<&str>) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(0)
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .referenced_data_file(referenced_data_file.map(str::to_string))
            .build()
            .unwrap()
    }

    async fn write_retry_test_manifest(
        table: &Table,
        path: &str,
        snapshot_id: i64,
        sequence_number: i64,
        files: Vec<DataFile>,
    ) -> ManifestFile {
        let mut writer = ManifestWriterBuilder::new(
            table.file_io().new_output(path).unwrap(),
            Some(snapshot_id),
            table.metadata().current_schema().clone(),
            table.metadata().default_partition_spec().as_ref().clone(),
        )
        .build_v2_data();
        for file in files {
            writer
                .add_existing_file(file, snapshot_id, sequence_number, Some(sequence_number))
                .unwrap();
        }
        let mut manifest = writer.write_manifest_file().await.unwrap();
        manifest.sequence_number = sequence_number;
        manifest.min_sequence_number = sequence_number;
        manifest
    }

    async fn write_retry_test_added_manifest(
        table: &Table,
        path: &str,
        snapshot_id: i64,
        sequence_number: i64,
        file: DataFile,
    ) -> ManifestFile {
        let mut writer = ManifestWriterBuilder::new(
            table.file_io().new_output(path).unwrap(),
            Some(snapshot_id),
            table.metadata().current_schema().clone(),
            table.metadata().default_partition_spec().as_ref().clone(),
        )
        .build_v2_data();
        writer.add_file(file, sequence_number).unwrap();
        let mut manifest = writer.write_manifest_file().await.unwrap();
        manifest.sequence_number = sequence_number;
        manifest.min_sequence_number = sequence_number;
        manifest
    }

    async fn write_retry_test_added_delete_manifest(
        table: &Table,
        path: &str,
        snapshot_id: i64,
        sequence_number: i64,
        file: DataFile,
    ) -> ManifestFile {
        let mut writer = ManifestWriterBuilder::new(
            table.file_io().new_output(path).unwrap(),
            Some(snapshot_id),
            table.metadata().current_schema().clone(),
            table.metadata().default_partition_spec().as_ref().clone(),
        )
        .build_v2_deletes();
        writer.add_file(file, sequence_number).unwrap();
        let mut manifest = writer.write_manifest_file().await.unwrap();
        manifest.sequence_number = sequence_number;
        manifest.min_sequence_number = sequence_number;
        manifest
    }

    async fn write_retry_test_snapshot(
        table: &Table,
        path: &str,
        snapshot_id: i64,
        sequence_number: i64,
        parent_snapshot_id: Option<i64>,
        manifests: Vec<ManifestFile>,
        total_data_files: usize,
    ) -> Snapshot {
        let mut writer = ManifestListWriter::v2(
            table
                .file_io()
                .new_output(path)
                .unwrap()
                .writer()
                .await
                .unwrap(),
            snapshot_id,
            parent_snapshot_id,
            sequence_number,
        );
        writer.add_manifests(manifests.into_iter()).unwrap();
        writer.close().await.unwrap();

        Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(parent_snapshot_id)
            .with_timestamp_ms(table.metadata().last_updated_ms() + snapshot_id)
            .with_sequence_number(sequence_number)
            .with_schema_id(0)
            .with_manifest_list(path)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from([
                    ("total-data-files".to_string(), total_data_files.to_string()),
                    (
                        "total-records".to_string(),
                        (total_data_files * 10).to_string(),
                    ),
                    (
                        "total-files-size".to_string(),
                        (total_data_files * 100).to_string(),
                    ),
                ]),
            })
            .build()
    }

    fn retry_test_table_at_snapshot(base: &Table, snapshot: Snapshot) -> Table {
        let snapshot_id = snapshot.snapshot_id();
        let metadata_location = format!(
            "memory:///test/location/metadata/{snapshot_id}-00000000-0000-0000-0000-000000000001.metadata.json"
        );
        let metadata = base
            .metadata()
            .clone()
            .into_builder(Some(metadata_location.clone()))
            .add_snapshot(snapshot)
            .unwrap()
            .set_ref(
                MAIN_BRANCH,
                SnapshotReference::new(snapshot_id, SnapshotRetention::branch(None, None, None)),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        base.clone()
            .with_metadata(Arc::new(metadata))
            .with_metadata_location(metadata_location)
    }

    fn committed_snapshot(mut commit: crate::transaction::ActionCommit) -> Snapshot {
        commit
            .take_updates()
            .into_iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .expect("replace-files commit should add a snapshot")
    }

    async fn live_data_file_paths(table: &Table, snapshot: &Snapshot) -> Vec<String> {
        let manifest_list = table
            .manifest_list_reader(&SnapshotRef::new(snapshot.clone()))
            .load()
            .await
            .unwrap();
        let mut paths = Vec::new();
        for manifest_file in manifest_list
            .entries()
            .iter()
            .filter(|manifest| manifest.content == ManifestContentType::Data)
        {
            paths.extend(
                manifest_file
                    .load_manifest(table.file_io())
                    .await
                    .unwrap()
                    .entries()
                    .iter()
                    .filter(|entry| entry.is_alive())
                    .map(|entry| entry.data_file().file_path().to_string()),
            );
        }
        paths.sort_unstable();
        paths
    }

    async fn delete_file_statuses(table: &Table, snapshot: &Snapshot) -> Vec<ManifestStatus> {
        let manifest_list = table
            .manifest_list_reader(&SnapshotRef::new(snapshot.clone()))
            .load()
            .await
            .unwrap();
        let mut statuses = Vec::new();
        for manifest_file in manifest_list
            .entries()
            .iter()
            .filter(|manifest| manifest.content == ManifestContentType::Deletes)
        {
            statuses.extend(
                manifest_file
                    .load_manifest(table.file_io())
                    .await
                    .unwrap()
                    .entries()
                    .iter()
                    .map(|entry| entry.status()),
            );
        }
        statuses
    }

    async fn write_retry_test_delete_manifest(
        table: &Table,
        path: &str,
        snapshot_id: i64,
        sequence_number: i64,
        files: Vec<DataFile>,
    ) -> ManifestFile {
        let mut writer = ManifestWriterBuilder::new(
            table.file_io().new_output(path).unwrap(),
            Some(snapshot_id),
            table.metadata().current_schema().clone(),
            table.metadata().default_partition_spec().as_ref().clone(),
        )
        .build_v2_deletes();
        for file in files {
            writer
                .add_existing_file(file, snapshot_id, sequence_number, Some(sequence_number))
                .unwrap();
        }
        let mut manifest = writer.write_manifest_file().await.unwrap();
        manifest.sequence_number = sequence_number;
        manifest.min_sequence_number = sequence_number;
        manifest
    }

    #[tokio::test]
    async fn test_replace_merges_survivors_of_touched_delete_manifests() {
        let base = retry_test_table();
        let mut manifests = Vec::new();
        let mut removed = Vec::new();
        for (index, sequence_number) in [(1, 1), (2, 2)] {
            let replaced = retry_test_position_delete_file(
                &format!("test/merge-replaced-{index}.parquet"),
                Some("test/data.parquet"),
            );
            let retained = retry_test_position_delete_file(
                &format!("test/merge-retained-{index}.parquet"),
                Some("test/data.parquet"),
            );
            manifests.push(
                write_retry_test_delete_manifest(
                    &base,
                    &format!("memory:///test/location/metadata/merge-deletes-{index}.avro"),
                    100 + index,
                    sequence_number,
                    vec![replaced.clone(), retained],
                )
                .await,
            );
            removed.push(replaced);
        }
        let untouched = write_retry_test_delete_manifest(
            &base,
            "memory:///test/location/metadata/merge-deletes-untouched.avro",
            103,
            3,
            vec![retry_test_position_delete_file(
                "test/merge-untouched.parquet",
                Some("test/data.parquet"),
            )],
        )
        .await;
        manifests.push(untouched.clone());
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/merge-deletes-list.avro",
            103,
            3,
            None,
            manifests.clone(),
            0,
        )
        .await;
        let table = retry_test_table_at_snapshot(&base, snapshot);
        let mut producer = SnapshotProducer::new(
            &table,
            Uuid::now_v7(),
            None,
            HashMap::new(),
            vec![],
            vec![],
            vec![],
            removed,
        );

        let existing =
            ReplaceFilesOperation::<Overwrite>::with_current_manifests(manifests, None, 2)
                .existing_manifest(&mut producer)
                .await
                .unwrap();

        assert_eq!(existing.len(), 2, "touched delete manifests merge into one");
        assert_eq!(existing[0], untouched);
        let merged = &existing[1];
        assert_eq!(merged.content, ManifestContentType::Deletes);
        assert_eq!(merged.min_sequence_number, 1);
        let merged = merged.load_manifest(table.file_io()).await.unwrap();
        let survivors: Vec<_> = merged
            .entries()
            .iter()
            .map(|entry| {
                (
                    entry.data_file().file_path(),
                    entry.status(),
                    entry.snapshot_id(),
                    entry.sequence_number(),
                    entry.file_sequence_number,
                )
            })
            .collect();
        assert_eq!(survivors, vec![
            (
                "test/merge-retained-1.parquet",
                ManifestStatus::Existing,
                Some(101),
                Some(1),
                Some(1)
            ),
            (
                "test/merge-retained-2.parquet",
                ManifestStatus::Existing,
                Some(102),
                Some(2),
                Some(2)
            ),
        ]);
    }

    #[test]
    fn test_modes_map_to_their_operations() {
        assert_eq!(Rewrite::OPERATION, Operation::Replace);
        assert_eq!(Overwrite::OPERATION, Operation::Overwrite);
        assert_eq!(
            ReplaceFilesOperation::<Rewrite>::new().operation(),
            Operation::Replace
        );
        assert_eq!(
            ReplaceFilesOperation::<Overwrite>::new().operation(),
            Operation::Overwrite
        );
    }

    #[tokio::test]
    async fn test_rewrite_files_reuses_prepared_manifests_after_multiple_appends() {
        // S101 contains the files selected for compaction.
        let base = retry_test_table();
        let removed = retry_test_data_file("test/removed.parquet");
        let retained = retry_test_data_file("test/retained.parquet");
        let replacement = retry_test_data_file("test/replacement.parquet");
        let original_manifest_path = "memory:///test/location/metadata/original.avro";
        let original_manifest =
            write_retry_test_manifest(&base, original_manifest_path, 101, 1, vec![
                removed.clone(),
                retained,
            ])
            .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-101.avro",
            101,
            1,
            None,
            vec![original_manifest.clone()],
            2,
        )
        .await;
        let table_v1 = retry_test_table_at_snapshot(&base, snapshot);

        // The first action invocation prepares and caches all replacement manifests.
        let action = Arc::new(
            Transaction::new(&table_v1)
                .rewrite_files()
                .set_check_file_existence(true)
                .delete_files([removed])
                .add_data_files([replacement]),
        );
        let first_snapshot =
            committed_snapshot(Arc::clone(&action).commit(&table_v1).await.unwrap());
        let first_output_paths = {
            let state = action.state.lock().unwrap();
            state
                .prepared
                .as_ref()
                .unwrap()
                .output_manifests
                .iter()
                .map(|manifest| manifest.manifest_path.clone())
                .collect::<HashSet<_>>()
        };

        // S102 advances the table with an independent data append only.
        let appended_file = retry_test_data_file("test/appended.parquet");
        let appended_manifest = write_retry_test_added_manifest(
            &base,
            "memory:///test/location/metadata/appended.avro",
            102,
            2,
            appended_file,
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &table_v1,
            "memory:///test/location/metadata/list-102.avro",
            102,
            2,
            Some(101),
            vec![original_manifest.clone(), appended_manifest.clone()],
            3,
        )
        .await;
        let table_v2 = retry_test_table_at_snapshot(&table_v1, snapshot);

        // A reusable retry must not open any original manifest body. Removing it
        // makes an accidental full scan fail while leaving its list entry intact.
        table_v2
            .file_io()
            .delete(original_manifest_path)
            .await
            .unwrap();
        let second_snapshot =
            committed_snapshot(Arc::clone(&action).commit(&table_v2).await.unwrap());

        // The retry rebases the same proposed snapshot onto S102 with a new manifest list.
        assert_eq!(second_snapshot.snapshot_id(), first_snapshot.snapshot_id());
        assert_eq!(second_snapshot.parent_snapshot_id(), Some(102));
        assert_eq!(second_snapshot.sequence_number(), 3);
        assert_ne!(
            second_snapshot.manifest_list(),
            first_snapshot.manifest_list()
        );

        let second_manifest_list = table_v2
            .manifest_list_reader(&SnapshotRef::new(second_snapshot.clone()))
            .load()
            .await
            .unwrap();
        let second_paths = second_manifest_list
            .entries()
            .iter()
            .map(|manifest| manifest.manifest_path.clone())
            .collect::<HashSet<_>>();

        // Cached rewrite output is preserved and the concurrent append is carried forward.
        assert!(first_output_paths.is_subset(&second_paths));
        assert!(second_paths.contains(&appended_manifest.manifest_path));
        assert_eq!(second_paths.len(), first_output_paths.len() + 1);

        // S103 adds another independent manifest after the first rebase.
        let second_appended_manifest = write_retry_test_added_manifest(
            &base,
            "memory:///test/location/metadata/second-appended.avro",
            103,
            3,
            retry_test_data_file("test/second-appended.parquet"),
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &table_v2,
            "memory:///test/location/metadata/list-103.avro",
            103,
            3,
            Some(102),
            vec![
                original_manifest,
                appended_manifest.clone(),
                second_appended_manifest.clone(),
            ],
            4,
        )
        .await;
        let table_v3 = retry_test_table_at_snapshot(&table_v2, snapshot);
        let third_snapshot =
            committed_snapshot(Arc::clone(&action).commit(&table_v3).await.unwrap());

        assert_eq!(third_snapshot.snapshot_id(), first_snapshot.snapshot_id());
        assert_eq!(third_snapshot.parent_snapshot_id(), Some(103));
        assert_eq!(third_snapshot.sequence_number(), 4);
        assert_ne!(
            third_snapshot.manifest_list(),
            second_snapshot.manifest_list()
        );

        let third_manifest_list = table_v3
            .manifest_list_reader(&SnapshotRef::new(third_snapshot.clone()))
            .load()
            .await
            .unwrap();
        let third_paths = third_manifest_list
            .entries()
            .iter()
            .map(|manifest| manifest.manifest_path.clone())
            .collect::<HashSet<_>>();
        assert!(first_output_paths.is_subset(&third_paths));
        assert!(third_paths.contains(&appended_manifest.manifest_path));
        assert!(third_paths.contains(&second_appended_manifest.manifest_path));
        assert_eq!(third_paths.len(), first_output_paths.len() + 2);
        assert_eq!(
            live_data_file_paths(&table_v3, &third_snapshot).await,
            vec![
                "test/appended.parquet".to_string(),
                "test/replacement.parquet".to_string(),
                "test/retained.parquet".to_string(),
                "test/second-appended.parquet".to_string(),
            ]
        );
        assert_eq!(
            third_snapshot
                .summary()
                .additional_properties
                .get("total-data-files"),
            Some(&"4".to_string())
        );
        assert_eq!(
            third_snapshot
                .summary()
                .additional_properties
                .get("total-records"),
            Some(&"40".to_string())
        );
        assert_eq!(
            third_snapshot
                .summary()
                .additional_properties
                .get("total-files-size"),
            Some(&"400".to_string())
        );
    }

    fn with_summary_properties<const N: usize>(
        snapshot: Snapshot,
        properties: [(&str, &str); N],
    ) -> Snapshot {
        let mut summary = snapshot.summary().clone();
        summary
            .additional_properties
            .extend(properties.map(|(key, value)| (key.to_string(), value.to_string())));
        Snapshot::builder()
            .with_snapshot_id(snapshot.snapshot_id())
            .with_parent_snapshot_id(snapshot.parent_snapshot_id())
            .with_timestamp_ms(snapshot.timestamp_ms())
            .with_sequence_number(snapshot.sequence_number())
            .with_schema_id(0)
            .with_manifest_list(snapshot.manifest_list())
            .with_summary(summary)
            .build()
    }

    #[tokio::test]
    async fn test_rewrite_files_inherits_parent_snapshot_properties_on_rebase() {
        // S401 holds the planned file and a writer marker plus a stale per-commit metric.
        let base = retry_test_table();
        let removed = retry_test_data_file("test/inherit-removed.parquet");
        let replacement = retry_test_data_file("test/inherit-replacement.parquet");
        let original_manifest = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/inherit-original.avro",
            401,
            1,
            vec![removed.clone()],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/inherit-list-401.avro",
            401,
            1,
            None,
            vec![original_manifest.clone()],
            1,
        )
        .await;
        let snapshot = with_summary_properties(snapshot, [
            ("writer.watermark", "41"),
            ("added-equality-deletes", "5"),
        ]);
        let table_v1 = retry_test_table_at_snapshot(&base, snapshot);

        let mut action = Transaction::new(&table_v1)
            .rewrite_files()
            .set_inherit_parent_snapshot_properties(true)
            .delete_files([removed])
            .add_data_files([replacement]);
        action.set_snapshot_properties(HashMap::from([(
            "rewrite.job".to_string(),
            "j1".to_string(),
        )]));
        let action = Arc::new(action);

        let first = committed_snapshot(Arc::clone(&action).commit(&table_v1).await.unwrap());
        let properties = &first.summary().additional_properties;
        assert_eq!(
            properties.get("writer.watermark").map(String::as_str),
            Some("41")
        );
        assert_eq!(
            properties.get("rewrite.job").map(String::as_str),
            Some("j1")
        );
        assert!(!properties.contains_key("added-equality-deletes"));

        // S402 appends with a newer marker before the commit lands; the retry rebases onto it.
        let appended_manifest = write_retry_test_added_manifest(
            &base,
            "memory:///test/location/metadata/inherit-appended.avro",
            402,
            2,
            retry_test_data_file("test/inherit-appended.parquet"),
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &table_v1,
            "memory:///test/location/metadata/inherit-list-402.avro",
            402,
            2,
            Some(401),
            vec![original_manifest, appended_manifest],
            2,
        )
        .await;
        let snapshot = with_summary_properties(snapshot, [("writer.watermark", "42")]);
        let table_v2 = retry_test_table_at_snapshot(&table_v1, snapshot);

        let second = committed_snapshot(Arc::clone(&action).commit(&table_v2).await.unwrap());
        assert_eq!(second.parent_snapshot_id(), Some(402));
        assert_eq!(
            second
                .summary()
                .additional_properties
                .get("writer.watermark")
                .map(String::as_str),
            Some("42")
        );
    }

    #[tokio::test]
    async fn test_rewrite_retry_rejects_concurrently_appended_replacement() {
        let base = retry_test_table();
        let removed = retry_test_data_file("test/overlap-removed.parquet");
        let replacement = retry_test_data_file("test/overlap-replacement.parquet");
        let original_manifest = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/overlap-original.avro",
            104,
            1,
            vec![removed.clone()],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-104.avro",
            104,
            1,
            None,
            vec![original_manifest.clone()],
            1,
        )
        .await;
        let table_v1 = retry_test_table_at_snapshot(&base, snapshot);
        let action = Arc::new(
            Transaction::new(&table_v1)
                .rewrite_files()
                .set_check_file_existence(true)
                .delete_files([removed])
                .add_data_files([replacement.clone()]),
        );
        Arc::clone(&action).commit(&table_v1).await.unwrap();

        let overlapping_manifest = write_retry_test_added_manifest(
            &base,
            "memory:///test/location/metadata/overlap-appended.avro",
            105,
            2,
            replacement,
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &table_v1,
            "memory:///test/location/metadata/list-105.avro",
            105,
            2,
            Some(104),
            vec![original_manifest, overlapping_manifest],
            2,
        )
        .await;
        let table_v2 = retry_test_table_at_snapshot(&table_v1, snapshot);

        let err = match Arc::clone(&action).commit(&table_v2).await {
            Ok(_) => panic!("retry with an already-live replacement should fail"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("already referenced by table"));
    }

    #[tokio::test]
    async fn test_rewrite_validation_reuses_current_manifest_list() {
        let base = retry_test_table();
        let removed = retry_test_data_file("test/validation-removed.parquet");
        let manifest = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/validation-source.avro",
            111,
            1,
            vec![removed.clone()],
        )
        .await;
        let manifest_list_path = "memory:///test/location/metadata/validation-list.avro";
        let snapshot = write_retry_test_snapshot(
            &base,
            manifest_list_path,
            111,
            1,
            None,
            vec![manifest.clone()],
            1,
        )
        .await;
        let table = retry_test_table_at_snapshot(&base, snapshot);
        let producer = SnapshotProducer::new(
            &table,
            Uuid::now_v7(),
            None,
            HashMap::new(),
            vec![],
            vec![],
            vec![removed],
            vec![],
        );

        table.file_io().delete(manifest_list_path).await.unwrap();
        let affected = producer
            .validate_data_file_changes_with_manifests(&[manifest], 1)
            .await
            .unwrap();
        assert_eq!(
            affected,
            HashSet::from(["memory:///test/location/metadata/validation-source.avro".to_string()])
        );
    }

    #[tokio::test]
    async fn test_rewrite_collects_deleted_entries_while_rewriting_survivors() {
        let base = retry_test_table();
        let removed = retry_test_data_file("test/fused-removed.parquet");
        let retained = retry_test_data_file("test/fused-retained.parquet");
        let manifest_path = "memory:///test/location/metadata/fused-source.avro";
        let manifest = write_retry_test_manifest(&base, manifest_path, 112, 1, vec![
            removed.clone(),
            retained,
        ])
        .await;
        let unaffected_manifest_path =
            "memory:///test/location/metadata/fused-unaffected-source.avro";
        let unaffected_manifest =
            write_retry_test_manifest(&base, unaffected_manifest_path, 112, 1, vec![
                retry_test_data_file("test/fused-unaffected.parquet"),
            ])
            .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/fused-list.avro",
            112,
            1,
            None,
            vec![manifest.clone(), unaffected_manifest.clone()],
            3,
        )
        .await;
        let table = retry_test_table_at_snapshot(&base, snapshot);
        let mut producer = SnapshotProducer::new(
            &table,
            Uuid::now_v7(),
            None,
            HashMap::new(),
            vec![],
            vec![],
            vec![removed],
            vec![],
        );
        let operation = ReplaceFilesOperation::<Rewrite>::with_current_manifests(
            vec![manifest, unaffected_manifest.clone()],
            Some(HashSet::from([manifest_path.to_string()])),
            1,
        );

        // Unaffected descriptors must be carried forward without opening their bodies.
        table
            .file_io()
            .delete(unaffected_manifest_path)
            .await
            .unwrap();
        let existing = operation.existing_manifest(&mut producer).await.unwrap();
        assert_eq!(existing.len(), 2);
        assert_eq!(existing[1], unaffected_manifest);

        // The deleted entry must come from the survivor pass, not a second source read.
        table.file_io().delete(manifest_path).await.unwrap();
        let deleted_entries = operation.delete_entries(&producer).await.unwrap();
        assert_eq!(deleted_entries.len(), 1);
        assert_eq!(deleted_entries[0].status(), ManifestStatus::Deleted);
        assert_eq!(
            deleted_entries[0].data_file().file_path(),
            "test/fused-removed.parquet"
        );
        assert_eq!(deleted_entries[0].snapshot_id(), Some(112));
        assert_eq!(deleted_entries[0].sequence_number(), Some(1));
        assert_eq!(deleted_entries[0].file_sequence_number, Some(1));
    }

    #[tokio::test]
    async fn test_transaction_retries_rewrite_files_without_rereading_source_manifests() {
        // S301 is the table state used to prepare the first rewrite attempt.
        let base = retry_test_table();
        let removed = retry_test_data_file("test/transaction-removed.parquet");
        let retained = retry_test_data_file("test/transaction-retained.parquet");
        let replacement = retry_test_data_file("test/transaction-replacement.parquet");
        let original_manifest_path = "memory:///test/location/metadata/transaction-original.avro";
        let original_manifest =
            write_retry_test_manifest(&base, original_manifest_path, 301, 1, vec![
                removed.clone(),
                retained,
            ])
            .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-301.avro",
            301,
            1,
            None,
            vec![original_manifest.clone()],
            2,
        )
        .await;
        let table_v1 = retry_test_table_at_snapshot(&base, snapshot);

        // S302 simulates the concurrent append that wins the catalog race.
        let appended_manifest = write_retry_test_added_manifest(
            &base,
            "memory:///test/location/metadata/transaction-appended.avro",
            302,
            2,
            retry_test_data_file("test/transaction-appended.parquet"),
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &table_v1,
            "memory:///test/location/metadata/list-302.avro",
            302,
            2,
            Some(301),
            vec![original_manifest, appended_manifest],
            3,
        )
        .await;
        let table_v2 = retry_test_table_at_snapshot(&table_v1, snapshot);

        // The transaction sees S301 initially, then refreshes to S302 after the conflict.
        let load_attempt = Arc::new(AtomicU32::new(0));
        let mut catalog = MockCatalog::new();
        let load_attempt_ref = Arc::clone(&load_attempt);
        let load_v1 = table_v1.clone();
        let load_v2 = table_v2.clone();
        catalog.expect_load_table().times(2).returning_st(move |_| {
            let table = if load_attempt_ref.fetch_add(1, Ordering::SeqCst) == 0 {
                load_v1.clone()
            } else {
                load_v2.clone()
            };
            Box::pin(async move { Ok(table) })
        });

        // After attempt one has prepared its output, remove the source object as a
        // tripwire: retry succeeds only if it reuses the cache and reads just the append.
        let update_attempt = Arc::new(AtomicU32::new(0));
        let update_attempt_ref = Arc::clone(&update_attempt);
        let file_io = table_v2.file_io().clone();
        let committed_table = table_v2.clone();
        catalog
            .expect_update_table()
            .times(2)
            .returning_st(move |commit| {
                let attempt = update_attempt_ref.fetch_add(1, Ordering::SeqCst);
                let file_io = file_io.clone();
                let committed_table = committed_table.clone();
                Box::pin(async move {
                    if attempt == 0 {
                        file_io.delete(original_manifest_path).await.unwrap();
                        Err(
                            Error::new(ErrorKind::CatalogCommitConflicts, "injected conflict")
                                .with_retryable(true),
                        )
                    } else {
                        commit.apply(committed_table)
                    }
                })
            });

        // Exercise the real transaction retry loop rather than replaying the action directly.
        let tx = Transaction::new(&table_v1);
        let tx = tx
            .rewrite_files()
            .set_check_file_existence(true)
            .delete_files([removed])
            .add_data_files([replacement])
            .apply(tx)
            .unwrap();
        let committed_table = tx.commit(&catalog).await.unwrap();
        let snapshot = committed_table.metadata().current_snapshot().unwrap();

        assert_eq!(snapshot.parent_snapshot_id(), Some(302));
        assert_eq!(snapshot.sequence_number(), 3);
        assert_eq!(snapshot.summary().operation, Operation::Replace);
        assert_eq!(
            live_data_file_paths(&committed_table, snapshot).await,
            vec![
                "test/transaction-appended.parquet".to_string(),
                "test/transaction-replacement.parquet".to_string(),
                "test/transaction-retained.parquet".to_string(),
            ]
        );
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("total-data-files")
                .map(String::as_str),
            Some("3")
        );
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("total-records")
                .map(String::as_str),
            Some("30")
        );
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("total-files-size")
                .map(String::as_str),
            Some("300")
        );
        assert_eq!(load_attempt.load(Ordering::SeqCst), 2);
        assert_eq!(update_attempt.load(Ordering::SeqCst), 2);
    }

    // Test to verify that rewrite files action reruns full preparations if the latest
    // changes to the table invalidate the cached state of the transaction.
    #[tokio::test]
    async fn test_transaction_reprepares_rewrite_files_when_conflict_replaces_source_manifest() {
        // S401 is the table state used for the first rewrite preparation.
        let base = retry_test_table();
        let removed = retry_test_data_file("test/hard-refresh-removed.parquet");
        let retained = retry_test_data_file("test/hard-refresh-retained.parquet");
        let replacement = retry_test_data_file("test/hard-refresh-replacement.parquet");
        let original_manifest = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/hard-refresh-original.avro",
            401,
            1,
            vec![removed.clone(), retained.clone()],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-401.avro",
            401,
            1,
            None,
            vec![original_manifest],
            2,
        )
        .await;
        let table_v1 = retry_test_table_at_snapshot(&base, snapshot);

        // The conflicting commit rewrites the source manifest while preserving
        // the files. Its descriptor no longer matches the cached source.
        let rewritten_source = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/hard-refresh-rewritten-source.avro",
            402,
            2,
            vec![removed.clone(), retained],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &table_v1,
            "memory:///test/location/metadata/list-402.avro",
            402,
            2,
            Some(401),
            vec![rewritten_source.clone()],
            2,
        )
        .await;
        let table_v2 = retry_test_table_at_snapshot(&table_v1, snapshot);

        // Keep the action handle so both attempts' prepared output can be compared.
        let action = Arc::new(
            Transaction::new(&table_v1)
                .rewrite_files()
                .set_check_file_existence(true)
                .delete_files([removed])
                .add_data_files([replacement]),
        );
        let first_output_paths = Arc::new(Mutex::new(None));

        // The retry loop loads S401 first, then the conflicting S402 state.
        let load_attempt = Arc::new(AtomicU32::new(0));
        let mut catalog = MockCatalog::new();
        let load_attempt_ref = Arc::clone(&load_attempt);
        let load_v1 = table_v1.clone();
        let load_v2 = table_v2.clone();
        catalog.expect_load_table().times(2).returning_st(move |_| {
            let table = if load_attempt_ref.fetch_add(1, Ordering::SeqCst) == 0 {
                load_v1.clone()
            } else {
                load_v2.clone()
            };
            Box::pin(async move { Ok(table) })
        });

        // Capture attempt one's output before injecting the catalog conflict.
        let update_attempt = Arc::new(AtomicU32::new(0));
        let update_attempt_ref = Arc::clone(&update_attempt);
        let action_ref = Arc::clone(&action);
        let first_output_paths_ref = Arc::clone(&first_output_paths);
        let committed_table = table_v2.clone();
        catalog
            .expect_update_table()
            .times(2)
            .returning_st(move |_| {
                let attempt = update_attempt_ref.fetch_add(1, Ordering::SeqCst);
                let committed_table = committed_table.clone();
                if attempt == 0 {
                    let paths = action_ref
                        .state
                        .lock()
                        .unwrap()
                        .prepared
                        .as_ref()
                        .unwrap()
                        .output_manifests
                        .iter()
                        .map(|manifest| manifest.manifest_path.clone())
                        .collect::<HashSet<_>>();
                    *first_output_paths_ref.lock().unwrap() = Some(paths);
                }
                Box::pin(async move {
                    if attempt == 0 {
                        Err(Error::new(
                            ErrorKind::CatalogCommitConflicts,
                            "injected invalidating conflict",
                        )
                        .with_retryable(true))
                    } else {
                        Ok(committed_table)
                    }
                })
            });

        // Run the transaction through both attempts using the same stateful action.
        let mut tx = Transaction::new(&table_v1);
        tx.actions.push(action.clone());
        tx.commit(&catalog).await.unwrap();

        let first_output_paths = first_output_paths.lock().unwrap().take().unwrap();
        let state = action.state.lock().unwrap();
        let prepared = state.prepared.as_ref().unwrap();

        // S402's source and disjoint outputs prove the retry performed a full preparation.
        assert_eq!(prepared.source_manifests, vec![rewritten_source]);
        let retry_output_paths = prepared
            .output_manifests
            .iter()
            .map(|manifest| manifest.manifest_path.clone())
            .collect::<HashSet<_>>();
        assert!(first_output_paths.is_disjoint(&retry_output_paths));
        assert_eq!(load_attempt.load(Ordering::SeqCst), 2);
        assert_eq!(update_attempt.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_rewrite_files_reprepares_when_source_manifest_changes() {
        // Prepare the rewrite and retain its first set of output manifest paths.
        let base = retry_test_table();
        let removed = retry_test_data_file("test/removed.parquet");
        let retained = retry_test_data_file("test/retained.parquet");
        let replacement = retry_test_data_file("test/replacement.parquet");
        let original_manifest = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/original-fallback.avro",
            201,
            1,
            vec![removed.clone(), retained.clone()],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-201.avro",
            201,
            1,
            None,
            vec![original_manifest.clone()],
            2,
        )
        .await;
        let table_v1 = retry_test_table_at_snapshot(&base, snapshot);
        let action = Arc::new(
            Transaction::new(&table_v1)
                .rewrite_files()
                .set_check_file_existence(true)
                .delete_files([removed.clone()])
                .add_data_files([replacement]),
        );
        Arc::clone(&action).commit(&table_v1).await.unwrap();
        let first_output_paths = {
            let state = action.state.lock().unwrap();
            state
                .prepared
                .as_ref()
                .unwrap()
                .output_manifests
                .iter()
                .map(|manifest| manifest.manifest_path.clone())
                .collect::<HashSet<_>>()
        };

        // Replace the source manifest without changing its live files.
        let rewritten_source = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/rewritten-source.avro",
            202,
            2,
            vec![removed, retained],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &table_v1,
            "memory:///test/location/metadata/list-202.avro",
            202,
            2,
            Some(201),
            vec![rewritten_source.clone()],
            2,
        )
        .await;
        let table_v2 = retry_test_table_at_snapshot(&table_v1, snapshot);

        // Replaying the same action must discard the cache and prepare from the new source.
        Arc::clone(&action).commit(&table_v2).await.unwrap();

        let state = action.state.lock().unwrap();
        let prepared = state.prepared.as_ref().unwrap();
        assert_eq!(prepared.source_manifests, vec![rewritten_source]);
        let second_output_paths = prepared
            .output_manifests
            .iter()
            .map(|manifest| manifest.manifest_path.clone())
            .collect::<HashSet<_>>();
        assert!(first_output_paths.is_disjoint(&second_output_paths));
    }

    #[tokio::test]
    async fn test_rewrite_files_reprepare_rejects_missing_input() {
        // Prime the cache without opting into first-attempt existence validation.
        let base = retry_test_table();
        let removed = retry_test_data_file("test/missing-retry-input.parquet");
        let retained = retry_test_data_file("test/missing-retry-retained.parquet");
        let original_manifest = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/missing-retry-original.avro",
            501,
            1,
            vec![removed.clone(), retained.clone()],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-501.avro",
            501,
            1,
            None,
            vec![original_manifest],
            2,
        )
        .await;
        let table_v1 = retry_test_table_at_snapshot(&base, snapshot);
        let action = Arc::new(
            Transaction::new(&table_v1)
                .rewrite_files()
                .delete_files([removed])
                .add_data_files([retry_test_data_file(
                    "test/missing-retry-replacement.parquet",
                )]),
        );
        Arc::clone(&action).commit(&table_v1).await.unwrap();

        // A concurrent rewrite removes the selected input before this action retries.
        let rewritten_source = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/missing-retry-new-source.avro",
            502,
            2,
            vec![retained],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &table_v1,
            "memory:///test/location/metadata/list-502.avro",
            502,
            2,
            Some(501),
            vec![rewritten_source],
            1,
        )
        .await;
        let table_v2 = retry_test_table_at_snapshot(&table_v1, snapshot);

        // Cache misses always validate removals, preventing duplicate replacement data.
        let err = match Arc::clone(&action).commit(&table_v2).await {
            Ok(_) => panic!("retry with a missing input should fail"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("not in the target branch"));
    }

    #[tokio::test]
    async fn test_rewrite_files_retry_reuses_new_equality_delete_manifest() {
        // Prepare replacement data before any concurrent row-level delete exists.
        let base = retry_test_table();
        let removed = retry_test_data_file("test/delete-conflict-input.parquet");
        let retained = retry_test_data_file("test/delete-conflict-retained.parquet");
        let original_manifest = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/delete-conflict-original.avro",
            601,
            1,
            vec![removed.clone(), retained],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-601.avro",
            601,
            1,
            None,
            vec![original_manifest.clone()],
            2,
        )
        .await;
        let table_v1 = retry_test_table_at_snapshot(&base, snapshot);
        let action = Arc::new(
            Transaction::new(&table_v1)
                .rewrite_files()
                .set_new_data_file_sequence_number(1)
                .delete_files([removed])
                .add_data_files([retry_test_data_file(
                    "test/delete-conflict-replacement.parquet",
                )]),
        );
        Arc::clone(&action).commit(&table_v1).await.unwrap();

        // The refreshed table includes concurrently added data and equality-delete manifests.
        let appended_manifest = write_retry_test_added_manifest(
            &base,
            "memory:///test/location/metadata/concurrent-data.avro",
            602,
            2,
            retry_test_data_file("test/concurrent-data.parquet"),
        )
        .await;
        let delete_manifest = write_retry_test_added_delete_manifest(
            &base,
            "memory:///test/location/metadata/concurrent-delete.avro",
            602,
            2,
            retry_test_equality_delete_file("test/concurrent-equality-delete.parquet"),
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &table_v1,
            "memory:///test/location/metadata/list-602.avro",
            602,
            2,
            Some(601),
            vec![
                original_manifest.clone(),
                appended_manifest.clone(),
                delete_manifest.clone(),
            ],
            3,
        )
        .await;
        let table_v2 = retry_test_table_at_snapshot(&table_v1, snapshot);

        // A newer equality delete still applies to replacement data written at sequence 1. Remove
        // the original body as a tripwire proving the retry reads only the delta manifest.
        table_v2
            .file_io()
            .delete(&original_manifest.manifest_path)
            .await
            .unwrap();
        let retry_snapshot =
            committed_snapshot(Arc::clone(&action).commit(&table_v2).await.unwrap());
        let manifest_list = table_v2
            .manifest_list_reader(&SnapshotRef::new(retry_snapshot))
            .load()
            .await
            .unwrap();
        assert!(manifest_list.entries().contains(&appended_manifest));
        assert!(manifest_list.entries().contains(&delete_manifest));
    }

    #[tokio::test]
    async fn test_append_only_delta_classifies_delete_manifests() {
        let table = retry_test_table();
        let removed = retry_test_data_file("test/delete-delta-removed.parquet");
        let prepared = PreparedRewriteFiles {
            source_manifests: vec![],
            output_manifests: vec![],
            deleted_entries: vec![],
            filtered_delete_files: vec![],
            format_version: FormatVersion::V2,
            last_sequence_number: 1,
        };
        let equality_manifest = write_retry_test_added_delete_manifest(
            &table,
            "memory:///test/location/metadata/delete-delta-equality.avro",
            621,
            2,
            retry_test_equality_delete_file("test/delete-delta-equality.parquet"),
        )
        .await;
        let referenced_position_manifest = write_retry_test_added_delete_manifest(
            &table,
            "memory:///test/location/metadata/delete-delta-referenced-position.avro",
            621,
            2,
            retry_test_position_delete_file(
                "test/delete-delta-referenced-position.parquet",
                Some("test/delete-delta-unrelated.parquet"),
            ),
        )
        .await;
        let removed_position_manifest = write_retry_test_added_delete_manifest(
            &table,
            "memory:///test/location/metadata/delete-delta-removed-position.avro",
            621,
            2,
            retry_test_position_delete_file(
                "test/delete-delta-removed-position.parquet",
                Some(removed.file_path()),
            ),
        )
        .await;
        let unreferenced_position_manifest = write_retry_test_added_delete_manifest(
            &table,
            "memory:///test/location/metadata/delete-delta-unreferenced-position.avro",
            621,
            2,
            retry_test_position_delete_file(
                "test/delete-delta-unreferenced-position.parquet",
                None,
            ),
        )
        .await;

        let action = Transaction::new(&table)
            .rewrite_files()
            .set_new_data_file_sequence_number(1)
            .delete_files([removed.clone()]);
        assert!(
            action
                .append_only_delta(&table, &prepared, std::slice::from_ref(&equality_manifest))
                .await
                .unwrap()
                .is_some(),
            "a newer equality delete applies to replacement data at sequence 1"
        );
        assert!(
            action
                .append_only_delta(&table, &prepared, &[referenced_position_manifest])
                .await
                .unwrap()
                .is_some(),
            "a referenced position delete for an unrelated file is reusable"
        );
        assert!(
            action
                .append_only_delta(&table, &prepared, &[removed_position_manifest])
                .await
                .unwrap()
                .is_none(),
            "a position delete for a removed input requires full preparation"
        );
        assert!(
            action
                .append_only_delta(&table, &prepared, &[unreferenced_position_manifest])
                .await
                .unwrap()
                .is_none(),
            "an unreferenced position delete requires full preparation"
        );

        let action_without_sequence = Transaction::new(&table)
            .rewrite_files()
            .delete_files([removed.clone()]);
        assert!(
            action_without_sequence
                .append_only_delta(&table, &prepared, std::slice::from_ref(&equality_manifest))
                .await
                .unwrap()
                .is_none(),
            "equality-delete reuse requires an explicit replacement data sequence"
        );

        let action_at_delete_sequence = Transaction::new(&table)
            .rewrite_files()
            .set_new_data_file_sequence_number(2)
            .delete_files([removed]);
        assert!(
            action_at_delete_sequence
                .append_only_delta(&table, &prepared, &[equality_manifest])
                .await
                .unwrap()
                .is_none(),
            "an equality delete must be strictly newer than replacement data"
        );
    }

    #[tokio::test]
    async fn test_rewrite_files_retry_reprepares_after_removed_delete_manifest() {
        let base = retry_test_table();
        let removed = retry_test_data_file("test/removed-delete-conflict-input.parquet");
        let retained = retry_test_data_file("test/removed-delete-conflict-retained.parquet");
        let data_manifest = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/removed-delete-conflict-data.avro",
            611,
            1,
            vec![removed.clone(), retained],
        )
        .await;
        let delete_manifest = write_retry_test_added_delete_manifest(
            &base,
            "memory:///test/location/metadata/removed-delete-conflict-delete.avro",
            611,
            1,
            position_delete_file(&base, "test/removed-delete-conflict-position.parquet"),
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-611.avro",
            611,
            1,
            None,
            vec![data_manifest.clone(), delete_manifest.clone()],
            2,
        )
        .await;
        let table_v1 = retry_test_table_at_snapshot(&base, snapshot);
        let action = Arc::new(
            Transaction::new(&table_v1)
                .rewrite_files()
                .delete_files([removed])
                .add_data_files([retry_test_data_file(
                    "test/removed-delete-conflict-replacement.parquet",
                )]),
        );
        Arc::clone(&action).commit(&table_v1).await.unwrap();

        // An ordinary append remains safe while the exact delete descriptor is unchanged.
        let appended_manifest = write_retry_test_added_manifest(
            &base,
            "memory:///test/location/metadata/removed-delete-conflict-appended.avro",
            612,
            2,
            retry_test_data_file("test/removed-delete-conflict-appended.parquet"),
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &table_v1,
            "memory:///test/location/metadata/list-612.avro",
            612,
            2,
            Some(611),
            vec![
                data_manifest.clone(),
                delete_manifest,
                appended_manifest.clone(),
            ],
            3,
        )
        .await;
        let table_v2 = retry_test_table_at_snapshot(&table_v1, snapshot);
        Arc::clone(&action).commit(&table_v2).await.unwrap();

        // Removing the descriptor can make rows visible after replacement data was produced.
        let snapshot = write_retry_test_snapshot(
            &table_v2,
            "memory:///test/location/metadata/list-613.avro",
            613,
            3,
            Some(612),
            vec![data_manifest.clone(), appended_manifest.clone()],
            3,
        )
        .await;
        let table_v3 = retry_test_table_at_snapshot(&table_v2, snapshot);
        let previous_output_paths = {
            let state = action.state.lock().unwrap();
            state
                .prepared
                .as_ref()
                .unwrap()
                .output_manifests
                .iter()
                .map(|manifest| manifest.manifest_path.clone())
                .collect::<HashSet<_>>()
        };
        Arc::clone(&action).commit(&table_v3).await.unwrap();

        let state = action.state.lock().unwrap();
        let prepared = state.prepared.as_ref().unwrap();
        assert_eq!(prepared.source_manifests, vec![
            data_manifest,
            appended_manifest
        ]);
        assert!(
            prepared
                .output_manifests
                .iter()
                .any(|manifest| !previous_output_paths.contains(&manifest.manifest_path)),
            "a removed source delete manifest should force full preparation"
        );
    }

    #[tokio::test]
    async fn test_rewrite_files_reprepare_handles_duplicate_removed_identity() {
        // Prime the cache with one live occurrence of the selected input file.
        let base = retry_test_table();
        let removed = retry_test_data_file("test/duplicate-retry-input.parquet");
        let original_manifest = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/duplicate-retry-original.avro",
            701,
            1,
            vec![removed.clone()],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-701.avro",
            701,
            1,
            None,
            vec![original_manifest.clone()],
            1,
        )
        .await;
        let table_v1 = retry_test_table_at_snapshot(&base, snapshot);
        let action = Arc::new(
            Transaction::new(&table_v1)
                .rewrite_files()
                .delete_files([removed.clone()])
                .add_data_files([retry_test_data_file(
                    "test/duplicate-retry-replacement.parquet",
                )]),
        );
        Arc::clone(&action).commit(&table_v1).await.unwrap();

        // A concurrent append introduces a second live entry for the same identity.
        let duplicate_manifest = write_retry_test_added_manifest(
            &base,
            "memory:///test/location/metadata/duplicate-retry-added.avro",
            702,
            2,
            removed,
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &table_v1,
            "memory:///test/location/metadata/list-702.avro",
            702,
            2,
            Some(701),
            vec![original_manifest, duplicate_manifest],
            2,
        )
        .await;
        let table_v2 = retry_test_table_at_snapshot(&table_v1, snapshot);

        // Full preparation deletes all occurrences and properly decrements totals.
        let commit = Arc::clone(&action).commit(&table_v2).await.unwrap();
        let snapshot = committed_snapshot(commit);
        let summary = snapshot.summary();
        assert_eq!(
            summary.additional_properties.get("deleted-data-files"),
            Some(&"2".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("added-data-files"),
            Some(&"1".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("total-data-files"),
            Some(&"1".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("deleted-records"),
            Some(&"20".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("removed-files-size"),
            Some(&"200".to_string())
        );

        let manifest_list = table_v2
            .manifest_list_reader(&Arc::new(snapshot))
            .load()
            .await
            .unwrap();
        let delete_manifest = manifest_list
            .entries()
            .iter()
            .find(|m| m.deleted_files_count == Some(2))
            .expect("should produce delete manifest with 2 deleted files");
        let loaded = delete_manifest
            .load_manifest(table_v2.file_io())
            .await
            .unwrap();
        assert_eq!(loaded.entries().len(), 2);
        for entry in loaded.entries() {
            assert_eq!(entry.status, ManifestStatus::Deleted);
            assert_eq!(
                entry.data_file().file_path,
                "test/duplicate-retry-input.parquet"
            );
        }
    }

    #[tokio::test]
    async fn test_rewrite_files_initial_handles_duplicate_file_references() {
        let base = retry_test_table();
        let removed = retry_test_data_file("test/duplicate-input.parquet");
        let manifest_1 = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/duplicate-m1.avro",
            801,
            1,
            vec![removed.clone()],
        )
        .await;
        let manifest_2 = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/duplicate-m2.avro",
            802,
            2,
            vec![removed.clone()],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-802.avro",
            802,
            2,
            None,
            vec![manifest_1, manifest_2],
            2,
        )
        .await;
        let table = retry_test_table_at_snapshot(&base, snapshot);

        let action = Arc::new(
            Transaction::new(&table)
                .rewrite_files()
                .set_check_file_existence(true)
                .delete_files([removed])
                .add_data_files([retry_test_data_file("test/duplicate-replacement.parquet")]),
        );
        let commit = action.commit(&table).await.unwrap();
        let snapshot = committed_snapshot(commit);
        let summary = snapshot.summary();
        assert_eq!(
            summary.additional_properties.get("deleted-data-files"),
            Some(&"2".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("added-data-files"),
            Some(&"1".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("total-data-files"),
            Some(&"1".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("deleted-records"),
            Some(&"20".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("removed-files-size"),
            Some(&"200".to_string())
        );

        let manifest_list = table
            .manifest_list_reader(&Arc::new(snapshot))
            .load()
            .await
            .unwrap();
        let delete_manifest = manifest_list
            .entries()
            .iter()
            .find(|m| m.deleted_files_count == Some(2))
            .expect("should produce delete manifest with 2 deleted files");
        let loaded = delete_manifest
            .load_manifest(table.file_io())
            .await
            .unwrap();
        assert_eq!(loaded.entries().len(), 2);
        for entry in loaded.entries() {
            assert_eq!(entry.status, ManifestStatus::Deleted);
            assert_eq!(entry.data_file().file_path, "test/duplicate-input.parquet");
        }
    }

    #[tokio::test]
    async fn test_overwrite_files_handles_duplicate_file_references() {
        let base = retry_test_table();
        let removed = retry_test_data_file("test/duplicate-overwrite-input.parquet");
        let manifest_1 = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/duplicate-ow-m1.avro",
            811,
            1,
            vec![removed.clone()],
        )
        .await;
        let manifest_2 = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/duplicate-ow-m2.avro",
            812,
            2,
            vec![removed.clone()],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-812.avro",
            812,
            2,
            None,
            vec![manifest_1, manifest_2],
            2,
        )
        .await;
        let table = retry_test_table_at_snapshot(&base, snapshot);

        let action = Arc::new(
            Transaction::new(&table)
                .overwrite_files()
                .delete_files([removed.clone()])
                .add_data_files([retry_test_data_file(
                    "test/duplicate-overwrite-replacement.parquet",
                )]),
        );
        let commit = action.commit(&table).await.unwrap();
        let snapshot = committed_snapshot(commit);
        let summary = snapshot.summary();
        assert_eq!(
            summary.additional_properties.get("deleted-data-files"),
            Some(&"2".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("added-data-files"),
            Some(&"1".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("total-data-files"),
            Some(&"1".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("deleted-records"),
            Some(&"20".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("removed-files-size"),
            Some(&"200".to_string())
        );

        let manifest_list = table
            .manifest_list_reader(&Arc::new(snapshot))
            .load()
            .await
            .unwrap();
        let delete_manifest = manifest_list
            .entries()
            .iter()
            .find(|m| m.deleted_files_count == Some(2))
            .expect("should produce delete manifest with 2 deleted files");
        let loaded = delete_manifest
            .load_manifest(table.file_io())
            .await
            .unwrap();
        assert_eq!(loaded.entries().len(), 2);
        for entry in loaded.entries() {
            assert_eq!(entry.status, ManifestStatus::Deleted);
            assert_eq!(
                entry.data_file().file_path,
                "test/duplicate-overwrite-input.parquet"
            );
        }
    }

    #[tokio::test]
    async fn test_rewrite_files_handles_duplicate_references_in_same_manifest() {
        let base = retry_test_table();
        let removed = retry_test_data_file("test/duplicate-same-manifest.parquet");
        let same_manifest = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/duplicate-same.avro",
            821,
            1,
            vec![removed.clone(), removed.clone()],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-821.avro",
            821,
            1,
            None,
            vec![same_manifest],
            2,
        )
        .await;
        let table = retry_test_table_at_snapshot(&base, snapshot);

        let action = Arc::new(
            Transaction::new(&table)
                .rewrite_files()
                .set_check_file_existence(true)
                .delete_files([removed])
                .add_data_files([retry_test_data_file(
                    "test/duplicate-same-replacement.parquet",
                )]),
        );
        let commit = action.commit(&table).await.unwrap();
        let snapshot = committed_snapshot(commit);
        let summary = snapshot.summary();
        assert_eq!(
            summary.additional_properties.get("deleted-data-files"),
            Some(&"2".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("added-data-files"),
            Some(&"1".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("total-data-files"),
            Some(&"1".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("deleted-records"),
            Some(&"20".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("removed-files-size"),
            Some(&"200".to_string())
        );

        let manifest_list = table
            .manifest_list_reader(&Arc::new(snapshot))
            .load()
            .await
            .unwrap();
        let delete_manifest = manifest_list
            .entries()
            .iter()
            .find(|m| m.deleted_files_count == Some(2))
            .expect("should produce delete manifest with 2 deleted files");
        let loaded = delete_manifest
            .load_manifest(table.file_io())
            .await
            .unwrap();
        assert_eq!(loaded.entries().len(), 2);
        for entry in loaded.entries() {
            assert_eq!(entry.status, ManifestStatus::Deleted);
            assert_eq!(
                entry.data_file().file_path,
                "test/duplicate-same-manifest.parquet"
            );
        }
    }

    #[tokio::test]
    async fn test_rewrite_files_fast_retry_retains_duplicate_deleted_entries() {
        let base = retry_test_table();
        let removed = retry_test_data_file("test/duplicate-fast-retry.parquet");
        let manifest_1 = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/fast-retry-m1.avro",
            831,
            1,
            vec![removed.clone()],
        )
        .await;
        let manifest_2 = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/fast-retry-m2.avro",
            832,
            2,
            vec![removed.clone()],
        )
        .await;
        let snapshot_1 = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-832.avro",
            832,
            2,
            None,
            vec![manifest_1.clone(), manifest_2.clone()],
            2,
        )
        .await;
        let table_v1 = retry_test_table_at_snapshot(&base, snapshot_1);

        let action = Arc::new(
            Transaction::new(&table_v1)
                .rewrite_files()
                .delete_files([removed])
                .add_data_files([retry_test_data_file("test/fast-retry-replacement.parquet")]),
        );
        // First commit call prepares and caches manifests + deleted_entries
        let first_snapshot =
            committed_snapshot(Arc::clone(&action).commit(&table_v1).await.unwrap());
        assert_eq!(
            first_snapshot
                .summary()
                .additional_properties
                .get("deleted-data-files"),
            Some(&"2".to_string())
        );

        // A concurrent fast append adds a new data file
        let appended_file = retry_test_data_file("test/fast-retry-appended.parquet");
        let appended_manifest = write_retry_test_added_manifest(
            &base,
            "memory:///test/location/metadata/fast-retry-appended-m.avro",
            833,
            3,
            appended_file,
        )
        .await;
        let snapshot_2 = write_retry_test_snapshot(
            &table_v1,
            "memory:///test/location/metadata/list-833.avro",
            833,
            3,
            Some(832),
            vec![manifest_1, manifest_2, appended_manifest],
            3,
        )
        .await;
        let table_v2 = retry_test_table_at_snapshot(&table_v1, snapshot_2);

        // Commit against table_v2 exercises append_only_delta fast retry path
        let commit = Arc::clone(&action).commit(&table_v2).await.unwrap();
        let second_snapshot = committed_snapshot(commit);
        let summary = second_snapshot.summary();

        // Must still decrement both duplicates and account for the appended file
        assert_eq!(
            summary.additional_properties.get("deleted-data-files"),
            Some(&"2".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("added-data-files"),
            Some(&"1".to_string())
        );
        // Total: 3 (in snapshot_2) - 2 (deleted) + 1 (replacement) = 2
        assert_eq!(
            summary.additional_properties.get("total-data-files"),
            Some(&"2".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("deleted-records"),
            Some(&"20".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("removed-files-size"),
            Some(&"200".to_string())
        );
    }

    #[tokio::test]
    async fn test_rewrite_files_handles_duplicate_delete_file_references() {
        let base = retry_test_table();
        let data_file = retry_test_data_file("test/duplicate-del-data.parquet");
        let data_manifest = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/dup-del-data.avro",
            841,
            1,
            vec![data_file],
        )
        .await;

        let delete_file = retry_test_position_delete_file("test/duplicate-pos-del.parquet", None);
        let del_manifest_1 = write_retry_test_added_delete_manifest(
            &base,
            "memory:///test/location/metadata/dup-del-m1.avro",
            842,
            2,
            delete_file.clone(),
        )
        .await;
        let del_manifest_2 = write_retry_test_added_delete_manifest(
            &base,
            "memory:///test/location/metadata/dup-del-m2.avro",
            843,
            3,
            delete_file.clone(),
        )
        .await;

        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-843.avro",
            843,
            3,
            None,
            vec![data_manifest, del_manifest_1, del_manifest_2],
            1,
        )
        .await;
        let table = retry_test_table_at_snapshot(&base, snapshot);

        let action = Arc::new(
            Transaction::new(&table)
                .rewrite_files()
                .delete_files([delete_file])
                .add_data_files([retry_test_data_file("test/dup-del-replacement.parquet")]),
        );
        let commit = action.commit(&table).await.unwrap();
        let snapshot = committed_snapshot(commit);
        let summary = snapshot.summary();

        assert_eq!(
            summary.additional_properties.get("removed-delete-files"),
            Some(&"2".to_string())
        );
        assert_eq!(
            summary
                .additional_properties
                .get("removed-position-delete-files"),
            Some(&"2".to_string())
        );
        assert_eq!(
            summary
                .additional_properties
                .get("removed-position-deletes"),
            Some(&"2".to_string())
        );
    }

    #[tokio::test]
    async fn test_rewrite_files_partitioned_duplicate_updates_partition_summaries() {
        let base = retry_test_table();
        let metadata = base
            .metadata()
            .clone()
            .into_builder(None)
            .set_properties(HashMap::from([(
                TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT.to_string(),
                "10".to_string(),
            )]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = base.with_metadata(Arc::new(metadata));

        let removed = retry_test_data_file("test/dup-partition-input.parquet");
        let manifest_1 = write_retry_test_manifest(
            &table,
            "memory:///test/location/metadata/dup-part-m1.avro",
            851,
            1,
            vec![removed.clone()],
        )
        .await;
        let manifest_2 = write_retry_test_manifest(
            &table,
            "memory:///test/location/metadata/dup-part-m2.avro",
            852,
            2,
            vec![removed.clone()],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &table,
            "memory:///test/location/metadata/list-852.avro",
            852,
            2,
            None,
            vec![manifest_1, manifest_2],
            2,
        )
        .await;
        let table = retry_test_table_at_snapshot(&table, snapshot);

        let action = Arc::new(
            Transaction::new(&table)
                .rewrite_files()
                .set_check_file_existence(true)
                .delete_files([removed])
                .add_data_files([retry_test_data_file("test/dup-part-replacement.parquet")]),
        );
        let commit = action.commit(&table).await.unwrap();
        let snapshot = committed_snapshot(commit);
        let summary = snapshot.summary();

        let partition_prop = summary
            .additional_properties
            .iter()
            .find(|(k, _)| k.starts_with("partitions."))
            .expect("should produce partition-specific summary");
        assert!(
            partition_prop.1.contains("deleted-data-files=2")
                && partition_prop.1.contains("added-data-files=1")
                && partition_prop.1.contains("deleted-records=20")
                && partition_prop.1.contains("removed-files-size=200"),
            "partition summary should reflect both deleted duplicate files: {}",
            partition_prop.1
        );
    }

    /// The entries of old manifests have partition values of the type from before a promotion.
    #[tokio::test]
    async fn test_rewrite_files_after_partition_source_promotion() {
        let base = retry_test_table();
        let metadata = base
            .metadata()
            .clone()
            .into_builder(None)
            .set_properties(HashMap::from([(
                TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT.to_string(),
                "10".to_string(),
            )]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = base.with_metadata(Arc::new(metadata));

        // The column `x` is a long now, and was an int when the manifest was written.
        let mut fields = table
            .metadata()
            .current_schema()
            .as_struct()
            .fields()
            .to_vec();
        assert_eq!(fields[0].name, "x");
        fields[0] = NestedField::required(1, "x", Type::Primitive(PrimitiveType::Int)).into();
        let old_schema = Schema::builder().with_fields(fields).build().unwrap();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .add_current_schema(old_schema)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let old_table = table.clone().with_metadata(Arc::new(metadata));
        let old_data_file = |path| {
            let mut file = retry_test_data_file(path);
            file.set_partition(Struct::from_iter([Some(Literal::int(300))]));
            file
        };
        let removed = old_data_file("test/old-input.parquet");
        let manifest = write_retry_test_manifest(
            &old_table,
            "memory:///test/location/metadata/old-m1.avro",
            861,
            1,
            vec![removed.clone(), old_data_file("test/old-survivor.parquet")],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &table,
            "memory:///test/location/metadata/list-861.avro",
            861,
            1,
            None,
            vec![manifest],
            2,
        )
        .await;
        let table = retry_test_table_at_snapshot(&table, snapshot);

        let action = Arc::new(
            Transaction::new(&table)
                .rewrite_files()
                .set_check_file_existence(true)
                .delete_files([removed])
                .add_data_files([retry_test_data_file("test/replacement.parquet")]),
        );
        let snapshot = committed_snapshot(action.commit(&table).await.unwrap());

        let partitions: Vec<_> = snapshot
            .summary()
            .additional_properties
            .iter()
            .filter(|(key, _)| key.starts_with("partitions."))
            .collect();
        let [(partition, summary)] = partitions[..] else {
            panic!("expected one changed partition: {partitions:?}");
        };
        assert_eq!(partition, "partitions.x=300");
        assert!(summary.contains("added-data-files=1") && summary.contains("deleted-data-files=1"));

        let manifest_list = table
            .manifest_list_reader(&Arc::new(snapshot))
            .load()
            .await
            .unwrap();
        let mut files = 0;
        for manifest in manifest_list.entries() {
            for entry in manifest
                .load_manifest(table.file_io())
                .await
                .unwrap()
                .entries()
            {
                assert_eq!(
                    entry.data_file().partition(),
                    &Struct::from_iter([Some(Literal::long(300))])
                );
                files += 1;
            }
        }
        assert_eq!(files, 3);
    }

    #[tokio::test]
    async fn test_replace_files_check_existence_false_unmatched_files_no_phantom_subtractions() {
        let base = retry_test_table();
        let existing = retry_test_data_file("test/existing-file.parquet");
        let manifest = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/existing-m.avro",
            861,
            1,
            vec![existing],
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-861.avro",
            861,
            1,
            None,
            vec![manifest],
            1,
        )
        .await;
        let table = retry_test_table_at_snapshot(&base, snapshot);

        let nonexistent = retry_test_data_file("test/never-added.parquet");
        let replacement = retry_test_data_file("test/added-file.parquet");

        let action = Arc::new(
            Transaction::new(&table)
                .rewrite_files()
                .set_check_file_existence(false)
                .delete_files([nonexistent])
                .add_data_files([replacement]),
        );
        let commit = action.commit(&table).await.unwrap();
        let snapshot = committed_snapshot(commit);
        let summary = snapshot.summary();

        assert_eq!(
            summary.additional_properties.get("deleted-data-files"),
            None
        );
        assert_eq!(
            summary.additional_properties.get("added-data-files"),
            Some(&"1".to_string())
        );
        assert_eq!(
            summary.additional_properties.get("total-data-files"),
            Some(&"2".to_string())
        );
    }

    /// A logical overwrite may replace only part of a table. Its summary must account for the
    /// files actually removed instead of treating every overwrite as a full-table truncate.
    #[tokio::test]
    async fn test_partial_overwrite_summary_rolls_totals_forward() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let make_file = |path: String, record_count: u64, file_size_in_bytes: u64| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(path)
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(file_size_in_bytes)
                .record_count(record_count)
                .partition_spec_id(table.metadata().default_partition_spec_id())
                .partition(Struct::from_iter([Some(Literal::long(300))]))
                .build()
                .unwrap()
        };

        let parent_files = (0..5)
            .map(|index| make_file(format!("test/old-{index}.parquet"), 20, 200))
            .collect::<Vec<_>>();
        let removed_file = parent_files[0].clone();

        let tx = Transaction::new(&table);
        let tx = tx
            .fast_append()
            .add_data_files(parent_files)
            .apply(tx)
            .unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let replacement = make_file("test/replacement.parquet".to_string(), 10, 100);
        let tx = Transaction::new(&table);
        let tx = tx
            .overwrite_files()
            .add_data_files([replacement])
            .delete_files([removed_file])
            .apply(tx)
            .unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let summary = table.metadata().current_snapshot().unwrap().summary();
        assert_eq!(summary.operation, Operation::Overwrite);
        let properties = &summary.additional_properties;

        assert_eq!(
            properties.get("added-data-files").map(String::as_str),
            Some("1")
        );
        assert_eq!(
            properties.get("deleted-data-files").map(String::as_str),
            Some("1")
        );
        assert_eq!(
            properties.get("deleted-records").map(String::as_str),
            Some("20")
        );
        assert_eq!(
            properties.get("removed-files-size").map(String::as_str),
            Some("200")
        );
        assert_eq!(
            properties.get("total-data-files").map(String::as_str),
            Some("5")
        );
        assert_eq!(
            properties.get("total-records").map(String::as_str),
            Some("90")
        );
        assert_eq!(
            properties.get("total-files-size").map(String::as_str),
            Some("900")
        );
    }

    /// Regression test: a rewrite/overwrite that removes one delete file must not
    /// mark *unrelated* delete files as deleted.
    ///
    /// `delete_entries` once guarded the delete-file branch with
    ///   `content == PositionDeletes || content == EqualityDeletes && removed.contains(path)`
    /// and because `&&` binds tighter than `||`, every `PositionDeletes` entry in
    /// the parent snapshot matched regardless of the requested delete-file identities.
    async fn assert_only_removed_delete_files_marked<M: ReplaceFilesMode>() {
        let table = make_v2_table_with_delete_manifest().await;
        let removed = position_delete_file(&table, REMOVED_DELETE_FILE);

        let producer = SnapshotProducer::new(
            &table,
            Uuid::now_v7(),
            None,
            HashMap::new(),
            vec![],
            vec![],
            vec![],
            vec![removed],
        );

        let deleted_entries = ReplaceFilesOperation::<M>::new()
            .delete_entries(&producer)
            .await
            .unwrap();
        let deleted_paths: Vec<&str> = deleted_entries
            .iter()
            .map(|entry| entry.data_file().file_path())
            .collect();

        assert_eq!(
            deleted_paths,
            vec![REMOVED_DELETE_FILE],
            "only the removed delete file should be marked deleted; \
             {RETAINED_DELETE_FILE} must stay live"
        );
    }

    /// Regression test: rewriting a partially-deleted *delete* manifest must
    /// preserve its `Deletes` content type, and must carry survivors forward as
    /// `Existing` rather than restamping them as `Added`.
    async fn assert_delete_manifest_carried_forward_intact<M: ReplaceFilesMode>() {
        let table = make_v2_table_with_delete_manifest().await;
        let removed = position_delete_file(&table, REMOVED_DELETE_FILE);

        let mut producer = SnapshotProducer::new(
            &table,
            Uuid::now_v7(),
            None,
            HashMap::new(),
            vec![],
            vec![],
            vec![],
            vec![removed],
        );

        let existing = ReplaceFilesOperation::<M>::new()
            .existing_manifest(&mut producer)
            .await
            .unwrap();

        assert_eq!(existing.len(), 1, "the delete manifest should be rewritten");
        assert_eq!(
            existing[0].content,
            ManifestContentType::Deletes,
            "a rewritten delete manifest must stay a Deletes manifest"
        );

        let entries = existing[0].load_manifest(table.file_io()).await.unwrap();
        let paths: Vec<&str> = entries
            .entries()
            .iter()
            .map(|entry| entry.data_file().file_path())
            .collect();
        assert_eq!(paths, vec![RETAINED_DELETE_FILE]);

        let retained = &entries.entries()[0];
        assert_eq!(retained.status(), ManifestStatus::Existing);
        assert_eq!(retained.snapshot_id(), Some(PARENT_SNAPSHOT_ID));
        assert_eq!(retained.sequence_number(), Some(PARENT_SEQUENCE_NUMBER));
        assert_eq!(retained.file_sequence_number, Some(PARENT_SEQUENCE_NUMBER));
    }

    #[tokio::test]
    async fn test_overwrite_only_marks_removed_delete_files() {
        assert_only_removed_delete_files_marked::<Overwrite>().await;
    }

    #[tokio::test]
    async fn test_rewrite_only_marks_removed_delete_files() {
        assert_only_removed_delete_files_marked::<Rewrite>().await;
    }

    #[tokio::test]
    async fn test_overwrite_preserves_delete_manifest_content_type() {
        assert_delete_manifest_carried_forward_intact::<Overwrite>().await;
    }

    #[tokio::test]
    async fn test_rewrite_preserves_delete_manifest_content_type() {
        assert_delete_manifest_carried_forward_intact::<Rewrite>().await;
    }

    #[tokio::test]
    async fn test_replace_commit_preserves_delete_manifest_semantics() {
        let table = make_v2_table_with_delete_manifest().await;
        let removed = position_delete_file(&table, REMOVED_DELETE_FILE);
        let snapshot_id = SnapshotProducer::generate_unique_snapshot_id(&table);
        let action = Transaction::new(&table)
            .overwrite_files()
            .set_snapshot_id(snapshot_id)
            .set_check_file_existence(true)
            .delete_files([removed]);
        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();
        let TableUpdate::AddSnapshot { snapshot } = &updates[0] else {
            unreachable!()
        };

        assert_eq!(snapshot.snapshot_id(), snapshot_id);
        assert_eq!(snapshot.summary().operation, Operation::Overwrite);
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("total-delete-files")
                .map(String::as_str),
            Some("1")
        );
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("total-position-deletes")
                .map(String::as_str),
            Some("1")
        );
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("total-files-size")
                .map(String::as_str),
            Some("100")
        );
        let manifest_list = table
            .manifest_list_reader(&SnapshotRef::new(snapshot.clone()))
            .load()
            .await
            .unwrap();
        assert!(
            manifest_list
                .entries()
                .iter()
                .all(|manifest| manifest.content == ManifestContentType::Deletes)
        );

        let mut entries = Vec::new();
        for manifest_file in manifest_list.entries() {
            entries.extend(
                manifest_file
                    .load_manifest(table.file_io())
                    .await
                    .unwrap()
                    .entries()
                    .iter()
                    .map(|entry| (entry.file_path().to_string(), entry.status())),
            );
        }
        entries.sort_unstable_by(|left, right| left.0.cmp(&right.0));

        assert_eq!(entries, vec![
            (REMOVED_DELETE_FILE.to_string(), ManifestStatus::Deleted),
            (RETAINED_DELETE_FILE.to_string(), ManifestStatus::Existing),
        ]);
    }

    #[tokio::test]
    async fn test_replace_uses_requested_data_sequence_number() {
        let table = make_v2_table_with_delete_manifest().await;
        let added_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/replacement.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap();
        let added_delete_file = position_delete_file(&table, "test/new-position-delete.parquet");
        let action = Transaction::new(&table)
            .rewrite_files()
            .set_new_data_file_sequence_number(PARENT_SEQUENCE_NUMBER)
            .add_data_files([added_file, added_delete_file]);
        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();
        let TableUpdate::AddSnapshot { snapshot } = &updates[0] else {
            unreachable!()
        };
        let manifest_list = table
            .manifest_list_reader(&SnapshotRef::new(snapshot.clone()))
            .load()
            .await
            .unwrap();
        let added_manifest = manifest_list
            .entries()
            .iter()
            .find(|manifest| manifest.content == ManifestContentType::Data)
            .unwrap();
        let manifest = added_manifest.load_manifest(table.file_io()).await.unwrap();
        let entry = &manifest.entries()[0];

        assert_eq!(entry.sequence_number(), Some(PARENT_SEQUENCE_NUMBER));
        assert_eq!(entry.file_sequence_number, Some(snapshot.sequence_number()));

        let added_delete_manifest = manifest_list
            .entries()
            .iter()
            .find(|manifest| {
                manifest.content == ManifestContentType::Deletes
                    && manifest.added_snapshot_id == snapshot.snapshot_id()
            })
            .unwrap();
        let manifest = added_delete_manifest
            .load_manifest(table.file_io())
            .await
            .unwrap();
        assert_eq!(
            manifest.entries()[0].sequence_number(),
            Some(snapshot.sequence_number()),
            "the data-file sequence override must not backdate newly written delete files"
        );
    }

    /// `make_v2_table_with_delete_manifest` plus a later snapshot that reuses its manifest
    /// list, so the table's last sequence number is newer than both delete files.
    async fn make_v2_table_with_older_delete_files() -> Table {
        let table = make_v2_table_with_delete_manifest().await;
        let parent = table.metadata().current_snapshot().unwrap();
        let later_snapshot_id = PARENT_SNAPSHOT_ID + 1;
        let later_snapshot = Snapshot::builder()
            .with_snapshot_id(later_snapshot_id)
            .with_parent_snapshot_id(Some(PARENT_SNAPSHOT_ID))
            .with_timestamp_ms(parent.timestamp_ms() + 1)
            .with_sequence_number(PARENT_SEQUENCE_NUMBER + 2)
            .with_schema_id(parent.schema_id().unwrap())
            .with_manifest_list(parent.manifest_list())
            .with_summary(parent.summary().clone())
            .build();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(Some("memory:///test/location/metadata/v2.json".to_string()))
            .add_snapshot(later_snapshot)
            .unwrap()
            .set_ref(
                MAIN_BRANCH,
                SnapshotReference::new(
                    later_snapshot_id,
                    SnapshotRetention::branch(None, None, None),
                ),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        table.with_metadata(Arc::new(metadata))
    }

    #[tokio::test]
    async fn test_delete_cleanup_sequence_override() {
        let table = make_v2_table_with_older_delete_files().await;
        let added_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/compacted.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap();

        let action = Transaction::new(&table)
            .rewrite_files()
            .set_new_data_file_sequence_number(PARENT_SEQUENCE_NUMBER)
            .add_data_files([added_file.clone()]);
        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();
        let TableUpdate::AddSnapshot { snapshot } = &updates[0] else {
            unreachable!()
        };
        let delete_statuses = delete_file_statuses(&table, snapshot).await;

        assert_eq!(delete_statuses.len(), 2);
        assert!(
            delete_statuses
                .iter()
                .all(|status| *status != ManifestStatus::Deleted),
            "delete files newer than the explicitly retained data sequence must stay live"
        );

        let action = Transaction::new(&table)
            .rewrite_files()
            .set_new_data_file_sequence_number(PARENT_SEQUENCE_NUMBER)
            .set_delete_file_cleanup_min_data_sequence_number(PARENT_SEQUENCE_NUMBER + 1)
            .add_data_files([added_file.clone()]);
        let err = match Arc::new(action).commit(&table).await {
            Ok(_) => panic!("cleanup sequence newer than added data should fail"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("must not exceed"));

        let action = Transaction::new(&table)
            .rewrite_files()
            .set_new_data_file_sequence_number(PARENT_SEQUENCE_NUMBER + 1)
            .set_delete_file_cleanup_min_data_sequence_number(PARENT_SEQUENCE_NUMBER + 1)
            .add_data_files([added_file]);
        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();
        let TableUpdate::AddSnapshot { snapshot } = &updates[0] else {
            unreachable!()
        };
        let delete_statuses = delete_file_statuses(&table, snapshot).await;
        assert!(
            delete_statuses
                .iter()
                .all(|status| *status == ManifestStatus::Deleted)
        );
    }

    fn assert_summary_values(snapshot: &Snapshot, expected: &[(&str, &str)]) {
        let summary = &snapshot.summary().additional_properties;
        for (key, value) in expected {
            assert_eq!(
                summary.get(*key).map(String::as_str),
                Some(*value),
                "{key} in {summary:?}"
            );
        }
    }

    /// The delete filter manager drops delete files older than every live data file. The
    /// summary must count them; otherwise the stale totals carry into every later snapshot.
    #[tokio::test]
    async fn test_rewrite_summary_counts_delete_files_dropped_by_sequence_number() {
        let table = make_v2_table_with_older_delete_files().await;
        let added_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/compacted.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap();

        let action = Transaction::new(&table)
            .rewrite_files()
            .add_data_files([added_file]);
        let snapshot = committed_snapshot(Arc::new(action).commit(&table).await.unwrap());

        let delete_statuses = delete_file_statuses(&table, &snapshot).await;
        assert_eq!(delete_statuses, vec![
            ManifestStatus::Deleted,
            ManifestStatus::Deleted
        ]);
        assert_summary_values(&snapshot, &[
            ("removed-delete-files", "2"),
            ("removed-position-delete-files", "2"),
            ("removed-position-deletes", "2"),
            ("total-delete-files", "0"),
            ("total-position-deletes", "0"),
            ("total-files-size", "100"),
        ]);
    }

    #[tokio::test]
    async fn test_rewrite_summary_counts_filtered_deletes_after_partition_column_drop() {
        let table = make_v2_table_with_older_delete_files().await;
        let metadata = table.metadata();
        let schema = Schema::builder()
            .with_fields(
                metadata
                    .current_schema()
                    .as_struct()
                    .fields()
                    .iter()
                    .filter(|field| field.name != "x")
                    .cloned(),
            )
            .build()
            .unwrap();
        let metadata = metadata
            .clone()
            .into_builder(table.metadata_location().map(str::to_string))
            .add_partition_spec(UnboundPartitionSpec::builder().build())
            .unwrap()
            .set_default_partition_spec(-1)
            .unwrap()
            .add_current_schema(schema)
            .unwrap()
            .set_properties(HashMap::from([(
                TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT.to_string(),
                "1".to_string(),
            )]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = table.with_metadata(Arc::new(metadata));
        let added_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/compacted-unpartitioned.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .build()
            .unwrap();

        let action = Transaction::new(&table)
            .rewrite_files()
            .add_data_files([added_file]);
        let snapshot = committed_snapshot(Arc::new(action).commit(&table).await.unwrap());

        assert_eq!(delete_file_statuses(&table, &snapshot).await, vec![
            ManifestStatus::Deleted,
            ManifestStatus::Deleted
        ]);
        assert_summary_values(&snapshot, &[
            ("removed-delete-files", "2"),
            ("total-delete-files", "0"),
            ("total-files-size", "100"),
            ("changed-partition-count", "1"),
        ]);
        let partition = &snapshot.summary().additional_properties["partitions.x=300"];
        assert!(
            partition
                .split(',')
                .any(|metric| metric == "removed-delete-files=2")
        );
    }

    /// A retry that reuses the first attempt's manifests must still count the delete files
    /// the first attempt's filter dropped, since the reused manifests no longer contain them.
    #[tokio::test]
    async fn test_rewrite_retry_summary_counts_filtered_delete_files() {
        let base = retry_test_table();
        let removed = retry_test_data_file("test/dangling-input.parquet");
        let retained = retry_test_data_file("test/dangling-retained.parquet");
        let data_manifest = write_retry_test_manifest(
            &base,
            "memory:///test/location/metadata/dangling-data.avro",
            701,
            1,
            vec![removed.clone(), retained],
        )
        .await;
        let delete_manifest = write_retry_test_added_delete_manifest(
            &base,
            "memory:///test/location/metadata/dangling-delete.avro",
            701,
            1,
            retry_test_position_delete_file(
                "test/dangling-position-delete.parquet",
                Some(removed.file_path()),
            ),
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &base,
            "memory:///test/location/metadata/list-701.avro",
            701,
            1,
            None,
            vec![data_manifest.clone(), delete_manifest.clone()],
            2,
        )
        .await;
        let table_v1 = retry_test_table_at_snapshot(&base, snapshot);

        // Removing the data file leaves the position delete that references it dangling.
        let action = Arc::new(
            Transaction::new(&table_v1)
                .rewrite_files()
                .set_new_data_file_sequence_number(1)
                .delete_files([removed])
                .add_data_files([retry_test_data_file("test/dangling-replacement.parquet")]),
        );
        let expected = [
            ("removed-delete-files", "1"),
            ("removed-position-delete-files", "1"),
            ("removed-position-deletes", "1"),
        ];
        let first_snapshot =
            committed_snapshot(Arc::clone(&action).commit(&table_v1).await.unwrap());
        assert_summary_values(&first_snapshot, &expected);

        let appended_manifest = write_retry_test_added_manifest(
            &base,
            "memory:///test/location/metadata/dangling-concurrent.avro",
            702,
            2,
            retry_test_data_file("test/dangling-concurrent.parquet"),
        )
        .await;
        let snapshot = write_retry_test_snapshot(
            &table_v1,
            "memory:///test/location/metadata/list-702.avro",
            702,
            2,
            Some(701),
            vec![
                data_manifest.clone(),
                delete_manifest.clone(),
                appended_manifest,
            ],
            3,
        )
        .await;
        let table_v2 = retry_test_table_at_snapshot(&table_v1, snapshot);

        // Remove the original manifests as a tripwire: only the reuse path can commit now.
        for manifest in [&data_manifest, &delete_manifest] {
            table_v2
                .file_io()
                .delete(&manifest.manifest_path)
                .await
                .unwrap();
        }
        let retry_snapshot =
            committed_snapshot(Arc::clone(&action).commit(&table_v2).await.unwrap());
        assert_summary_values(&retry_snapshot, &expected);
    }

    #[tokio::test]
    async fn test_replace_rejects_invalid_data_sequence_number() {
        let table = make_v2_minimal_table();
        let next_sequence_number = table.metadata().next_sequence_number();

        for sequence_number in [-1, next_sequence_number + 1] {
            let action = Transaction::new(&table)
                .rewrite_files()
                .set_new_data_file_sequence_number(sequence_number);
            let err = match Arc::new(action).commit(&table).await {
                Ok(_) => panic!("invalid data sequence number should fail"),
                Err(err) => err,
            };

            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert!(err.message().contains("must be between 0"));
        }
    }

    #[tokio::test]
    async fn test_replace_preserves_non_default_partition_spec_id() {
        let base = make_v2_minimal_table();
        let metadata = base
            .metadata()
            .clone()
            .into_builder(Some("memory:///test/location/metadata/v1.json".to_string()))
            .set_location("memory:///test/location".to_string())
            .add_partition_spec(UnboundPartitionSpec::builder().with_spec_id(1).build())
            .unwrap()
            .set_default_partition_spec(-1)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = base.with_metadata(Arc::new(metadata));
        assert_eq!(table.metadata().default_partition_spec_id(), 1);

        let old_spec = table.metadata().partition_spec_by_id(0).unwrap().clone();
        let make_old_file = |path: &str| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(path.to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(100)
                .record_count(1)
                .partition_spec_id(0)
                .partition(Struct::from_iter([Some(Literal::long(300))]))
                .build()
                .unwrap()
        };
        let removed = make_old_file("test/old-spec-removed.parquet");
        let survivor = make_old_file("test/old-spec-survivor.parquet");
        let manifest_path = "memory:///test/location/metadata/old-spec-data.avro";
        let mut manifest_writer = ManifestWriterBuilder::new(
            table.file_io().new_output(manifest_path).unwrap(),
            Some(PARENT_SNAPSHOT_ID),
            table.metadata().current_schema().clone(),
            old_spec.as_ref().clone(),
        )
        .build_v2_data();
        for file in [removed.clone(), survivor.clone()] {
            manifest_writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(file)
                        .build(),
                )
                .unwrap();
        }
        let manifest_file = manifest_writer.write_manifest_file().await.unwrap();

        let manifest_list_path = "memory:///test/location/metadata/old-spec-manifest-list.avro";
        let output = table
            .file_io()
            .new_output(manifest_list_path)
            .unwrap()
            .writer()
            .await
            .unwrap();
        let mut manifest_list_writer =
            ManifestListWriter::v2(output, PARENT_SNAPSHOT_ID, None, PARENT_SEQUENCE_NUMBER);
        manifest_list_writer
            .add_manifests([manifest_file].into_iter())
            .unwrap();
        manifest_list_writer.close().await.unwrap();

        let parent_snapshot = Snapshot::builder()
            .with_snapshot_id(PARENT_SNAPSHOT_ID)
            .with_timestamp_ms(table.metadata().last_updated_ms() + 1)
            .with_sequence_number(PARENT_SEQUENCE_NUMBER)
            .with_schema_id(table.metadata().current_schema_id())
            .with_manifest_list(manifest_list_path)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: [
                    ("total-data-files".to_string(), "2".to_string()),
                    ("total-records".to_string(), "2".to_string()),
                    ("total-files-size".to_string(), "200".to_string()),
                ]
                .into_iter()
                .collect(),
            })
            .build();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(Some("memory:///test/location/metadata/v2.json".to_string()))
            .add_snapshot(parent_snapshot)
            .unwrap()
            .set_ref(
                MAIN_BRANCH,
                SnapshotReference::new(
                    PARENT_SNAPSHOT_ID,
                    SnapshotRetention::branch(None, None, None),
                ),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = table.with_metadata(Arc::new(metadata));

        let action = Transaction::new(&table)
            .rewrite_files()
            .delete_files([removed]);
        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();
        let TableUpdate::AddSnapshot { snapshot } = &updates[0] else {
            unreachable!()
        };
        let manifest_list = table
            .manifest_list_reader(&SnapshotRef::new(snapshot.clone()))
            .load()
            .await
            .unwrap();

        assert!(
            manifest_list
                .entries()
                .iter()
                .all(|manifest| manifest.partition_spec_id == 0),
            "rewritten and deleted-entry manifests must use the source files' spec, not default spec 1"
        );
        let mut statuses = Vec::new();
        for manifest_file in manifest_list.entries() {
            statuses.extend(
                manifest_file
                    .load_manifest(table.file_io())
                    .await
                    .unwrap()
                    .entries()
                    .iter()
                    .map(|entry| (entry.file_path().to_string(), entry.status())),
            );
        }
        statuses.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        assert_eq!(statuses, vec![
            (
                "test/old-spec-removed.parquet".to_string(),
                ManifestStatus::Deleted,
            ),
            (
                "test/old-spec-survivor.parquet".to_string(),
                ManifestStatus::Existing,
            ),
        ]);
    }

    #[tokio::test]
    async fn test_replace_adds_file_with_non_default_partition_spec_id() {
        let base = make_v2_minimal_table();
        let metadata = base
            .metadata()
            .clone()
            .into_builder(Some("memory:///test/location/metadata/v1.json".to_string()))
            .set_location("memory:///test/location".to_string())
            .add_partition_spec(UnboundPartitionSpec::builder().with_spec_id(1).build())
            .unwrap()
            .set_default_partition_spec(-1)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = base.with_metadata(Arc::new(metadata));
        assert_eq!(table.metadata().default_partition_spec_id(), 1);

        let old_spec = table.metadata().partition_spec_by_id(0).unwrap().clone();
        let make_old_file = |path: &str| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(path.to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(100)
                .record_count(1)
                .partition_spec_id(0)
                .partition(Struct::from_iter([Some(Literal::long(300))]))
                .build()
                .unwrap()
        };
        let removed = make_old_file("test/old-spec-removed.parquet");
        let survivor = make_old_file("test/old-spec-survivor.parquet");
        let manifest_path = "memory:///test/location/metadata/old-spec-data.avro";
        let mut manifest_writer = ManifestWriterBuilder::new(
            table.file_io().new_output(manifest_path).unwrap(),
            Some(PARENT_SNAPSHOT_ID),
            table.metadata().current_schema().clone(),
            old_spec.as_ref().clone(),
        )
        .build_v2_data();
        for file in [removed.clone(), survivor.clone()] {
            manifest_writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(file)
                        .build(),
                )
                .unwrap();
        }
        let manifest_file = manifest_writer.write_manifest_file().await.unwrap();

        let manifest_list_path = "memory:///test/location/metadata/old-spec-manifest-list.avro";
        let output = table
            .file_io()
            .new_output(manifest_list_path)
            .unwrap()
            .writer()
            .await
            .unwrap();
        let mut manifest_list_writer =
            ManifestListWriter::v2(output, PARENT_SNAPSHOT_ID, None, PARENT_SEQUENCE_NUMBER);
        manifest_list_writer
            .add_manifests([manifest_file].into_iter())
            .unwrap();
        manifest_list_writer.close().await.unwrap();

        let parent_snapshot = Snapshot::builder()
            .with_snapshot_id(PARENT_SNAPSHOT_ID)
            .with_timestamp_ms(table.metadata().last_updated_ms() + 1)
            .with_sequence_number(PARENT_SEQUENCE_NUMBER)
            .with_schema_id(table.metadata().current_schema_id())
            .with_manifest_list(manifest_list_path)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: [
                    ("total-data-files".to_string(), "2".to_string()),
                    ("total-records".to_string(), "2".to_string()),
                    ("total-files-size".to_string(), "200".to_string()),
                ]
                .into_iter()
                .collect(),
            })
            .build();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(Some("memory:///test/location/metadata/v2.json".to_string()))
            .add_snapshot(parent_snapshot)
            .unwrap()
            .set_ref(
                MAIN_BRANCH,
                SnapshotReference::new(
                    PARENT_SNAPSHOT_ID,
                    SnapshotRetention::branch(None, None, None),
                ),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = table.with_metadata(Arc::new(metadata));

        let compacted = make_old_file("test/old-spec-compacted.parquet");
        let default_spec_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/default-spec-added.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(1)
            .partition(Struct::empty())
            .build()
            .unwrap();

        // An unknown spec id is rejected before any manifest is written.
        let mut unknown_spec_file = compacted.clone();
        unknown_spec_file.partition_spec_id = 9999;
        let err = Arc::new(
            Transaction::new(&table)
                .rewrite_files()
                .add_data_files([unknown_spec_file]),
        )
        .commit(&table)
        .await
        .err()
        .expect("unknown partition spec must be rejected");
        assert!(
            err.to_string()
                .contains("Data file references an unknown partition spec"),
            "{err}"
        );

        // Partition values are validated against the file's own spec, not the default spec.
        let mut mismatched_partition_file = compacted.clone();
        mismatched_partition_file.partition = Struct::empty();
        let err = Arc::new(
            Transaction::new(&table)
                .rewrite_files()
                .add_data_files([mismatched_partition_file]),
        )
        .commit(&table)
        .await
        .err()
        .expect("partition value not matching the file's spec must be rejected");
        assert!(
            err.to_string()
                .contains("Partition value is not compatible with partition type"),
            "{err}"
        );

        let action = Transaction::new(&table)
            .rewrite_files()
            .delete_files([removed, survivor])
            .add_data_files([compacted, default_spec_file]);
        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();
        let TableUpdate::AddSnapshot { snapshot } = &updates[0] else {
            unreachable!()
        };
        let manifest_list = table
            .manifest_list_reader(&SnapshotRef::new(snapshot.clone()))
            .load()
            .await
            .unwrap();

        let mut added = Vec::new();
        for manifest_file in manifest_list.entries() {
            let manifest = manifest_file.load_manifest(table.file_io()).await.unwrap();
            for entry in manifest.entries() {
                assert_eq!(
                    entry.data_file().partition_spec_id,
                    manifest_file.partition_spec_id,
                    "every entry must match its manifest's spec"
                );
                if entry.status() == ManifestStatus::Added {
                    added.push((
                        manifest_file.partition_spec_id,
                        entry.file_path().to_string(),
                    ));
                }
            }
        }
        added.sort();
        assert_eq!(added, vec![
            (0, "test/old-spec-compacted.parquet".to_string()),
            (1, "test/default-spec-added.parquet".to_string()),
        ]);
    }

    #[tokio::test]
    async fn test_replace_existence_validation_rejects_missing_file() {
        let table = make_v2_minimal_table();
        let missing_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/missing.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap();
        let action = Transaction::new(&table)
            .rewrite_files()
            .set_check_file_existence(true)
            .delete_files([missing_file]);
        let err = match Arc::new(action).commit(&table).await {
            Ok(_) => panic!("missing delete file should fail validation"),
            Err(err) => err,
        };

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("branch with no snapshot"));
    }

    #[tokio::test]
    async fn test_replace_uses_target_branch_parent_and_requirement() {
        let table = make_v2_table_with_delete_manifest().await;
        let main_snapshot_id = PARENT_SNAPSHOT_ID + 1;
        let parent = table.metadata().snapshot_by_id(PARENT_SNAPSHOT_ID).unwrap();
        let main_snapshot = Snapshot::builder()
            .with_snapshot_id(main_snapshot_id)
            .with_parent_snapshot_id(Some(PARENT_SNAPSHOT_ID))
            .with_timestamp_ms(parent.timestamp_ms() + 1)
            .with_sequence_number(PARENT_SEQUENCE_NUMBER + 1)
            .with_schema_id(parent.schema_id().unwrap())
            .with_manifest_list(parent.manifest_list())
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: parent.summary().additional_properties.clone(),
            })
            .build();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(Some("memory:///test/location/metadata/v2.json".to_string()))
            .add_snapshot(main_snapshot)
            .unwrap()
            .set_ref(
                "staging",
                SnapshotReference::new(
                    PARENT_SNAPSHOT_ID,
                    SnapshotRetention::branch(None, None, None),
                ),
            )
            .unwrap()
            .set_ref(
                MAIN_BRANCH,
                SnapshotReference::new(
                    main_snapshot_id,
                    SnapshotRetention::branch(None, None, None),
                ),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = table.with_metadata(Arc::new(metadata));
        let removed = position_delete_file(&table, REMOVED_DELETE_FILE);
        let action = Transaction::new(&table)
            .rewrite_files()
            .set_target_branch("staging".to_string())
            .delete_files([removed]);
        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();
        let requirements = action_commit.take_requirements();
        let TableUpdate::AddSnapshot { snapshot } = &updates[0] else {
            unreachable!()
        };

        assert_eq!(snapshot.parent_snapshot_id(), Some(PARENT_SNAPSHOT_ID));
        assert!(matches!(
            &updates[1],
            TableUpdate::SetSnapshotRef { ref_name, .. } if ref_name == "staging"
        ));
        assert_eq!(requirements[1], TableRequirement::RefSnapshotIdMatch {
            r#ref: "staging".to_string(),
            snapshot_id: Some(PARENT_SNAPSHOT_ID),
        });
    }

    #[cfg(feature = "encryption")]
    #[tokio::test]
    async fn test_replace_writes_encrypted_manifest_and_manifest_list() {
        let table = make_encrypted_table().await;
        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/encrypted-replacement.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::empty())
            .build()
            .unwrap();
        let action = Transaction::new(&table)
            .rewrite_files()
            .add_data_files([data_file.clone()]);
        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();
        let snapshot = updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .unwrap();
        assert!(snapshot.encryption_key_id().is_some());

        let manifest_list = table
            .manifest_list_reader(&SnapshotRef::new(snapshot.clone()))
            .load()
            .await
            .unwrap();
        let data_manifest = manifest_list
            .entries()
            .iter()
            .find(|manifest| manifest.content == ManifestContentType::Data)
            .unwrap();
        assert!(data_manifest.key_metadata.is_some());
        let manifest = data_manifest.load_manifest(table.file_io()).await.unwrap();
        let mut expected_data_file = data_file;
        expected_data_file.first_row_id = Some(0);
        assert_eq!(manifest.entries()[0].data_file(), &expected_data_file);
    }

    #[tokio::test]
    async fn test_replace_drops_only_dangling_dv_from_shared_puffin() {
        const DATA_A: &str = "test/data-a.parquet";
        const DATA_B: &str = "test/data-b.parquet";
        const PUFFIN: &str = "test/shared.puffin";
        const DATA_MANIFEST: &str = "memory:///test/location/metadata/data-manifest.avro";
        const DELETE_MANIFEST: &str = "memory:///test/location/metadata/delete-manifest.avro";
        const MANIFEST_LIST: &str = "memory:///test/location/metadata/manifest-list.avro";

        let base = make_v3_minimal_table();
        let metadata = base
            .metadata()
            .clone()
            .into_builder(Some("memory:///test/location/metadata/v1.json".to_string()))
            .set_location("memory:///test/location".to_string())
            .build()
            .unwrap()
            .metadata;
        let table = base.with_metadata(Arc::new(metadata));
        let make_data_file = |path: &str| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(path.to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(100)
                .record_count(10)
                .partition_spec_id(table.metadata().default_partition_spec_id())
                .partition(Struct::from_iter([Some(Literal::long(300))]))
                .build()
                .unwrap()
        };
        let data_a = make_data_file(DATA_A);
        let data_b = make_data_file(DATA_B);
        let make_dv = |referenced_data_file: &str, offset: i64| {
            DataFileBuilder::default()
                .content(DataContentType::PositionDeletes)
                .file_path(PUFFIN.to_string())
                .file_format(DataFileFormat::Puffin)
                .file_size_in_bytes(256)
                .record_count(1)
                .partition_spec_id(table.metadata().default_partition_spec_id())
                .partition(Struct::from_iter([Some(Literal::long(300))]))
                .referenced_data_file(Some(referenced_data_file.to_string()))
                .content_offset(Some(offset))
                .content_size_in_bytes(Some(64))
                .build()
                .unwrap()
        };
        let dv_a = make_dv(DATA_A, 4);
        let dv_b = make_dv(DATA_B, 68);

        let mut data_writer = ManifestWriterBuilder::new(
            table.file_io().new_output(DATA_MANIFEST).unwrap(),
            Some(PARENT_SNAPSHOT_ID),
            table.metadata().current_schema().clone(),
            table.metadata().default_partition_spec().as_ref().clone(),
        )
        .build_v3_data();
        for file in [data_a.clone(), data_b] {
            data_writer
                .add_existing_file(
                    file,
                    PARENT_SNAPSHOT_ID,
                    PARENT_SEQUENCE_NUMBER,
                    Some(PARENT_SEQUENCE_NUMBER),
                )
                .unwrap();
        }
        let data_manifest = data_writer.write_manifest_file().await.unwrap();

        let mut delete_writer = ManifestWriterBuilder::new(
            table.file_io().new_output(DELETE_MANIFEST).unwrap(),
            Some(PARENT_SNAPSHOT_ID),
            table.metadata().current_schema().clone(),
            table.metadata().default_partition_spec().as_ref().clone(),
        )
        .build_v3_deletes();
        for file in [dv_a.clone(), dv_b] {
            delete_writer
                .add_existing_file(
                    file,
                    PARENT_SNAPSHOT_ID,
                    PARENT_SEQUENCE_NUMBER,
                    Some(PARENT_SEQUENCE_NUMBER),
                )
                .unwrap();
        }
        let delete_manifest = delete_writer.write_manifest_file().await.unwrap();

        let manifest_list_output = table
            .file_io()
            .new_output(MANIFEST_LIST)
            .unwrap()
            .writer()
            .await
            .unwrap();
        let mut manifest_list_writer = ManifestListWriter::v3(
            manifest_list_output,
            PARENT_SNAPSHOT_ID,
            None,
            PARENT_SEQUENCE_NUMBER,
            Some(0),
        );
        manifest_list_writer
            .add_manifests([data_manifest, delete_manifest].into_iter())
            .unwrap();
        manifest_list_writer.close().await.unwrap();

        let parent_snapshot = Snapshot::builder()
            .with_snapshot_id(PARENT_SNAPSHOT_ID)
            .with_timestamp_ms(table.metadata().last_updated_ms() + 1)
            .with_sequence_number(PARENT_SEQUENCE_NUMBER)
            .with_schema_id(table.metadata().current_schema_id())
            .with_manifest_list(MANIFEST_LIST)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: [
                    ("total-data-files".to_string(), "2".to_string()),
                    ("total-delete-files".to_string(), "2".to_string()),
                    ("total-records".to_string(), "20".to_string()),
                    ("total-files-size".to_string(), "328".to_string()),
                    ("total-position-deletes".to_string(), "2".to_string()),
                ]
                .into_iter()
                .collect(),
            })
            .with_row_range(0, 20)
            .build();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(Some("memory:///test/location/metadata/v1.json".to_string()))
            .add_snapshot(parent_snapshot)
            .unwrap()
            .set_ref(
                MAIN_BRANCH,
                SnapshotReference::new(
                    PARENT_SNAPSHOT_ID,
                    SnapshotRetention::branch(None, None, None),
                ),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = table.with_metadata(Arc::new(metadata));

        let replacement = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/replacement.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(200)
            .record_count(10)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap();
        let action = Transaction::new(&table)
            .rewrite_files()
            .add_data_files([replacement])
            .delete_files([data_a]);
        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();
        let snapshot = updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .unwrap();
        let manifest_list = table
            .manifest_list_reader(&SnapshotRef::new(snapshot.clone()))
            .load()
            .await
            .unwrap();

        let mut surviving_data_row_id = None;
        for manifest_file in manifest_list
            .entries()
            .iter()
            .filter(|manifest| manifest.content == ManifestContentType::Data)
        {
            let manifest = manifest_file.load_manifest(table.file_io()).await.unwrap();
            surviving_data_row_id = manifest
                .entries()
                .iter()
                .find(|entry| entry.is_alive() && entry.data_file().file_path() == DATA_B)
                .map(|entry| entry.data_file().first_row_id)
                .or(surviving_data_row_id);
        }
        assert_eq!(surviving_data_row_id, Some(Some(10)));

        let mut dv_entries = Vec::new();
        for manifest_file in manifest_list
            .entries()
            .iter()
            .filter(|manifest| manifest.content == ManifestContentType::Deletes)
        {
            dv_entries.extend(
                manifest_file
                    .load_manifest(table.file_io())
                    .await
                    .unwrap()
                    .entries()
                    .iter()
                    .map(|entry| {
                        (
                            entry.data_file().referenced_data_file(),
                            entry.data_file().content_offset(),
                            entry.status(),
                        )
                    }),
            );
        }
        dv_entries.sort_unstable_by_key(|entry| entry.1);

        assert_eq!(dv_entries, vec![
            (Some(DATA_A.to_string()), Some(4), ManifestStatus::Deleted),
            (Some(DATA_B.to_string()), Some(68), ManifestStatus::Existing),
        ]);
        // The dropped DV is counted once in the summary; its neighbour is untouched.
        assert_summary_values(snapshot, &[
            ("removed-delete-files", "1"),
            ("removed-position-deletes", "1"),
            ("total-delete-files", "1"),
            ("total-position-deletes", "1"),
            ("total-data-files", "2"),
            ("removed-files-size", "164"),
            ("total-files-size", "364"),
        ]);

        let action = Transaction::new(&table)
            .rewrite_files()
            .delete_files([dv_a]);
        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();
        let snapshot = updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .unwrap();
        let manifest_list = table
            .manifest_list_reader(&SnapshotRef::new(snapshot.clone()))
            .load()
            .await
            .unwrap();
        let mut offsets_and_statuses = Vec::new();
        for manifest_file in manifest_list
            .entries()
            .iter()
            .filter(|manifest| manifest.content == ManifestContentType::Deletes)
        {
            offsets_and_statuses.extend(
                manifest_file
                    .load_manifest(table.file_io())
                    .await
                    .unwrap()
                    .entries()
                    .iter()
                    .map(|entry| (entry.data_file().content_offset().unwrap(), entry.status())),
            );
        }
        offsets_and_statuses.sort_unstable_by_key(|entry| entry.0);

        assert_eq!(offsets_and_statuses, vec![
            (4, ManifestStatus::Deleted),
            (68, ManifestStatus::Existing),
        ]);
        assert_summary_values(snapshot, &[
            ("removed-delete-files", "1"),
            ("removed-files-size", "64"),
            ("total-delete-files", "1"),
            ("total-files-size", "264"),
        ]);
    }

    const CONFLICT_INPUT: &str = "test/conflict-input.parquet";
    const CONFLICT_OTHER: &str = "test/conflict-other.parquet";

    fn conflict_test_file(
        table: &Table,
        path: &str,
        content: DataContentType,
        partition: i64,
    ) -> DataFileBuilder {
        let mut builder = DataFileBuilder::default();
        builder
            .content(content)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(10)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(partition))]));
        builder
    }

    fn conflict_test_position_delete(
        table: &Table,
        referenced_data_file: Option<&str>,
        file_path_bounds: Option<(&str, &str)>,
        partition: i64,
    ) -> DataFile {
        let mut builder = conflict_test_file(
            table,
            "test/concurrent-position-delete.parquet",
            DataContentType::PositionDeletes,
            partition,
        );
        builder.referenced_data_file(referenced_data_file.map(str::to_string));
        if let Some((lower, upper)) = file_path_bounds {
            builder
                .lower_bounds(HashMap::from([(
                    crate::delete_file_index::POSITION_DELETE_FILE_PATH_FIELD_ID,
                    crate::spec::Datum::string(lower),
                )]))
                .upper_bounds(HashMap::from([(
                    crate::delete_file_index::POSITION_DELETE_FILE_PATH_FIELD_ID,
                    crate::spec::Datum::string(upper),
                )]));
        }
        builder.build().unwrap()
    }

    fn conflict_test_equality_delete(table: &Table, partition: i64) -> DataFile {
        conflict_test_file(
            table,
            "test/concurrent-equality-delete.parquet",
            DataContentType::EqualityDeletes,
            partition,
        )
        .equality_ids(Some(vec![1]))
        .build()
        .unwrap()
    }

    fn conflicting_paths(err: &Error) -> Vec<String> {
        err.context()
            .iter()
            .filter(|(key, _)| *key == super::CONFLICTING_DATA_FILE_CONTEXT_KEY)
            .map(|(_, value)| value.clone())
            .collect()
    }

    /// Commit at S0 the input and an unrelated file, prepare a replacement of the input from
    /// S0, let another writer commit `concurrent` row-level deletes, then commit the replacement.
    async fn commit_replace_after_concurrent_deletes<M: ReplaceFilesMode>(
        pin_data_sequence_to_start: bool,
        concurrent: impl FnOnce(&Table) -> Vec<DataFile>,
    ) -> crate::Result<Table> {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let input = conflict_test_file(&table, CONFLICT_INPUT, DataContentType::Data, 300)
            .build()
            .unwrap();
        let other = conflict_test_file(&table, CONFLICT_OTHER, DataContentType::Data, 300)
            .build()
            .unwrap();
        let tx = Transaction::new(&table);
        let table_s0 = tx
            .fast_append()
            .add_data_files([input.clone(), other])
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        let s0 = table_s0.metadata().current_snapshot().unwrap().clone();

        let replacement = conflict_test_file(
            &table_s0,
            "test/conflict-replacement.parquet",
            DataContentType::Data,
            300,
        )
        .build()
        .unwrap();
        let rewrite_tx = Transaction::new(&table_s0);
        let mut action = super::ReplaceFilesAction::<M>::new()
            .delete_files([input])
            .add_data_files([replacement])
            .set_check_file_existence(true)
            .validate_from_snapshot_id(s0.snapshot_id());
        if pin_data_sequence_to_start {
            action = action.set_new_data_file_sequence_number(s0.sequence_number());
        }
        let rewrite_tx = action.apply(rewrite_tx).unwrap();

        let tx = Transaction::new(&table_s0);
        tx.fast_append()
            .add_data_files(concurrent(&table_s0))
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();

        rewrite_tx.commit(&catalog).await
    }

    /// Reproduces risingwavelabs/iceberg-rust#258 at the transaction level: a deletion vector
    /// committed after the rewrite's starting snapshot for a file the rewrite replaces.
    #[tokio::test]
    async fn test_rewrite_rejects_new_deletion_vector_for_replaced_file() {
        assert_rejects_new_deletion_vector_for_replaced_file::<Rewrite>().await;
    }

    #[tokio::test]
    async fn test_overwrite_rejects_new_deletion_vector_for_replaced_file() {
        assert_rejects_new_deletion_vector_for_replaced_file::<Overwrite>().await;
    }

    async fn assert_rejects_new_deletion_vector_for_replaced_file<M: ReplaceFilesMode>() {
        let result = commit_replace_after_concurrent_deletes::<M>(true, |table| {
            vec![
                conflict_test_file(
                    table,
                    "test/concurrent-dv.puffin",
                    DataContentType::PositionDeletes,
                    300,
                )
                .file_format(DataFileFormat::Puffin)
                .referenced_data_file(Some(CONFLICT_INPUT.to_string()))
                .content_offset(Some(4))
                .content_size_in_bytes(Some(40))
                .record_count(1)
                .build()
                .unwrap(),
            ]
        })
        .await;

        let err = match result {
            Ok(_) => panic!("replace committed over a newer deletion vector for its input"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert!(!err.retryable());
        assert_eq!(conflicting_paths(&err), vec![CONFLICT_INPUT.to_string()]);
    }

    #[tokio::test]
    async fn test_rewrite_new_delete_conflict_rules() {
        type Concurrent = fn(&Table) -> Vec<DataFile>;
        let cases: [(&str, bool, Concurrent, bool); 11] = [
            (
                "referenced position delete for an unrelated file",
                true,
                |t| {
                    vec![conflict_test_position_delete(
                        t,
                        Some(CONFLICT_OTHER),
                        None,
                        300,
                    )]
                },
                false,
            ),
            (
                "file_path bounds containing the input",
                true,
                |t| {
                    vec![conflict_test_position_delete(
                        t,
                        None,
                        Some(("test/a", "test/z")),
                        300,
                    )]
                },
                true,
            ),
            (
                "file_path bounds equal to the input",
                true,
                |t| {
                    vec![conflict_test_position_delete(
                        t,
                        None,
                        Some((CONFLICT_INPUT, CONFLICT_INPUT)),
                        300,
                    )]
                },
                true,
            ),
            (
                "file_path bounds excluding the input",
                true,
                |t| {
                    vec![conflict_test_position_delete(
                        t,
                        None,
                        Some((CONFLICT_OTHER, CONFLICT_OTHER)),
                        300,
                    )]
                },
                false,
            ),
            (
                "unequal file_path bounds outside the input path in the input partition",
                true,
                |t| {
                    vec![conflict_test_position_delete(
                        t,
                        None,
                        Some(("test/x", "test/z")),
                        300,
                    )]
                },
                true,
            ),
            (
                "position delete without bounds in the input partition",
                true,
                |t| vec![conflict_test_position_delete(t, None, None, 300)],
                true,
            ),
            (
                "position delete without bounds in another partition",
                true,
                |t| vec![conflict_test_position_delete(t, None, None, 301)],
                false,
            ),
            (
                "equality delete with replacement data pinned to the start",
                true,
                |t| vec![conflict_test_equality_delete(t, 300)],
                false,
            ),
            (
                "equality delete with replacement data at the commit sequence",
                false,
                |t| vec![conflict_test_equality_delete(t, 300)],
                true,
            ),
            (
                "equality delete in another partition",
                false,
                |t| vec![conflict_test_equality_delete(t, 301)],
                false,
            ),
            (
                "new data file only",
                false,
                |t| {
                    vec![
                        conflict_test_file(
                            t,
                            "test/concurrent-data.parquet",
                            DataContentType::Data,
                            300,
                        )
                        .build()
                        .unwrap(),
                    ]
                },
                false,
            ),
        ];

        let mut failures = Vec::new();
        for (name, pin, concurrent, expect_conflict) in cases {
            match (
                commit_replace_after_concurrent_deletes::<Rewrite>(pin, concurrent).await,
                expect_conflict,
            ) {
                (Ok(_), false) => {}
                (Err(err), true)
                    if err.kind() == ErrorKind::PreconditionFailed
                        && conflicting_paths(&err) == vec![CONFLICT_INPUT.to_string()] => {}
                (result, expected) => failures.push(format!(
                    "{name}: expected conflict={expected}, got {:?}",
                    result.map(|_| "committed")
                )),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Where a test file lives after the partition spec evolves from `identity(x)` (spec 0) to
    /// `identity(y)` (spec 1). Spec 2 is unpartitioned, so its equality deletes are global.
    #[derive(Clone, Copy, Debug)]
    enum CrossSpecPartition {
        X(i64),
        Y(i64),
        Unpartitioned,
    }

    impl CrossSpecPartition {
        fn spec_id_and_partition(self) -> (i32, Struct) {
            match self {
                CrossSpecPartition::X(x) => (0, Struct::from_iter([Some(Literal::long(x))])),
                CrossSpecPartition::Y(y) => (1, Struct::from_iter([Some(Literal::long(y))])),
                CrossSpecPartition::Unpartitioned => (2, Struct::empty()),
            }
        }
    }

    fn cross_spec_file(
        path: &str,
        content: DataContentType,
        partition: CrossSpecPartition,
    ) -> DataFile {
        let (spec_id, partition) = partition.spec_id_and_partition();
        let mut builder = DataFileBuilder::default();
        builder
            .content(content)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(10)
            .partition_spec_id(spec_id)
            .partition(partition);
        if content == DataContentType::EqualityDeletes {
            builder.equality_ids(Some(vec![1]));
        }
        builder.build().unwrap()
    }

    /// Commit the input under spec 0 at S0, evolve the default spec to spec 1, prepare a rewrite
    /// from S0 that adds `replacements`, let another writer commit an equality delete in
    /// `delete_partition`, then commit the rewrite.
    async fn commit_cross_spec_rewrite_after_equality_delete(
        pin_data_sequence_to_start: bool,
        replacements: &[CrossSpecPartition],
        delete_partition: CrossSpecPartition,
    ) -> crate::Result<Table> {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let tx = Transaction::new(&table);
        let table_s0 = tx
            .fast_append()
            .add_data_files([cross_spec_file(
                CONFLICT_INPUT,
                DataContentType::Data,
                CrossSpecPartition::X(300),
            )])
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        let s0 = table_s0.metadata().current_snapshot().unwrap().clone();

        let evolve_spec = crate::TableCommit::builder()
            .ident(table_s0.identifier().clone())
            .requirements(vec![])
            .updates(vec![
                TableUpdate::AddSpec {
                    spec: UnboundPartitionSpec::builder()
                        .with_spec_id(1)
                        .add_partition_field(2, "y", crate::spec::Transform::Identity)
                        .unwrap()
                        .build(),
                },
                TableUpdate::AddSpec {
                    spec: UnboundPartitionSpec::builder().with_spec_id(2).build(),
                },
                TableUpdate::SetDefaultSpec { spec_id: 1 },
            ])
            .build();
        let table_evolved = crate::Catalog::update_table(&catalog, evolve_spec)
            .await
            .unwrap();
        assert_eq!(table_evolved.metadata().default_partition_spec_id(), 1);
        assert!(
            table_evolved
                .metadata()
                .partition_spec_by_id(2)
                .unwrap()
                .is_unpartitioned()
        );

        let rewrite_tx = Transaction::new(&table_evolved);
        let mut action = super::ReplaceFilesAction::<Rewrite>::new()
            .delete_files([cross_spec_file(
                CONFLICT_INPUT,
                DataContentType::Data,
                CrossSpecPartition::X(300),
            )])
            .add_data_files(replacements.iter().enumerate().map(|(index, partition)| {
                cross_spec_file(
                    &format!("test/cross-spec-replacement-{index}.parquet"),
                    DataContentType::Data,
                    *partition,
                )
            }))
            .set_check_file_existence(true)
            .validate_from_snapshot_id(s0.snapshot_id());
        if pin_data_sequence_to_start {
            action = action.set_new_data_file_sequence_number(s0.sequence_number());
        }
        let rewrite_tx = action.apply(rewrite_tx).unwrap();

        let tx = Transaction::new(&table_evolved);
        tx.fast_append()
            .add_data_files([cross_spec_file(
                "test/concurrent-equality-delete.parquet",
                DataContentType::EqualityDeletes,
                delete_partition,
            )])
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();

        rewrite_tx.commit(&catalog).await
    }

    /// A rewrite that moves rows to another partition spec must not change which rows a new
    /// equality delete removes. The reader applies a partition-scoped equality delete only to data
    /// files with the same spec id and partition, so with a pinned data sequence number a new
    /// delete can stop applying to the moved rows (they become visible again) or start applying
    /// to them (they disappear). Both are conflicts.
    #[tokio::test]
    async fn test_rewrite_cross_spec_equality_delete_conflict_rules() {
        use CrossSpecPartition::{Unpartitioned, X, Y};
        let cases: [(&str, bool, &[CrossSpecPartition], CrossSpecPartition, bool); 10] = [
            (
                "pinned: input-spec delete does not apply to the output in a new spec",
                true,
                &[Y(7)],
                X(300),
                true,
            ),
            (
                "pinned: output-spec delete would start to apply to the moved rows",
                true,
                &[Y(7)],
                Y(7),
                true,
            ),
            (
                "pinned: input-spec delete with one of several outputs in a new spec",
                true,
                &[X(300), Y(7)],
                X(300),
                true,
            ),
            (
                "pinned: output-spec delete in a partition with no output",
                true,
                &[Y(7)],
                Y(8),
                false,
            ),
            (
                "pinned: input-spec delete in another partition",
                true,
                &[Y(7)],
                X(301),
                false,
            ),
            (
                "pinned: input-spec delete with the output in the input spec",
                true,
                &[X(300)],
                X(300),
                false,
            ),
            (
                "pinned: global delete applies to input and output",
                true,
                &[Y(7)],
                Unpartitioned,
                false,
            ),
            (
                "pinned: input removed with no output",
                true,
                &[],
                X(300),
                false,
            ),
            (
                "new sequence number: input-spec delete for the input",
                false,
                &[Y(7)],
                X(300),
                true,
            ),
            (
                "new sequence number: output-spec delete is older than the output",
                false,
                &[Y(7)],
                Y(7),
                false,
            ),
        ];

        let mut failures = Vec::new();
        for (name, pin, replacements, delete_partition, expect_conflict) in cases {
            match (
                commit_cross_spec_rewrite_after_equality_delete(
                    pin,
                    replacements,
                    delete_partition,
                )
                .await,
                expect_conflict,
            ) {
                (Ok(_), false) => {}
                (Err(err), true)
                    if err.kind() == ErrorKind::PreconditionFailed
                        && !err.retryable()
                        && conflicting_paths(&err) == vec![CONFLICT_INPUT.to_string()] => {}
                (result, expected) => failures.push(format!(
                    "{name}: expected conflict={expected}, got {:?}",
                    result.map(|_| "committed")
                )),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// A retry that re-prepares from a newer head must validate again, not only the first attempt.
    #[tokio::test]
    async fn test_rewrite_retry_rejects_delete_committed_after_first_attempt() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let input = conflict_test_file(&table, CONFLICT_INPUT, DataContentType::Data, 300)
            .build()
            .unwrap();
        let tx = Transaction::new(&table);
        let table_s0 = tx
            .fast_append()
            .add_data_files([input.clone()])
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        let s0 = table_s0.metadata().current_snapshot().unwrap().clone();
        let action = Arc::new(
            Transaction::new(&table_s0)
                .rewrite_files()
                .delete_files([input])
                .add_data_files([conflict_test_file(
                    &table_s0,
                    "test/conflict-replacement.parquet",
                    DataContentType::Data,
                    300,
                )
                .build()
                .unwrap()])
                .set_new_data_file_sequence_number(s0.sequence_number())
                .validate_from_snapshot_id(s0.snapshot_id()),
        );
        // The first attempt prepares and caches manifests, then loses the race.
        Arc::clone(&action).commit(&table_s0).await.unwrap();

        let tx = Transaction::new(&table_s0);
        let table_s1 = tx
            .fast_append()
            .add_data_files([conflict_test_position_delete(
                &table_s0,
                Some(CONFLICT_INPUT),
                None,
                300,
            )])
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();

        let err = match Arc::clone(&action).commit(&table_s1).await {
            Ok(_) => panic!("retry committed over a newer position delete for its input"),
            Err(err) => err,
        };
        assert_eq!(conflicting_paths(&err), vec![CONFLICT_INPUT.to_string()]);
    }

    #[test]
    fn test_new_deletes_need_a_newer_sequence_number_and_a_new_snapshot() {
        const S1: i64 = 11;
        let new_snapshot_ids = HashSet::from([S1]);
        let delete_file = DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path("test/delete.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition(Struct::empty())
            .build()
            .unwrap();
        let entry = |status: ManifestStatus, snapshot_id: i64, sequence_number: i64| {
            ManifestEntry::builder()
                .status(status)
                .snapshot_id(snapshot_id)
                .sequence_number(sequence_number)
                .data_file(delete_file.clone())
                .build()
        };
        let starting_sequence_number = 5;
        let is_new = |entry: &ManifestEntry| {
            super::is_new_delete(entry, &new_snapshot_ids, starting_sequence_number)
        };

        assert!(is_new(&entry(ManifestStatus::Added, S1, 6)));
        assert!(is_new(&entry(ManifestStatus::Existing, S1, 6)));
        assert!(
            !is_new(&entry(ManifestStatus::Added, S1, 5)),
            "a rewritten delete that keeps its sequence number was already applied at the start"
        );
        assert!(!is_new(&entry(ManifestStatus::Added, 1, 6)));
        assert!(!is_new(&entry(ManifestStatus::Deleted, S1, 6)));
    }

    #[tokio::test]
    async fn test_rewrite_validates_from_an_expired_starting_snapshot() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let input = conflict_test_file(&table, CONFLICT_INPUT, DataContentType::Data, 300)
            .build()
            .unwrap();
        let tx = Transaction::new(&table);
        let table_s0 = tx
            .fast_append()
            .add_data_files([input.clone()])
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        let s0 = table_s0.metadata().current_snapshot_id().unwrap();

        let tx = Transaction::new(&table_s0);
        let table_s1 = tx
            .fast_append()
            .add_data_files([conflict_test_position_delete(
                &table_s0,
                Some(CONFLICT_INPUT),
                None,
                300,
            )])
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        let tx = Transaction::new(&table_s1);
        let table_s1 = tx
            .expire_snapshots()
            .expire_snapshot_ids([s0])
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        assert!(table_s1.metadata().snapshot_by_id(s0).is_none());

        let tx = Transaction::new(&table_s1);
        let err = tx
            .rewrite_files()
            .delete_files([input])
            .add_data_files([conflict_test_file(
                &table_s1,
                "test/conflict-replacement.parquet",
                DataContentType::Data,
                300,
            )
            .build()
            .unwrap()])
            .validate_from_snapshot_id(s0)
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .expect_err("the delete committed after the expired starting snapshot conflicts");
        assert_eq!(conflicting_paths(&err), vec![CONFLICT_INPUT.to_string()]);
    }

    async fn append_to_branch(
        catalog: &impl crate::Catalog,
        table: &Table,
        branch: &str,
        files: Vec<DataFile>,
    ) -> Table {
        let tx = Transaction::new(table);
        tx.fast_append()
            .set_target_branch(branch.to_string())
            .add_data_files(files)
            .apply(tx)
            .unwrap()
            .commit(catalog)
            .await
            .unwrap()
    }

    /// A rewrite on a branch other than `main` reads the history of that branch only: a delete
    /// committed to `main` for the same path is not a conflict, a starting snapshot from `main`
    /// is not an ancestor, and a delete committed to the branch is a conflict.
    #[tokio::test]
    async fn test_rewrite_on_a_branch_validates_against_that_branch_only() {
        const BRANCH: &str = "ingestion";
        let rewrite_on_branch = |table: &Table, input: &DataFile, starting_snapshot_id: i64| {
            let tx = Transaction::new(table);
            tx.rewrite_files()
                .set_target_branch(BRANCH.to_string())
                .delete_files([input.clone()])
                .add_data_files([conflict_test_file(
                    table,
                    "test/conflict-replacement.parquet",
                    DataContentType::Data,
                    300,
                )
                .build()
                .unwrap()])
                .validate_from_snapshot_id(starting_snapshot_id)
                .apply(tx)
                .unwrap()
        };
        let delete_input = |table: &Table| {
            vec![conflict_test_position_delete(
                table,
                Some(CONFLICT_INPUT),
                None,
                300,
            )]
        };

        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let input = conflict_test_file(&table, CONFLICT_INPUT, DataContentType::Data, 300)
            .build()
            .unwrap();
        let table_s0 = append_to_branch(&catalog, &table, BRANCH, vec![input.clone()]).await;
        let s0 = table_s0
            .metadata()
            .snapshot_for_ref(BRANCH)
            .unwrap()
            .snapshot_id();
        let table =
            append_to_branch(&catalog, &table_s0, MAIN_BRANCH, delete_input(&table_s0)).await;
        let main_snapshot_id = table.metadata().current_snapshot_id().unwrap();

        let err = rewrite_on_branch(&table, &input, main_snapshot_id)
            .commit(&catalog)
            .await
            .expect_err("a snapshot on main is not an ancestor of the branch");
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert!(conflicting_paths(&err).is_empty(), "{err}");

        let committed = rewrite_on_branch(&table, &input, s0)
            .commit(&catalog)
            .await
            .expect("a delete on main does not conflict with a rewrite on the branch");
        assert_ne!(
            committed
                .metadata()
                .snapshot_for_ref(BRANCH)
                .unwrap()
                .snapshot_id(),
            s0
        );

        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let table_s0 = append_to_branch(&catalog, &table, BRANCH, vec![input.clone()]).await;
        let s0 = table_s0
            .metadata()
            .snapshot_for_ref(BRANCH)
            .unwrap()
            .snapshot_id();
        let table = append_to_branch(&catalog, &table_s0, BRANCH, delete_input(&table_s0)).await;
        let err = rewrite_on_branch(&table, &input, s0)
            .commit(&catalog)
            .await
            .expect_err("a delete on the branch conflicts");
        assert_eq!(conflicting_paths(&err), vec![CONFLICT_INPUT.to_string()]);
    }

    #[tokio::test]
    async fn test_rewrite_rejects_starting_snapshot_outside_branch_history() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let input = conflict_test_file(&table, CONFLICT_INPUT, DataContentType::Data, 300)
            .build()
            .unwrap();
        let tx = Transaction::new(&table);
        let table_s0 = tx
            .fast_append()
            .add_data_files([input.clone()])
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();

        let action = Arc::new(
            Transaction::new(&table_s0)
                .rewrite_files()
                .delete_files([input])
                .add_data_files([conflict_test_file(
                    &table_s0,
                    "test/conflict-replacement.parquet",
                    DataContentType::Data,
                    300,
                )
                .build()
                .unwrap()])
                .validate_from_snapshot_id(i64::MAX),
        );
        let err = match action.commit(&table_s0).await {
            Ok(_) => panic!("rewrite validated from a snapshot that is not on the branch"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert!(!err.retryable());
    }
}
