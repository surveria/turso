use super::{
    PartitionDescriptor, PartitionKeySource, PartitionLease, PartitionOpenState, PartitionRange,
    PartitionedTable,
};
use crate::numeric::Numeric;
use crate::schema::{BTreeTable, Index};
use crate::storage::btree::{BTreeCursor, BTreeKey, CursorTrait, SavePositionResult};
use crate::sync::Arc;
use crate::types::{
    compare_immutable, value_blob_from_slice, IOResult, ImmutableRecord, IndexInfo, SeekKey,
    SeekOp, SeekResult, Value, ValueRef,
};
use crate::vdbe::Register;
use crate::{Connection, LimboError, Pager, Result};
use std::cmp::Ordering;
use std::collections::BTreeMap;

struct ChildCursor {
    range: PartitionRange,
    _lease: PartitionLease,
    handle: Arc<super::PartitionHandle>,
    cursor: Box<dyn CursorTrait>,
}

struct PendingChild {
    descriptor: Arc<PartitionDescriptor>,
    lease: PartitionLease,
    open_state: PartitionOpenState,
    handle: Option<Arc<super::PartitionHandle>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NavigationKind {
    Rewind,
    Last,
    Next,
    Prev,
    Seek,
    SeekUnpacked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SelectionDirection {
    First,
    Last,
}

enum OrderKey {
    Rowid(i64),
    Record(ImmutableRecord),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LinearKind {
    Exists,
    Count,
    Clear,
    Destroy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InsertPhase {
    CheckOldRow,
    DeleteOldRow,
    Seek,
    Advance,
    Insert,
}

/// A native logical B-tree cursor whose children are ordinary B-trees in one
/// physical database per configured time range. The VDBE still sees one cursor, so triggers,
/// constraints, rowid generation, UPDATE and DELETE keep their normal paths.
pub(crate) struct PartitionedCursor {
    connection: Arc<Connection>,
    main_pager: Arc<Pager>,
    table: Arc<BTreeTable>,
    index: Option<Arc<Index>>,
    metadata: PartitionedTable,
    root_page: i64,
    index_info: Arc<IndexInfo>,
    initial_descriptors: Vec<Arc<PartitionDescriptor>>,
    initial_leases: BTreeMap<PartitionRange, PartitionLease>,
    initialize_next: usize,
    initialized: bool,
    pending_child: Option<PendingChild>,
    children: Vec<ChildCursor>,
    current: Option<usize>,
    null_flag: bool,

    navigation: Option<NavigationKind>,
    navigation_next: usize,
    navigation_advanced: bool,
    seek_advance: bool,
    seek_matches: Vec<bool>,
    selection_active: bool,
    selection_next: usize,
    selection_best: Option<(usize, OrderKey)>,

    linear: Option<LinearKind>,
    linear_next: usize,
    linear_total: usize,
    insert_range: Option<PartitionRange>,
    insert_phase: InsertPhase,
}

impl PartitionedCursor {
    pub(crate) fn new_table(
        connection: Arc<Connection>,
        main_pager: Arc<Pager>,
        table: Arc<BTreeTable>,
        write: bool,
    ) -> Result<Self> {
        let metadata = connection
            .db
            .partition_catalog
            .table(&table.name)
            .ok_or_else(|| {
                LimboError::InternalError(format!(
                    "partition metadata is missing for table '{}'",
                    table.name
                ))
            })?;
        let index_info = if table.has_rowid {
            Arc::new(IndexInfo::default())
        } else {
            let key_info = table.primary_key_columns.iter().map(|(name, order)| {
                let (_, column) = table
                    .get_column(name)
                    .expect("WITHOUT ROWID primary key column exists");
                crate::types::KeyInfo {
                    sort_order: *order,
                    collation: column.collation_opt().unwrap_or_default(),
                    nulls_order: None,
                }
            });
            Arc::new(IndexInfo::new(
                key_info,
                false,
                table.primary_key_columns.len(),
                true,
            )?)
        };
        let root_page = table.root_page;
        Self::new(
            connection, main_pager, table, None, metadata, write, root_page, index_info,
        )
    }

    pub(crate) fn new_index(
        connection: Arc<Connection>,
        main_pager: Arc<Pager>,
        table: Arc<BTreeTable>,
        index: Arc<Index>,
        write: bool,
    ) -> Result<Self> {
        let metadata = connection
            .db
            .partition_catalog
            .table(&table.name)
            .ok_or_else(|| {
                LimboError::InternalError(format!(
                    "partition metadata is missing for table '{}'",
                    table.name
                ))
            })?;
        let root_page = index.root_page;
        let index_info = Arc::new(IndexInfo::new_from_index(&index)?);
        Self::new(
            connection,
            main_pager,
            table,
            Some(index),
            metadata,
            write,
            root_page,
            index_info,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new(
        connection: Arc<Connection>,
        main_pager: Arc<Pager>,
        table: Arc<BTreeTable>,
        index: Option<Arc<Index>>,
        metadata: PartitionedTable,
        write: bool,
        root_page: i64,
        index_info: Arc<IndexInfo>,
    ) -> Result<Self> {
        connection.validate_time_partition_runtime()?;
        #[cfg(feature = "fs")]
        connection.db.partition_catalog.rescan_files()?;
        connection.ensure_partition_access(write)?;
        let initial_descriptors = connection.partition_descriptors_for_cursor()?;
        // Pin the complete statement snapshot before the cursor can yield while
        // opening its first range database. Deletion may hide a range from newer
        // statements, but it must not interrupt this cursor halfway through.
        let mut initial_leases = BTreeMap::new();
        for descriptor in &initial_descriptors {
            initial_leases.insert(
                descriptor.range(),
                connection.acquire_partition_lease(descriptor)?,
            );
        }
        Ok(Self {
            connection,
            main_pager,
            table,
            index,
            metadata,
            root_page,
            index_info,
            initial_descriptors,
            initial_leases,
            initialize_next: 0,
            initialized: false,
            pending_child: None,
            children: Vec::new(),
            current: None,
            null_flag: false,
            navigation: None,
            navigation_next: 0,
            navigation_advanced: false,
            seek_advance: false,
            seek_matches: Vec::new(),
            selection_active: false,
            selection_next: 0,
            selection_best: None,
            linear: None,
            linear_next: 0,
            linear_total: 0,
            insert_range: None,
            insert_phase: InsertPhase::CheckOldRow,
        })
    }

    fn ensure_initialized(&mut self) -> Result<IOResult<()>> {
        if self.initialized {
            return Ok(IOResult::Done(()));
        }
        while self.initialize_next < self.initial_descriptors.len() {
            let descriptor = self.initial_descriptors[self.initialize_next].clone();
            crate::return_if_io!(self.ensure_child(descriptor));
            self.initialize_next += 1;
        }
        self.initialized = true;
        Ok(IOResult::Done(()))
    }

    fn ensure_child(&mut self, descriptor: Arc<PartitionDescriptor>) -> Result<IOResult<usize>> {
        if let Some(position) = self
            .children
            .iter()
            .position(|child| child.range == descriptor.range())
        {
            return Ok(IOResult::Done(position));
        }
        if self.pending_child.is_none() {
            let lease = self
                .initial_leases
                .remove(&descriptor.range())
                .map(Ok)
                .unwrap_or_else(|| self.connection.acquire_partition_lease(&descriptor))?;
            self.pending_child = Some(PendingChild {
                descriptor: descriptor.clone(),
                lease,
                open_state: PartitionOpenState::default(),
                handle: None,
            });
        }
        let pending = self
            .pending_child
            .as_mut()
            .expect("pending partition child was initialized");
        if pending.descriptor.range() != descriptor.range() {
            return Err(LimboError::InternalError(
                "partition cursor attempted to open two range files concurrently".to_string(),
            ));
        }
        if pending.handle.is_none() {
            let handle = crate::return_if_io!(self
                .connection
                .ensure_partition_handle_nonblock(descriptor.clone(), &mut pending.open_state,));
            pending.handle = Some(handle);
        }
        let handle = pending
            .handle
            .as_ref()
            .expect("partition handle was initialized")
            .clone();
        let physical_schema = handle.connection.schema.read();
        let physical_table = physical_schema
            .get_btree_table(&self.table.name)
            .ok_or_else(|| {
                LimboError::Corrupt(format!(
                    "time-range database '{}' is missing table '{}'",
                    descriptor.path().display(),
                    self.table.name
                ))
            })?;
        let mut cursor: Box<dyn CursorTrait> = if let Some(index) = self.index.as_ref() {
            let physical_index = physical_schema
                .get_index(&self.table.name, &index.name)
                .ok_or_else(|| {
                    LimboError::Corrupt(format!(
                        "time-range database '{}' is missing index '{}'",
                        descriptor.path().display(),
                        index.name
                    ))
                })?;
            Box::new(BTreeCursor::new_index(
                handle.pager.clone(),
                physical_index.root_page,
                index,
                index.columns.len(),
            )?)
        } else if self.table.has_rowid {
            Box::new(BTreeCursor::new_table(
                handle.pager.clone(),
                physical_table.root_page,
                self.table.columns().len(),
            ))
        } else {
            Box::new(BTreeCursor::new_without_rowid_table(
                handle.pager.clone(),
                physical_table.root_page,
                &self.table,
                self.table.columns().len(),
            ))
        };
        drop(physical_schema);
        if !handle.pager.holds_read_lock() {
            handle.pager.begin_read_tx()?;
        }
        crate::return_if_io!(self
            .connection
            .open_named_savepoints_on_partition_pager(&handle.pager));
        cursor.register_with_pager();
        cursor.set_null_flag(self.null_flag);
        let pending = self
            .pending_child
            .take()
            .expect("completed pending child exists");
        let current_range = self.current.map(|current| self.children[current].range);
        self.children.push(ChildCursor {
            range: descriptor.range(),
            _lease: pending.lease,
            handle,
            cursor,
        });
        self.children.sort_by_key(|child| child.range);
        self.current = current_range.and_then(|range_start| {
            self.children
                .iter()
                .position(|child| child.range == range_start)
        });
        let position = self
            .children
            .iter()
            .position(|child| child.range == descriptor.range())
            .expect("inserted partition child is present");
        Ok(IOResult::Done(position))
    }

    fn ensure_child_write(&mut self, child: usize) -> Result<IOResult<()>> {
        self.connection.ensure_partition_access(true)?;
        let pager = self.children[child].handle.pager.clone();
        if !pager.holds_write_lock() {
            crate::return_if_io!(pager.begin_write_tx(self.connection.wal_auto_actions()));
        }
        crate::return_if_io!(self.connection.enroll_partition_statement_pager(&pager));
        Ok(IOResult::Done(()))
    }

    fn begin_navigation(&mut self, kind: NavigationKind) -> Result<()> {
        match self.navigation {
            None => {
                self.navigation = Some(kind);
                self.navigation_next = 0;
                self.navigation_advanced = false;
                self.seek_advance = false;
                self.seek_matches.clear();
                if matches!(kind, NavigationKind::Seek | NavigationKind::SeekUnpacked) {
                    self.seek_matches.resize(self.children.len(), false);
                }
            }
            Some(active) if active == kind => {}
            Some(active) => {
                return Err(LimboError::InternalError(format!(
                    "partition cursor navigation changed from {active:?} to {kind:?} across IO"
                )))
            }
        }
        Ok(())
    }

    fn finish_navigation(&mut self) {
        self.navigation = None;
        self.navigation_next = 0;
        self.navigation_advanced = false;
        self.seek_advance = false;
        self.seek_matches.clear();
    }

    fn order_key(&mut self, child: usize) -> Result<IOResult<Option<OrderKey>>> {
        if !self.children[child].cursor.has_record() {
            return Ok(IOResult::Done(None));
        }
        if self.index.is_none() && self.table.has_rowid {
            return Ok(IOResult::Done(
                crate::return_if_io!(self.children[child].cursor.rowid()).map(OrderKey::Rowid),
            ));
        }
        let Some(record) = crate::return_if_io!(self.children[child].cursor.record()) else {
            return Ok(IOResult::Done(None));
        };
        let payload = value_blob_from_slice(record.get_payload())?;
        Ok(IOResult::Done(Some(OrderKey::Record(
            ImmutableRecord::from_bin_record(payload),
        ))))
    }

    fn compare_order_keys(&self, left: &OrderKey, right: &OrderKey) -> Result<Ordering> {
        match (left, right) {
            (OrderKey::Rowid(left), OrderKey::Rowid(right)) => Ok(left.cmp(right)),
            (OrderKey::Record(left), OrderKey::Record(right)) => Ok(compare_immutable(
                left.get_values()?,
                right.get_values()?,
                &self.index_info.key_info,
            )),
            _ => Err(LimboError::InternalError(
                "partition cursor mixed rowid and record order keys".to_string(),
            )),
        }
    }

    fn select_best(&mut self, direction: SelectionDirection) -> Result<IOResult<()>> {
        if !self.selection_active {
            self.selection_active = true;
            self.selection_next = 0;
            self.selection_best = None;
        }
        while self.selection_next < self.children.len() {
            let child = self.selection_next;
            if matches!(
                self.navigation,
                Some(NavigationKind::Seek | NavigationKind::SeekUnpacked)
            ) && !self.seek_matches[child]
            {
                self.selection_next += 1;
                continue;
            }
            let key = crate::return_if_io!(self.order_key(child));
            if let Some(key) = key {
                let replace = match self.selection_best.as_ref() {
                    None => true,
                    Some((_, best)) => {
                        let order = self.compare_order_keys(&key, best)?;
                        match direction {
                            SelectionDirection::First => order.is_lt(),
                            SelectionDirection::Last => order.is_gt(),
                        }
                    }
                };
                if replace {
                    self.selection_best = Some((child, key));
                }
            }
            self.selection_next += 1;
        }
        self.current = self.selection_best.take().map(|(child, _)| child);
        self.selection_active = false;
        self.selection_next = 0;
        Ok(IOResult::Done(()))
    }

    fn position_all_rewind(&mut self) -> Result<IOResult<()>> {
        while self.navigation_next < self.children.len() {
            crate::return_if_io!(self.children[self.navigation_next].cursor.rewind());
            self.navigation_next += 1;
        }
        crate::return_if_io!(self.select_best(SelectionDirection::First));
        Ok(IOResult::Done(()))
    }

    fn position_all_last(&mut self) -> Result<IOResult<()>> {
        while self.navigation_next < self.children.len() {
            crate::return_if_io!(self.children[self.navigation_next].cursor.last());
            self.navigation_next += 1;
        }
        crate::return_if_io!(self.select_best(SelectionDirection::Last));
        Ok(IOResult::Done(()))
    }

    fn finish_seek_child(&mut self, seek_op: SeekOp) -> Result<IOResult<()>> {
        if self.seek_advance {
            match seek_op.iteration_direction() {
                crate::translate::plan::IterationDirection::Forwards => {
                    crate::return_if_io!(self.children[self.navigation_next].cursor.next());
                }
                crate::translate::plan::IterationDirection::Backwards => {
                    crate::return_if_io!(self.children[self.navigation_next].cursor.prev());
                }
            }
            self.seek_matches[self.navigation_next] =
                self.children[self.navigation_next].cursor.has_record();
            self.seek_advance = false;
            self.navigation_next += 1;
        }
        Ok(IOResult::Done(()))
    }

    fn timestamp_for_table_key(&self, key: &BTreeKey<'_>) -> Result<i64> {
        if self.metadata.partition_key_source == PartitionKeySource::Rowid {
            return key.maybe_rowid().ok_or_else(|| {
                LimboError::InternalError(format!(
                    "rowid partition key for table '{}' is missing",
                    self.table.name
                ))
            });
        }
        let PartitionKeySource::RecordColumn(column) = self.metadata.partition_key_source else {
            unreachable!();
        };
        let record = key.get_record().ok_or_else(|| {
            LimboError::InternalError(format!(
                "partitioned table '{}' insert has no record",
                self.table.name
            ))
        })?;
        match record.get_value_opt(column) {
            Some(ValueRef::Numeric(Numeric::Integer(timestamp))) => Ok(timestamp),
            Some(value) => Err(LimboError::Constraint(format!(
                "partition column '{}' of table '{}' must contain an INTEGER microsecond timestamp, got {value}",
                self.metadata.partition_column,
                self.table.name,
            ))),
            None => Err(LimboError::Constraint(format!(
                "partition column '{}' of table '{}' is missing from the inserted record",
                self.metadata.partition_column,
                self.table.name,
            ))),
        }
    }

    fn descriptor_for_timestamp(&self, timestamp_micros: i64) -> Result<Arc<PartitionDescriptor>> {
        let range = self
            .connection
            .db
            .partition_catalog
            .range_for_timestamp(timestamp_micros)?;
        if let Some(descriptor) = self
            .children
            .iter()
            .find(|child| child.range == range)
            .map(|child| child.handle.descriptor.clone())
            .or_else(|| {
                self.pending_child
                    .as_ref()
                    .filter(|pending| pending.descriptor.range() == range)
                    .map(|pending| pending.descriptor.clone())
            })
            .or_else(|| {
                self.initial_descriptors
                    .iter()
                    .find(|descriptor| descriptor.range() == range)
                    .cloned()
            })
        {
            return Ok(descriptor);
        }
        self.connection
            .db
            .partition_catalog
            .resolve(timestamp_micros)
    }

    fn index_rowid(key: &BTreeKey<'_>) -> Result<i64> {
        let BTreeKey::IndexKey(record) = key else {
            return Err(LimboError::InternalError(
                "partitioned index insert received a table key".to_string(),
            ));
        };
        match record.last_value().transpose()? {
            Some(ValueRef::Numeric(Numeric::Integer(rowid))) => Ok(rowid),
            _ => Err(LimboError::InternalError(
                "partitioned index key has no integer rowid".to_string(),
            )),
        }
    }

    fn begin_linear(&mut self, kind: LinearKind) -> Result<()> {
        match self.linear {
            None => {
                self.linear = Some(kind);
                self.linear_next = 0;
                self.linear_total = 0;
                if kind == LinearKind::Exists {
                    self.current = None;
                }
            }
            Some(active) if active == kind => {}
            Some(active) => {
                return Err(LimboError::InternalError(format!(
                    "partition cursor operation changed from {active:?} to {kind:?} across IO"
                )))
            }
        }
        Ok(())
    }

    fn finish_linear(&mut self) {
        self.linear = None;
        self.linear_next = 0;
        self.linear_total = 0;
    }

    fn current_table_timestamp(
        &mut self,
        current: usize,
        rowid: i64,
    ) -> Result<IOResult<Option<i64>>> {
        if self.index.is_some() {
            return Ok(IOResult::Done(None));
        }
        let timestamp = match self.metadata.partition_key_source {
            PartitionKeySource::Rowid => rowid,
            PartitionKeySource::RecordColumn(column) => {
                let Some(record) = crate::return_if_io!(self.children[current].cursor.record())
                else {
                    return Ok(IOResult::Done(None));
                };
                match record.get_value_opt(column) {
                    Some(ValueRef::Numeric(Numeric::Integer(timestamp))) => timestamp,
                    Some(value) => {
                        return Err(LimboError::Corrupt(format!(
                            "partition column '{}' of table '{}' contains {value}",
                            self.metadata.partition_column, self.table.name,
                        )))
                    }
                    None => {
                        return Err(LimboError::Corrupt(format!(
                            "partition column '{}' of table '{}' is missing",
                            self.metadata.partition_column, self.table.name,
                        )))
                    }
                }
            }
        };
        Ok(IOResult::Done(Some(timestamp)))
    }

    fn remember_current_route(&mut self, rowid: i64) -> Result<IOResult<()>> {
        let Some(current) = self.current else {
            return Ok(IOResult::Done(()));
        };
        let range = self.children[current].range;
        if let Some(timestamp) = crate::return_if_io!(self.current_table_timestamp(current, rowid))
        {
            self.connection
                .remember_partition_route(&self.table.name, rowid, range, timestamp);
        } else {
            self.connection
                .remember_partition_range(&self.table.name, rowid, range);
        }
        Ok(IOResult::Done(()))
    }

    fn descriptor_for_unchanged_table_row(
        &mut self,
        key: &BTreeKey<'_>,
        timestamp: i64,
    ) -> Result<IOResult<Option<Arc<PartitionDescriptor>>>> {
        let Some(rowid) = key.maybe_rowid() else {
            return Ok(IOResult::Done(None));
        };
        let Some(current) = self.current else {
            return Ok(IOResult::Done(None));
        };
        if !self.children[current].cursor.has_record() {
            return Ok(IOResult::Done(None));
        }
        let current_rowid = crate::return_if_io!(self.children[current].cursor.rowid());
        if current_rowid != Some(rowid) {
            return Ok(IOResult::Done(None));
        }
        if crate::return_if_io!(self.current_table_timestamp(current, rowid)) != Some(timestamp) {
            return Ok(IOResult::Done(None));
        }
        Ok(IOResult::Done(Some(
            self.children[current].handle.descriptor.clone(),
        )))
    }

    fn current_cursor(&mut self) -> Option<&mut dyn CursorTrait> {
        let current = self.current?;
        Some(self.children[current].cursor.as_mut())
    }
}

impl CursorTrait for PartitionedCursor {
    fn last(&mut self) -> Result<IOResult<()>> {
        crate::return_if_io!(self.ensure_initialized());
        self.begin_navigation(NavigationKind::Last)?;
        crate::return_if_io!(self.position_all_last());
        self.finish_navigation();
        Ok(IOResult::Done(()))
    }

    fn next(&mut self) -> Result<IOResult<()>> {
        crate::return_if_io!(self.ensure_initialized());
        self.begin_navigation(NavigationKind::Next)?;
        if !self.navigation_advanced {
            if let Some(current) = self.current {
                crate::return_if_io!(self.children[current].cursor.next());
            }
            self.navigation_advanced = true;
        }
        crate::return_if_io!(self.select_best(SelectionDirection::First));
        self.finish_navigation();
        Ok(IOResult::Done(()))
    }

    fn prev(&mut self) -> Result<IOResult<()>> {
        crate::return_if_io!(self.ensure_initialized());
        self.begin_navigation(NavigationKind::Prev)?;
        if !self.navigation_advanced {
            if let Some(current) = self.current {
                crate::return_if_io!(self.children[current].cursor.prev());
            }
            self.navigation_advanced = true;
        }
        crate::return_if_io!(self.select_best(SelectionDirection::Last));
        self.finish_navigation();
        Ok(IOResult::Done(()))
    }

    fn rowid(&mut self) -> Result<IOResult<Option<i64>>> {
        let Some(current) = self.current else {
            return Ok(IOResult::Done(None));
        };
        let rowid = crate::return_if_io!(self.children[current].cursor.rowid());
        if let Some(rowid) = rowid {
            crate::return_if_io!(self.remember_current_route(rowid));
        }
        Ok(IOResult::Done(rowid))
    }

    fn blob_read_column(
        &mut self,
        column: usize,
        off: usize,
        len: usize,
        out: &mut crate::ValueBlob,
    ) -> Result<IOResult<()>> {
        self.current_cursor()
            .ok_or(LimboError::BlobHandleExpired)?
            .blob_read_column(column, off, len, out)
    }

    fn blob_write_column(
        &mut self,
        column: usize,
        off: usize,
        data: &[u8],
    ) -> Result<IOResult<()>> {
        let current = self.current.ok_or(LimboError::BlobHandleExpired)?;
        crate::return_if_io!(self.ensure_child_write(current));
        self.current_cursor()
            .ok_or(LimboError::BlobHandleExpired)?
            .blob_write_column(column, off, data)
    }

    fn blob_column_len(&mut self, column: usize) -> Result<IOResult<usize>> {
        self.current_cursor()
            .ok_or(LimboError::BlobHandleExpired)?
            .blob_column_len(column)
    }

    fn note_external_row_write(&mut self, rowid: Option<i64>) {
        for child in &mut self.children {
            child.cursor.note_external_row_write(rowid);
        }
    }

    fn record(&mut self) -> Result<IOResult<Option<&ImmutableRecord>>> {
        let Some(current) = self.current else {
            return Ok(IOResult::Done(None));
        };
        self.children[current].cursor.record()
    }

    fn seek(&mut self, key: SeekKey<'_>, op: SeekOp) -> Result<IOResult<SeekResult>> {
        crate::return_if_io!(self.ensure_initialized());
        self.begin_navigation(NavigationKind::Seek)?;
        while self.navigation_next < self.children.len() {
            if self.seek_advance {
                crate::return_if_io!(self.finish_seek_child(op));
                continue;
            }
            match crate::return_if_io!(self.children[self.navigation_next]
                .cursor
                .seek(key.clone(), op))
            {
                SeekResult::TryAdvance => self.seek_advance = true,
                SeekResult::Found => {
                    self.seek_matches[self.navigation_next] = true;
                    self.navigation_next += 1;
                }
                SeekResult::NotFound => self.navigation_next += 1,
            }
        }
        let direction = match op.iteration_direction() {
            crate::translate::plan::IterationDirection::Forwards => SelectionDirection::First,
            crate::translate::plan::IterationDirection::Backwards => SelectionDirection::Last,
        };
        crate::return_if_io!(self.select_best(direction));
        self.finish_navigation();
        Ok(IOResult::Done(if self.current.is_some() {
            SeekResult::Found
        } else {
            SeekResult::NotFound
        }))
    }

    fn seek_unpacked(
        &mut self,
        registers: &[Register],
        op: SeekOp,
    ) -> Result<IOResult<SeekResult>> {
        crate::return_if_io!(self.ensure_initialized());
        self.begin_navigation(NavigationKind::SeekUnpacked)?;
        while self.navigation_next < self.children.len() {
            if self.seek_advance {
                crate::return_if_io!(self.finish_seek_child(op));
                continue;
            }
            match crate::return_if_io!(self.children[self.navigation_next]
                .cursor
                .seek_unpacked(registers, op))
            {
                SeekResult::TryAdvance => self.seek_advance = true,
                SeekResult::Found => {
                    self.seek_matches[self.navigation_next] = true;
                    self.navigation_next += 1;
                }
                SeekResult::NotFound => self.navigation_next += 1,
            }
        }
        let direction = match op.iteration_direction() {
            crate::translate::plan::IterationDirection::Forwards => SelectionDirection::First,
            crate::translate::plan::IterationDirection::Backwards => SelectionDirection::Last,
        };
        crate::return_if_io!(self.select_best(direction));
        self.finish_navigation();
        Ok(IOResult::Done(if self.current.is_some() {
            SeekResult::Found
        } else {
            SeekResult::NotFound
        }))
    }

    fn insert(&mut self, key: &BTreeKey) -> Result<IOResult<()>> {
        let descriptor = if self.index.is_none() {
            let timestamp = self.timestamp_for_table_key(key)?;
            let routed = key.maybe_rowid().and_then(|rowid| {
                self.connection
                    .partition_route(&self.table.name, rowid)
                    .filter(|route| route.timestamp_micros == Some(timestamp))
            });
            if let Some(route) = routed {
                self.connection
                    .db
                    .partition_catalog
                    .descriptor_for_range(route.range)
                    .ok_or_else(|| {
                        LimboError::InternalError(format!(
                            "time partition route [{}, {}) is absent from the partition catalog",
                            route.range.start, route.range.end
                        ))
                    })?
            } else if let Some(descriptor) =
                crate::return_if_io!(self.descriptor_for_unchanged_table_row(key, timestamp))
            {
                descriptor
            } else {
                self.descriptor_for_timestamp(timestamp)?
            }
        } else {
            let rowid = Self::index_rowid(key)?;
            let route = self
                .connection
                .partition_route(&self.table.name, rowid)
                .ok_or_else(|| {
                    LimboError::InternalError(format!(
                        "no time-range route recorded for index '{}' rowid {rowid}",
                        self.index.as_ref().unwrap().name
                    ))
                })?;
            self.connection
                .db
                .partition_catalog
                .descriptor_for_range(route.range)
                .ok_or_else(|| {
                    LimboError::InternalError(format!(
                        "time partition route [{}, {}) is absent from the partition catalog",
                        route.range.start, route.range.end
                    ))
                })?
        };
        let child = crate::return_if_io!(self.ensure_child(descriptor.clone()));
        crate::return_if_io!(self.ensure_child_write(child));
        match self.insert_range {
            None => self.insert_range = Some(descriptor.range()),
            Some(range) if range == descriptor.range() => {}
            Some(range) => {
                return Err(LimboError::InternalError(format!(
                    "partition insert route changed from [{}, {}) to [{}, {}) across IO",
                    range.start,
                    range.end,
                    descriptor.range().start,
                    descriptor.range().end,
                )))
            }
        }
        loop {
            match self.insert_phase {
                InsertPhase::CheckOldRow => {
                    let old_child = self.current.filter(|current| {
                        self.index.is_none()
                            && self.children[*current].range != descriptor.range()
                            && self.children[*current].cursor.has_record()
                    });
                    let moving_existing_row = if let Some(old_child) = old_child {
                        let old_rowid =
                            crate::return_if_io!(self.children[old_child].cursor.rowid());
                        old_rowid.is_some() && old_rowid == key.maybe_rowid()
                    } else {
                        false
                    };
                    self.insert_phase = if moving_existing_row {
                        InsertPhase::DeleteOldRow
                    } else {
                        InsertPhase::Seek
                    };
                }
                InsertPhase::DeleteOldRow => {
                    let old_child = self.current.ok_or_else(|| {
                        LimboError::InternalError(
                            "partition row move lost its source cursor".to_string(),
                        )
                    })?;
                    crate::return_if_io!(self.ensure_child_write(old_child));
                    crate::return_if_io!(self.children[old_child].cursor.delete());
                    self.current = None;
                    self.insert_phase = InsertPhase::Seek;
                }
                InsertPhase::Seek => {
                    let seek_key = match key {
                        BTreeKey::TableRowId((rowid, _)) => SeekKey::TableRowId(*rowid),
                        BTreeKey::IndexKey(record) => SeekKey::IndexKey(record.reborrow()),
                    };
                    self.insert_phase = match crate::return_if_io!(self.children[child]
                        .cursor
                        .seek(seek_key, SeekOp::GE { eq_only: true }))
                    {
                        SeekResult::TryAdvance => InsertPhase::Advance,
                        SeekResult::Found | SeekResult::NotFound => InsertPhase::Insert,
                    };
                }
                InsertPhase::Advance => {
                    crate::return_if_io!(self.children[child].cursor.next());
                    self.insert_phase = InsertPhase::Insert;
                }
                InsertPhase::Insert => {
                    crate::return_if_io!(self.children[child].cursor.insert(key));
                    self.insert_range = None;
                    self.insert_phase = InsertPhase::CheckOldRow;
                    break;
                }
            }
        }
        self.current = Some(child);
        if self.index.is_none() {
            if let Some(rowid) = key.maybe_rowid() {
                self.connection.remember_partition_route(
                    &self.table.name,
                    rowid,
                    descriptor.range(),
                    self.timestamp_for_table_key(key)?,
                );
            }
        }
        Ok(IOResult::Done(()))
    }

    fn delete(&mut self) -> Result<IOResult<()>> {
        let Some(current) = self.current else {
            return Ok(IOResult::Done(()));
        };
        crate::return_if_io!(self.ensure_child_write(current));
        self.children[current].cursor.delete()
    }

    fn set_null_flag(&mut self, flag: bool) {
        self.null_flag = flag;
        for child in &mut self.children {
            child.cursor.set_null_flag(flag);
        }
    }

    fn get_null_flag(&self) -> bool {
        self.null_flag
    }

    fn exists(&mut self, key: &Value) -> Result<IOResult<bool>> {
        crate::return_if_io!(self.ensure_initialized());
        self.begin_linear(LinearKind::Exists)?;
        while self.linear_next < self.children.len() {
            if crate::return_if_io!(self.children[self.linear_next].cursor.exists(key)) {
                self.current = Some(self.linear_next);
                self.finish_linear();
                return Ok(IOResult::Done(true));
            }
            self.linear_next += 1;
        }
        self.finish_linear();
        Ok(IOResult::Done(false))
    }

    fn clear_btree(&mut self) -> Result<IOResult<Option<usize>>> {
        crate::return_if_io!(self.ensure_initialized());
        self.begin_linear(LinearKind::Clear)?;
        while self.linear_next < self.children.len() {
            crate::return_if_io!(self.ensure_child_write(self.linear_next));
            if let Some(count) =
                crate::return_if_io!(self.children[self.linear_next].cursor.clear_btree())
            {
                self.linear_total = self.linear_total.saturating_add(count);
            }
            self.linear_next += 1;
        }
        let total = self.linear_total;
        self.finish_linear();
        Ok(IOResult::Done(Some(total)))
    }

    fn btree_destroy(&mut self) -> Result<IOResult<Option<usize>>> {
        crate::return_if_io!(self.ensure_initialized());
        self.begin_linear(LinearKind::Destroy)?;
        while self.linear_next < self.children.len() {
            crate::return_if_io!(self.ensure_child_write(self.linear_next));
            if let Some(root) =
                crate::return_if_io!(self.children[self.linear_next].cursor.btree_destroy())
            {
                self.linear_total = self.linear_total.saturating_add(root);
            }
            self.linear_next += 1;
        }
        let total = self.linear_total;
        self.finish_linear();
        Ok(IOResult::Done(Some(total)))
    }

    fn count(&mut self) -> Result<IOResult<usize>> {
        crate::return_if_io!(self.ensure_initialized());
        self.begin_linear(LinearKind::Count)?;
        while self.linear_next < self.children.len() {
            let count = crate::return_if_io!(self.children[self.linear_next].cursor.count());
            self.linear_total = self.linear_total.saturating_add(count);
            self.linear_next += 1;
        }
        let total = self.linear_total;
        self.finish_linear();
        Ok(IOResult::Done(total))
    }

    fn is_empty(&self) -> bool {
        self.initialized && self.children.iter().all(|child| child.cursor.is_empty())
    }

    fn root_page(&self) -> i64 {
        self.root_page
    }

    fn rewind(&mut self) -> Result<IOResult<()>> {
        crate::return_if_io!(self.ensure_initialized());
        self.begin_navigation(NavigationKind::Rewind)?;
        crate::return_if_io!(self.position_all_rewind());
        self.finish_navigation();
        Ok(IOResult::Done(()))
    }

    fn has_record(&self) -> bool {
        self.current
            .is_some_and(|current| self.children[current].cursor.has_record())
    }

    fn set_has_record(&mut self, has_record: bool) {
        if let Some(current) = self.current {
            self.children[current].cursor.set_has_record(has_record);
        }
        if !has_record {
            self.current = None;
        }
    }

    fn get_index_info(&self) -> &Arc<IndexInfo> {
        &self.index_info
    }

    fn seek_end(&mut self) -> Result<IOResult<()>> {
        self.last()
    }

    fn seek_to_last(&mut self) -> Result<IOResult<()>> {
        self.last()
    }

    fn invalidate_record(&mut self) {
        for child in &mut self.children {
            child.cursor.invalidate_record();
        }
    }

    fn has_rowid(&self) -> bool {
        self.index.is_none() && self.table.has_rowid
    }

    fn get_pager(&self) -> Arc<Pager> {
        self.main_pager.clone()
    }

    fn get_skip_advance(&self) -> bool {
        self.current
            .is_some_and(|current| self.children[current].cursor.get_skip_advance())
    }

    fn invalidate_btree_cache(&mut self) {
        for child in &mut self.children {
            child.cursor.invalidate_btree_cache();
        }
        self.current = None;
    }

    fn try_save_position_for_external_balance(&mut self) -> Result<IOResult<SavePositionResult>> {
        let Some(current) = self.current else {
            return Ok(IOResult::Done(SavePositionResult::MustInvalidate));
        };
        self.children[current]
            .cursor
            .try_save_position_for_external_balance()
    }
}
