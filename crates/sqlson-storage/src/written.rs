//! Immutable in-memory pages for written tables and their scan stream.

use std::cmp::Ordering;
use std::sync::Arc;

use sqlson_types::{
    Batch, BatchBuilder, ColumnStatistics, Error, Result, ScanExpr, ScanMorsel, ScanMorselSource,
    ScanPredicate, ScanRequest, Schema, TableStatistics, Value, ValueRef, compare_values,
};

use crate::buffer::{BufferPool, PageKey};

/// Rows per written-table page.
pub(crate) const WRITE_PAGE_ROWS: usize = 1024;

/// One immutable page of rows.
pub(crate) type Page = Arc<Vec<Vec<Value>>>;

/// A committed version of a written table.
#[derive(Debug)]
pub(crate) struct WrittenTable {
    pub(crate) name: String,
    pub(crate) schema: Arc<Schema>,
    /// Unique generation id used as part of buffer pool keys.
    pub(crate) id: u64,
    pub(crate) pages: Vec<Page>,
}

impl WrittenTable {
    pub(crate) fn from_rows(
        name: String,
        schema: Arc<Schema>,
        id: u64,
        rows: Vec<Vec<Value>>,
    ) -> Self {
        let mut pages = Vec::new();
        let mut iter = rows.into_iter();
        loop {
            let mut chunk = Vec::with_capacity(WRITE_PAGE_ROWS);
            for _ in 0..WRITE_PAGE_ROWS {
                match iter.next() {
                    Some(row) => chunk.push(row),
                    None => break,
                }
            }
            if chunk.is_empty() {
                break;
            }
            pages.push(Arc::new(chunk));
        }
        Self {
            name,
            schema,
            id,
            pages,
        }
    }

    /// Builds a new version with `new_rows` appended.
    ///
    /// Full pages are shared with the old version; only a partial trailing
    /// page is copied and combined with the new rows.
    pub(crate) fn with_appended_rows(&self, id: u64, new_rows: Vec<Vec<Value>>) -> Self {
        let mut pages = self.pages.clone();
        let mut pending = Vec::new();
        if let Some(last) = pages.last() {
            if last.len() < WRITE_PAGE_ROWS {
                if let Some(last) = pages.pop() {
                    pending.extend(last.iter().cloned());
                }
            }
        }
        pending.extend(new_rows);
        let mut iter = pending.into_iter();
        loop {
            let mut chunk = Vec::with_capacity(WRITE_PAGE_ROWS);
            for _ in 0..WRITE_PAGE_ROWS {
                match iter.next() {
                    Some(row) => chunk.push(row),
                    None => break,
                }
            }
            if chunk.is_empty() {
                break;
            }
            pages.push(Arc::new(chunk));
        }
        Self {
            name: self.name.clone(),
            schema: Arc::clone(&self.schema),
            id,
            pages,
        }
    }

    pub(crate) fn row_count(&self) -> usize {
        self.pages.iter().map(|page| page.len()).sum()
    }

    pub(crate) fn rows(&self) -> impl Iterator<Item = &Vec<Value>> {
        self.pages.iter().flat_map(|page| page.iter())
    }

    /// Computes row and column statistics over the written rows.
    pub(crate) fn statistics(&self) -> Result<TableStatistics> {
        let mut columns = vec![
            ColumnStatistics {
                null_count: 0,
                min: None,
                max: None,
            };
            self.schema.len()
        ];
        let mut row_count = 0usize;
        for row in self.rows() {
            row_count += 1;
            for (index, value) in row.iter().enumerate() {
                let Some(statistics) = columns.get_mut(index) else {
                    continue;
                };
                if value.is_null() {
                    statistics.null_count += 1;
                } else {
                    update_min_max(statistics, value)?;
                }
            }
        }
        Ok(TableStatistics { row_count, columns })
    }

    /// Starts a scan of `table` with `projection`.
    pub(crate) fn scan(
        table: Arc<Self>,
        projection: &[usize],
        pool: Arc<BufferPool>,
    ) -> Result<WrittenBatchStream> {
        Self::scan_with(
            table,
            &ScanRequest {
                projection: projection.to_vec(),
                ..ScanRequest::default()
            },
            pool,
        )
    }

    /// Starts a scan honoring projection, predicate, limit and statistics hints.
    pub(crate) fn scan_with(
        table: Arc<Self>,
        request: &ScanRequest,
        pool: Arc<BufferPool>,
    ) -> Result<WrittenBatchStream> {
        if request.projection.is_empty() {
            return Err(Error::Internal(
                "scan projection must contain at least one column".to_string(),
            ));
        }
        let schema = Arc::new(table.schema.project(&request.projection)?);
        let predicate = request
            .predicate
            .as_ref()
            .and_then(ScanPredicate::as_expr)
            .cloned();
        if let Some(predicate) = &predicate {
            predicate.validate_columns(request.projection.len())?;
        }
        let pruned = if request.statistics {
            match &predicate {
                Some(predicate) => {
                    let statistics = table.statistics()?;
                    let mut projected = Vec::with_capacity(request.projection.len());
                    let mut valid = true;
                    for index in &request.projection {
                        match statistics.columns.get(*index) {
                            Some(column) => projected.push(column.clone()),
                            None => {
                                valid = false;
                                break;
                            }
                        }
                    }
                    valid && !predicate.can_match(statistics.row_count, &projected)
                }
                None => false,
            }
        } else {
            false
        };
        let (predicate, remaining) = if pruned {
            (None, Some(0))
        } else {
            (predicate, request.limit)
        };
        Ok(Self::scan_pages(
            table,
            request,
            schema,
            pool,
            0,
            usize::MAX,
            predicate,
            remaining,
        ))
    }

    /// Builds a stream over pages `[start, end)` with an already resolved
    /// projection and predicate.
    #[allow(clippy::too_many_arguments)]
    fn scan_pages(
        table: Arc<Self>,
        request: &ScanRequest,
        schema: Arc<Schema>,
        pool: Arc<BufferPool>,
        start: usize,
        end: usize,
        predicate: Option<ScanExpr>,
        remaining: Option<usize>,
    ) -> WrittenBatchStream {
        let end_page = end.min(table.pages.len());
        WrittenBatchStream {
            table,
            projection: request.projection.clone(),
            schema,
            pool,
            next_page: start,
            end_page,
            predicate,
            remaining,
        }
    }

    /// Splits the table into slices of [`MORSEL_PAGES`] pages.
    pub(crate) fn scan_morsels(
        table: Arc<Self>,
        request: &ScanRequest,
        pool: Arc<BufferPool>,
    ) -> Result<WrittenMorselSource> {
        if request.projection.is_empty() {
            return Err(Error::Internal(
                "scan projection must contain at least one column".to_string(),
            ));
        }
        let schema = Arc::new(table.schema.project(&request.projection)?);
        let predicate = request
            .predicate
            .as_ref()
            .and_then(ScanPredicate::as_expr)
            .cloned();
        if let Some(predicate) = &predicate {
            predicate.validate_columns(request.projection.len())?;
        }
        let pruned = if request.statistics {
            match &predicate {
                Some(predicate) => {
                    let statistics = table.statistics()?;
                    let mut projected = Vec::with_capacity(request.projection.len());
                    let mut valid = true;
                    for index in &request.projection {
                        match statistics.columns.get(*index) {
                            Some(column) => projected.push(column.clone()),
                            None => {
                                valid = false;
                                break;
                            }
                        }
                    }
                    valid && !predicate.can_match(statistics.row_count, &projected)
                }
                None => false,
            }
        } else {
            false
        };
        let pages = if pruned { 0 } else { table.pages.len() };
        Ok(WrittenMorselSource {
            table,
            pool,
            schema,
            request: request.clone(),
            predicate: if pruned { None } else { predicate },
            pages,
            next_page: 0,
        })
    }
}

/// Pages per written-table scan morsel.
pub(crate) const MORSEL_PAGES: usize = 8;

/// Produces page-range slices of one written table.
#[derive(Debug)]
pub(crate) struct WrittenMorselSource {
    table: Arc<WrittenTable>,
    pool: Arc<BufferPool>,
    schema: Arc<Schema>,
    request: ScanRequest,
    predicate: Option<ScanExpr>,
    pages: usize,
    next_page: usize,
}

impl ScanMorselSource for WrittenMorselSource {
    fn next_morsel(&mut self) -> Result<Option<ScanMorsel>> {
        if self.next_page >= self.pages {
            return Ok(None);
        }
        let ordinal = self.next_page / MORSEL_PAGES;
        let start = self.next_page;
        let end = (start + MORSEL_PAGES).min(self.pages);
        self.next_page = end;
        let stream = WrittenTable::scan_pages(
            Arc::clone(&self.table),
            &self.request,
            Arc::clone(&self.schema),
            Arc::clone(&self.pool),
            start,
            end,
            self.predicate.clone(),
            None,
        );
        Ok(Some(ScanMorsel {
            ordinal,
            stream: Box::new(stream),
        }))
    }

    fn morsel_count(&self) -> Option<usize> {
        Some(self.pages.div_ceil(MORSEL_PAGES))
    }
}

fn update_min_max(statistics: &mut ColumnStatistics, value: &Value) -> Result<()> {
    match &statistics.min {
        None => statistics.min = Some(value.clone()),
        Some(current) => {
            if matches!(
                compare_values(ValueRef::from(value), ValueRef::from(current))?,
                Some(Ordering::Less)
            ) {
                statistics.min = Some(value.clone());
            }
        }
    }
    match &statistics.max {
        None => statistics.max = Some(value.clone()),
        Some(current) => {
            if matches!(
                compare_values(ValueRef::from(value), ValueRef::from(current))?,
                Some(Ordering::Greater)
            ) {
                statistics.max = Some(value.clone());
            }
        }
    }
    Ok(())
}

/// Batches decoded page by page from a written table.
#[derive(Debug)]
pub(crate) struct WrittenBatchStream {
    table: Arc<WrittenTable>,
    projection: Vec<usize>,
    schema: Arc<Schema>,
    pool: Arc<BufferPool>,
    next_page: usize,
    /// Exclusive upper bound of pages this stream may read.
    end_page: usize,
    predicate: Option<ScanExpr>,
    remaining: Option<usize>,
}

impl Iterator for WrittenBatchStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == Some(0) {
            return None;
        }
        loop {
            if self.next_page >= self.end_page {
                return None;
            }
            let page_index = self.next_page;
            self.next_page += 1;
            let page = Arc::clone(&self.table.pages[page_index]);
            let key = PageKey {
                table_id: self.table.id,
                page: page_index,
                projection: self.projection.clone(),
            };
            let table = Arc::clone(&self.table);
            let projection = self.projection.clone();
            let schema = Arc::clone(&self.schema);
            let result = self.pool.get_or_load(key, move || {
                build_page_batch(&table.schema, &page, &projection, &schema)
            });
            let batch = match result {
                Ok(batch) => batch,
                Err(error) => {
                    self.next_page = self.end_page;
                    return Some(Err(error));
                }
            };
            if self.predicate.is_none() && self.remaining.is_none() {
                return Some(Ok((*batch).clone()));
            }
            let mut builder = BatchBuilder::new(Arc::clone(&self.schema));
            for row in batch.rows() {
                if let Some(predicate) = &self.predicate {
                    match predicate.matches(&row) {
                        Ok(true) => {}
                        Ok(false) => continue,
                        Err(error) => {
                            self.next_page = self.end_page;
                            return Some(Err(error));
                        }
                    }
                }
                if let Err(error) = builder.push_row(&row) {
                    self.next_page = self.end_page;
                    return Some(Err(error));
                }
                if let Some(remaining) = &mut self.remaining {
                    *remaining -= 1;
                    if *remaining == 0 {
                        break;
                    }
                }
            }
            if !builder.is_empty() {
                return Some(builder.finish());
            }
            if self.remaining == Some(0) {
                return None;
            }
        }
    }
}

fn build_page_batch(
    full_schema: &Schema,
    page: &Page,
    projection: &[usize],
    schema: &Arc<Schema>,
) -> Result<Batch> {
    let mut builder = BatchBuilder::new(Arc::clone(schema));
    let mut values = Vec::with_capacity(projection.len());
    for row in page.iter() {
        values.clear();
        for index in projection {
            if *index >= full_schema.len() {
                return Err(Error::Internal(format!(
                    "projection index {index} is out of bounds for table schema"
                )));
            }
            let value = row.get(*index).cloned().ok_or_else(|| {
                Error::Internal(format!("written row is missing column index {index}"))
            })?;
            values.push(value);
        }
        builder.push_row(&values)?;
    }
    builder.finish()
}
