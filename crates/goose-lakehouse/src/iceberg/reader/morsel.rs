// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::ConstantVector;
use goose_vector::MorselBatchCursor;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;
use goose_vector::runtime_filter::RuntimeFilterKind;
use roaring::RoaringTreemap;

use crate::IoError;
use crate::iceberg::reader::IcebergTableSource;
use crate::iceberg::reader::deletes::BoundEqualityDelete;
use crate::iceberg::reader::evolution::FileColumnSource;
use crate::iceberg::reader::evolution::planned_leaves;
use crate::iceberg::reader::evolution::promote_vector;
use crate::parquet_decoder::eval_early_predicates;
use crate::parquet_reader::collect_table_early_predicates;
use crate::parquet_reader::indexed_morsel;
use crate::parquet_reader::indexed_morsel_parts;
use crate::parquet_reader::page_index::IndexFile;
use crate::parquet_reader::page_index::PageScanPlan;
use crate::table_source::IoMorsel;
use crate::table_source::ParquetMorsel;

type VariantPaths = Vec<(usize, Arc<[Vec<String>]>)>;
pub(crate) struct PhysicalColumns {
    pub(crate) delete_projections: HashMap<usize, crate::parquet_variant::ArrowScanCache>,
    pub(crate) projected: std::sync::OnceLock<(
        VariantPaths,
        Option<Arc<crate::parquet_variant::ArrowScanCache>>,
    )>,

    pub(crate) template: crate::table_source::ParquetMorsel,
    pub(crate) metadata: Arc<parquet::file::metadata::ParquetMetaData>,
    pub(crate) cache: crate::parquet_variant::ArrowScanCache,
}

impl PhysicalColumns {
    fn read(
        &self,
        morsel: &IcebergAdaptedMorsel,
        cache: &crate::parquet_variant::ArrowScanCache,
        columns: &[(usize, &DataType)],
        rows: Option<&[u32]>,
        max_bytes: usize,
    ) -> exn::Result<Vec<Vector>, IoError> {
        if columns.is_empty() {
            return Ok(Vec::new());
        }
        let mut scan = morsel.physical_scan();
        let full_schema = Arc::make_mut(&mut scan.full_schema);
        let projection: Vec<usize> = columns
            .iter()
            .map(|&(root, ty)| {
                full_schema.fields[root].data_type = ty.clone();
                root
            })
            .collect();
        scan.projection = Some(Arc::from(projection));
        let mut batches = Vec::new();
        if let Some(rows) = rows {
            let projection = scan.projection.as_deref().expect("assigned above");
            let schema = Arc::new(
                scan.full_schema
                    .project(projection)
                    .map_err(IoError::from)?,
            );
            batches = crate::parquet_variant::read_arrow_rows(
                &scan,
                &self.metadata,
                Some(cache),
                projection,
                &schema,
                rows.len(),
                Some(rows),
            )?;
        } else {
            crate::parquet_reader::stream_planned_parquet_morsel(
                &scan,
                morsel.pages.clone(),
                Some(&cache.inner),
                scan.num_rows,
                max_bytes.max(1),
                &mut |batch| {
                    batches.push(batch);
                    Ok(true)
                },
            )?;
        }
        if batches.len() == 1 {
            return Ok(batches.pop().unwrap().columns);
        }
        columns
            .iter()
            .enumerate()
            .map(|(i, &(_, ty))| {
                let parts = batches
                    .iter()
                    .map(|batch| &batch.columns[i])
                    .collect::<Vec<_>>();
                Vector::concat(ty, &parts).map_err(IoError::from_vector)
            })
            .collect()
    }
}

/// Row-level positional filter applied when adapting an Iceberg data file.
#[derive(Clone)]
pub(crate) enum RowFilterMode {
    /// Emit rows NOT in `delete_positions`.
    Exclude(Option<Arc<RoaringTreemap>>),
    /// Emit ONLY rows in `keep_positions` (e.g. `del_to \ del_from` for a surviving file).
    Include(Arc<RoaringTreemap>),
}

impl RowFilterMode {
    pub(crate) fn skips_range(&self, start: u64, rows: u64) -> bool {
        if rows == 0 {
            return true;
        }
        match self {
            Self::Include(keep) => {
                crate::iceberg::reader::goose_file::deleted_in_range(keep, start, rows) == 0
            }
            Self::Exclude(Some(del)) => {
                crate::iceberg::reader::goose_file::deleted_in_range(del, start, rows) >= rows
            }
            Self::Exclude(None) => false,
        }
    }

    pub(crate) fn build_selectivity(
        &self,
        num_rows: usize,
        start: u64,
    ) -> Option<SelectivityVector> {
        match self {
            Self::Include(keep) => {
                let mask = crate::delete_mask::RoaringDeleteMask(Arc::clone(keep));
                Some(crate::parquet_reader::morsel::build_include_selectivity(
                    num_rows, start, &mask,
                ))
            }
            Self::Exclude(del) => del.as_ref().and_then(|d| {
                let mask = crate::delete_mask::RoaringDeleteMask(Arc::clone(d));
                crate::parquet_reader::morsel::build_delete_selectivity(num_rows, start, &mask)
            }),
        }
    }
}

#[derive(Clone)]
pub struct IcebergAdaptedMorsel {
    pub(crate) projected: Option<Arc<crate::parquet_variant::ArrowScanCache>>,
    pub(crate) pages: Option<Arc<crate::parquet_reader::page_index::PageScanPlan>>,
    pub(crate) file_key: String,
    pub(crate) row_group_idx: usize,
    pub(crate) start_row_in_rg: usize,
    pub(crate) num_rows: usize,
    pub(crate) rg_file_row_offset: u64,
    pub(crate) rg_rows: usize,
    pub(crate) rg_planned_bytes: u64,
    pub(crate) projection: Option<Vec<usize>>,
    pub(crate) full_schema: Schema,
    pub(crate) column_sources: Arc<Vec<FileColumnSource>>,
    pub(crate) row_filter: RowFilterMode,
    pub(crate) eq_deletes: Arc<Vec<BoundEqualityDelete>>,
    pub(crate) physical: Arc<PhysicalColumns>,
    pub(crate) runtime_filters: Arc<Vec<RuntimeFilter>>,
    pub(crate) scan_filters: Arc<Vec<Expr>>,
}

impl IcebergAdaptedMorsel {
    fn projected_columns(&self) -> Vec<usize> {
        self.projection
            .clone()
            .unwrap_or_else(|| (0..self.full_schema.len()).collect())
    }

    fn physical_scan(&self) -> ParquetMorsel {
        ParquetMorsel {
            row_group_idx: self.row_group_idx,
            start_row_in_rg: self.start_row_in_rg,
            rg_file_row_offset: self.rg_file_row_offset,
            num_rows: self.num_rows,
            rg_rows: self.rg_rows,
            rg_planned_bytes: self.rg_planned_bytes,
            ..self.physical.template.clone()
        }
    }
}

pub(crate) fn parquet_integer_bounds(split: &IoMorsel, output: usize) -> Option<(i64, i64)> {
    if let Some((m, _)) = indexed_morsel_parts(split) {
        // A rename can preserve physical ordinals, but Parquet resolves statistics by name.
        let root = match &m.projection {
            Some(cols) => *cols.get(output)?,
            None => output,
        };
        let field = m.full_schema.fields.get(root)?;
        let desc = m.local_metadata()?.file_metadata().schema_descr();
        let name = desc.columns().get(root)?.name();
        if field.name == name {
            return m.integer_bounds(output);
        }
        let mut scan = m.clone();
        Arc::make_mut(&mut scan.full_schema).fields[root].name = name.to_owned();
        return scan.integer_bounds(output);
    }

    let m = split.downcast_custom::<IcebergAdaptedMorsel>()?;
    if !m.runtime_filters.is_empty() || !m.scan_filters.is_empty() {
        return None;
    }
    let column = match &m.projection {
        Some(cols) => *cols.get(output)?,
        None => output,
    };
    let leaf = match m.column_sources.get(column)? {
        FileColumnSource::Direct { file_col_idx }
        | FileColumnSource::Promoted {
            file_col_idx,
            file_type: DataType::Int32,
        } => *file_col_idx,
        _ => return None,
    };
    // Deletes and subranges only narrow the set of values certified by the row group.
    let desc = m.physical.metadata.file_metadata().schema_descr();
    m.physical_scan()
        .integer_bounds(desc.get_column_root_idx(leaf))
}

pub(crate) struct ParquetTail<'a> {
    file: &'a ParquetMorsel,
    adapted: Option<&'a IcebergAdaptedMorsel>,
    existing_pages: Option<&'a Arc<PageScanPlan>>,
    group: usize,
    start: usize,
    pub(crate) rows: usize,
    leaves: Cow<'a, [usize]>,
}

impl<'a> ParquetTail<'a> {
    pub(crate) fn new(split: &'a IoMorsel) -> Option<Self> {
        let adapted = split.downcast_custom::<IcebergAdaptedMorsel>();
        let (file, existing_pages, group, start, rows) = if let Some(m) = adapted {
            if !m.scan_filters.is_empty() || !m.runtime_filters.is_empty() {
                return None;
            }
            (
                &m.physical.template,
                m.pages.as_ref(),
                m.row_group_idx,
                m.start_row_in_rg,
                m.num_rows,
            )
        } else {
            let (m, pages) = indexed_morsel_parts(split)?;
            (m, pages, m.row_group_idx, m.start_row_in_rg, m.num_rows)
        };
        if file.object_store.is_some()
            || file.pread_file.is_none()
            || file.struct_leaf_paths.is_some()
            || !file.runtime_filters.is_empty()
            || !file.scan_filters.is_empty()
        {
            return None;
        }
        let meta = file.local_metadata()?;
        if crate::parquet_variant::has_nested_parquet_fields(meta) {
            return None;
        }
        let leaves = if let Some(m) = adapted {
            let keys = m
                .eq_deletes
                .iter()
                .flat_map(|d| d.table_col_indices.iter().copied());
            let inputs = m.projected_columns().into_iter().chain(keys);
            Cow::Owned(planned_leaves(&m.column_sources, inputs))
        } else if let Some(cols) = file.projection.as_deref() {
            Cow::Borrowed(cols)
        } else {
            Cow::Owned((0..file.full_schema.len()).collect())
        };
        let rg = meta.row_groups().get(group)?;
        let supported = |col: usize| {
            let column = rg.column(col);
            let ty = &file.full_schema.field(col).data_type;
            column.offset_index_range().is_some()
                && column.dictionary_page_offset().is_none()
                && !ty.is_variable_width()
                && crate::parquet_decoder::supports_native_col(rg, col, ty)
        };
        (!leaves.is_empty() && leaves.iter().copied().all(supported)).then_some(Self {
            file,
            adapted,
            existing_pages,
            group,
            start,
            rows,
            leaves,
        })
    }

    pub(crate) fn split(
        self,
        source: &IcebergTableSource,
        grain: usize,
    ) -> exn::Result<Option<(IoMorsel, IoMorsel)>, IoError> {
        let grain = grain.max(1);
        if self.rows / 2 < grain {
            return Ok(None);
        }
        let scan = self.file;
        let leaves = &self.leaves;
        let pages = if let Some(pages) = self.existing_pages.cloned() {
            pages
        } else {
            let Some(footer) = source.footer_cache.read().get(scan.file_key.as_ref()) else {
                return Ok(None);
            };
            let file = IndexFile {
                key: &scan.file_key,
                file_size: footer.file_len,
                metadata: &footer.metadata,
                file_schema: &scan.full_schema,
                leaf_schema: None,
                pread: scan.pread_file.as_ref(),
                regions: Default::default(),
                tail_bytes: footer.tail_bytes.as_ref(),
            };
            let Some(pages) = footer.indexes.plan(
                &file,
                self.group,
                leaves,
                None,
                None,
                source.object_store_opts.coalesce,
            )?
            else {
                return Ok(None);
            };
            pages
        };
        // A cut must start a fresh page in every input, including unprojected equality keys.
        let start = self.start;
        let end = start + self.rows;
        let middle = start + self.rows / 2;
        let Some(first) = pages.columns.get(&leaves[0]) else {
            return Ok(None);
        };
        let Some(at) = first
            .iter()
            .map(|page| page.rows.start)
            .filter(|&row| row >= start + grain && row <= end - grain)
            .filter(|row| {
                leaves[1..].iter().all(|col| {
                    pages.columns.get(col).is_some_and(|column| {
                        column
                            .binary_search_by_key(row, |page| page.rows.start)
                            .is_ok()
                    })
                })
            })
            .min_by_key(|row| row.abs_diff(middle))
        else {
            return Ok(None);
        };
        let range = |start, end| {
            if let Some(m) = self.adapted {
                IoMorsel::custom(IcebergAdaptedMorsel {
                    start_row_in_rg: start,
                    num_rows: end - start,
                    pages: Some(pages.clone()),
                    ..m.clone()
                })
            } else {
                let mut child = scan.clone();
                child.start_row_in_rg = start;
                child.num_rows = end - start;
                indexed_morsel(child, Some(pages.clone()))
            }
        };
        Ok(Some((range(start, at), range(at, end))))
    }
}

impl fmt::Debug for IcebergAdaptedMorsel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergAdaptedMorsel")
            .field("file_key", &self.file_key)
            .field("row_group_idx", &self.row_group_idx)
            .field("start_row_in_rg", &self.start_row_in_rg)
            .field("num_rows", &self.num_rows)
            .field("projection", &self.projection)
            .field("num_eq_deletes", &self.eq_deletes.len())
            .finish()
    }
}

fn collect_iceberg_filter_variant_uses(
    expr: &Expr,
    schema: &Schema,
    opaque: &mut [bool],
    paths: &mut HashMap<usize, Vec<Vec<String>>>,
) {
    if let Some((col @ Expr::Column { .. }, path, _)) = expr.exact_variant_path()
        && let Some(ci) = goose_ir::properties::physical_column_slot(col, schema)
    {
        if path.is_empty() {
            opaque[ci] = true;
        } else {
            let entry = paths.entry(ci).or_default();
            if !entry.contains(&path) {
                entry.push(path);
            }
        }
        return;
    }
    match expr {
        Expr::IsNull(inner) | Expr::IsNotNull(inner)
            if matches!(inner.as_ref(), Expr::Column { .. }) => {}
        Expr::Column { .. } => {
            if let Some(ci) = goose_ir::properties::physical_column_slot(expr, schema) {
                opaque[ci] = true;
            }
        }
        Expr::ScalarSubquery(_)
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::OuterColumn { .. } => {
            let mut referenced = std::collections::HashSet::new();
            expr.referenced_columns(&mut referenced);
            for name in referenced {
                if let Some(ci) = schema.index_of(&name) {
                    opaque[ci] = true;
                }
            }
        }
        _ => {
            let _ = expr.any_child(|child| {
                collect_iceberg_filter_variant_uses(child, schema, opaque, paths);
                false
            });
        }
    }
}

impl crate::table_source::CustomMorsel for IcebergAdaptedMorsel {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn project_variant_paths(&mut self, hints: &[(usize, Arc<[Vec<String>]>)]) {
        let mut opaque_cols = vec![false; self.full_schema.len()];
        let mut filter_paths: HashMap<usize, Vec<Vec<String>>> = HashMap::new();
        for expr in self.scan_filters.iter() {
            collect_iceberg_filter_variant_uses(
                expr,
                &self.full_schema,
                &mut opaque_cols,
                &mut filter_paths,
            );
        }
        let physical = &self.physical;
        let paths = hints
            .iter()
            .filter_map(|(out, paths)| {
                let ci = match &self.projection {
                    Some(cols) => *cols.get(*out)?,
                    None => *out,
                };
                let FileColumnSource::Nested { root, .. } = self.column_sources.get(ci)? else {
                    return None;
                };
                let name = &self.full_schema.field(ci).name;
                if self
                    .projection
                    .as_ref()
                    .is_some_and(|cols| cols.iter().filter(|&&col| col == ci).count() > 1)
                    || opaque_cols.get(ci).copied().unwrap_or(false)
                    || self
                        .runtime_filters
                        .iter()
                        .any(|rf| rf.column_name.eq_ignore_ascii_case(name))
                    || self
                        .eq_deletes
                        .iter()
                        .any(|d| d.table_col_indices.contains(&ci))
                {
                    return None;
                }
                let merged: Arc<[Vec<String>]> = match filter_paths.get(&ci) {
                    Some(extra) if !extra.is_empty() => {
                        let mut combined = paths.to_vec();
                        for path in extra {
                            if !combined.contains(path) {
                                combined.push(path.clone());
                            }
                        }
                        Arc::from(combined)
                    }
                    _ => Arc::clone(paths),
                };
                Some((*root, merged))
            })
            .collect::<Vec<_>>();
        self.projected = if paths.is_empty() {
            None
        } else {
            let compile = || {
                physical
                    .cache
                    .projected_iceberg(&physical.metadata, &paths)
                    .map(Arc::new)
            };
            let (key, plan) = physical
                .projected
                .get_or_init(|| (paths.clone(), compile()));
            if key == &paths {
                plan.clone()
            } else {
                compile()
            }
        };
    }

    fn with_variant_paths(
        &self,
        hints: &[(usize, Arc<[Vec<String>]>)],
    ) -> Option<Arc<dyn crate::table_source::CustomMorsel>> {
        let mut cloned = self.clone();
        cloned.project_variant_paths(hints);
        Some(Arc::new(cloned))
    }

    fn estimated_rows(&self) -> usize {
        self.num_rows
    }

    fn planned_scan_bytes(&self) -> Option<u64> {
        Some(crate::table_source::ParquetMorsel::projected_range_bytes(
            self.rg_planned_bytes,
            self.rg_rows,
            self.start_row_in_rg,
            self.num_rows,
        ))
    }

    fn estimated_storage_bytes(&self) -> Option<u64> {
        crate::table_source::ParquetMorsel::range_bytes(
            &self.physical.metadata,
            self.row_group_idx,
            self.num_rows,
        )
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.file_key)
    }

    fn locality_offset(&self) -> u64 {
        self.start_row_in_rg as u64
    }

    fn locality_sub_id(&self) -> u64 {
        self.row_group_idx as u64
    }
}

fn adapted_window_rows(
    morsel: &IcebergAdaptedMorsel,
    batch_size: usize,
    max_bytes: usize,
) -> usize {
    let group = morsel.physical.metadata.row_group(morsel.row_group_idx);
    let width = morsel.full_schema.nominal_row_bytes().saturating_add(
        (group.total_byte_size().max(0) as usize).div_ceil(group.num_rows().max(1) as usize),
    );
    (max_bytes / width.max(1)).max(1).min(batch_size.max(1))
}

pub(crate) struct AdaptedIcebergCursor {
    morsel: IcebergAdaptedMorsel,
    max_bytes: usize,
    window_rows: usize,
    offset: usize,
}

impl AdaptedIcebergCursor {
    pub(crate) fn new(morsel: &IcebergAdaptedMorsel, batch_size: usize, max_bytes: usize) -> Self {
        let empty = morsel
            .runtime_filters
            .iter()
            .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty))
            || morsel.num_rows == 0;
        let window_rows = adapted_window_rows(morsel, batch_size, max_bytes);
        Self {
            morsel: morsel.clone(),
            max_bytes: max_bytes.max(1),
            window_rows,
            offset: if empty { morsel.num_rows } else { 0 },
        }
    }
}

impl MorselBatchCursor for AdaptedIcebergCursor {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
        while self.offset < self.morsel.num_rows {
            let len = self.window_rows.min(self.morsel.num_rows - self.offset);
            let mut window = self.morsel.clone();
            window.start_row_in_rg = self.morsel.start_row_in_rg + self.offset;
            window.num_rows = len;
            self.offset += len;
            if let Some(batch) = adapt_window(&window, self.max_bytes)? {
                return Ok(MorselPoll::Batch(batch));
            }
        }
        Ok(MorselPoll::Done)
    }
}

pub(crate) fn stream_adapted_iceberg_morsel(
    morsel: &IcebergAdaptedMorsel,
    batch_size: usize,
    max_bytes: usize,
    emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    if morsel
        .runtime_filters
        .iter()
        .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty))
        || morsel.num_rows == 0
    {
        return Ok(());
    }
    let rows = adapted_window_rows(morsel, batch_size, max_bytes);
    let max_bytes = max_bytes.max(1);
    let mut window = morsel.clone();
    for offset in (0..morsel.num_rows).step_by(rows) {
        window.start_row_in_rg = morsel.start_row_in_rg + offset;
        window.num_rows = rows.min(morsel.num_rows - offset);
        if let Some(batch) = adapt_window(&window, max_bytes)?
            && !crate::table_source::emit_window(batch, batch_size.max(1), emit)?
        {
            break;
        }
    }
    Ok(())
}

fn adapt_window(
    morsel: &IcebergAdaptedMorsel,
    max_bytes: usize,
) -> exn::Result<Option<RowVector>, IoError> {
    let proj_indices = morsel.projected_columns();
    let proj_schema = Arc::new(
        morsel
            .full_schema
            .project(&proj_indices)
            .map_err(IoError::from)?,
    );

    // 1. Apply position deletes / v3 Roaring64 deletion vectors first.
    let mut sel = build_pos_delete_selection(morsel);
    if sel.as_ref().is_some_and(|s| s.active_count() == 0) {
        return Ok(None);
    }

    // 2. Collect early predicates and lazily load & adapt any needed table column once.
    let early_preds = collect_table_early_predicates(
        &morsel.full_schema,
        &morsel.runtime_filters,
        &morsel.scan_filters,
    );
    let mut loaded_cols: HashMap<usize, Vector> =
        HashMap::with_capacity(proj_indices.len() + early_preds.len());

    // 3. Evaluate scan filters & runtime filters on adapted columns.
    for (col_idx, preds) in &early_preds {
        load_table_columns(morsel, &mut loaded_cols, &[*col_idx], None, max_bytes)?;
        let vec = &loaded_cols[col_idx];
        let next_sel = eval_early_predicates(preds, vec, sel.as_ref())?;
        if next_sel.active_count() == 0 {
            return Ok(None);
        }
        sel = Some(next_sel);
    }

    // 4. Evaluate equality deletes on surviving rows.
    for bound in morsel.eq_deletes.iter() {
        load_table_columns(
            morsel,
            &mut loaded_cols,
            &bound.table_col_indices,
            None,
            max_bytes,
        )?;
        let eq_vecs: Vec<_> = bound
            .table_col_indices
            .iter()
            .map(|ci| loaded_cols[ci].clone())
            .collect();
        if !bound.filter(&eq_vecs, morsel.num_rows, &mut sel)? {
            return Ok(None);
        }
    }

    // 5. Materialize projected output columns.
    let rows = sel.filter(|s| !s.is_all_selected()).map(|s| s.to_indices());
    if let Some(rows) = &rows {
        // Tail children must use their page plan even when deletes leave a sparse selection.
        if morsel.pages.is_some()
            && morsel.scan_filters.is_empty()
            && morsel.runtime_filters.is_empty()
        {
            load_table_columns(morsel, &mut loaded_cols, &proj_indices, None, max_bytes)?;
        }
        loaded_cols.retain(|ci, _| proj_indices.contains(ci));
        for col in loaded_cols.values_mut() {
            *col = col.take(rows);
        }
    }
    load_table_columns(
        morsel,
        &mut loaded_cols,
        &proj_indices,
        rows.as_deref(),
        max_bytes,
    )?;
    let out_cols = proj_indices
        .iter()
        .map(|ci| loaded_cols[ci].clone())
        .collect();
    RowVector::new_with_rows(
        proj_schema,
        out_cols,
        rows.as_ref().map_or(morsel.num_rows, Vec::len),
    )
    .map(Some)
    .map_err(IoError::from_vector)
}

fn build_pos_delete_selection(morsel: &IcebergAdaptedMorsel) -> Option<SelectivityVector> {
    let start = morsel.rg_file_row_offset + morsel.start_row_in_rg as u64;
    morsel.row_filter.build_selectivity(morsel.num_rows, start)
}

fn load_table_columns(
    morsel: &IcebergAdaptedMorsel,
    loaded: &mut HashMap<usize, Vector>,
    indices: &[usize],
    rows: Option<&[u32]>,
    max_bytes: usize,
) -> exn::Result<(), IoError> {
    let mut missing = indices
        .iter()
        .copied()
        .filter(|ci| !loaded.contains_key(ci))
        .collect::<Vec<_>>();
    missing.sort_unstable();
    missing.dedup();
    let desc = morsel.physical.metadata.file_metadata().schema_descr();
    let mut physical = Vec::with_capacity(missing.len());
    let mut roots = HashMap::with_capacity(missing.len());
    let mut slots = Vec::with_capacity(missing.len());
    for ci in missing {
        let target = &morsel.full_schema.field(ci).data_type;
        if let Some(cache) = morsel.physical.delete_projections.get(&ci)
            && let FileColumnSource::Nested { root, .. } = &morsel.column_sources[ci]
        {
            let mut key =
                morsel
                    .physical
                    .read(morsel, cache, &[(*root, target)], rows, max_bytes)?;
            loaded.insert(ci, key.remove(0));
            continue;
        }
        let column = match &morsel.column_sources[ci] {
            FileColumnSource::Direct { file_col_idx } => {
                Some((desc.get_column_root_idx(*file_col_idx), target))
            }
            FileColumnSource::Promoted {
                file_col_idx,
                file_type,
            } => Some((desc.get_column_root_idx(*file_col_idx), file_type)),
            FileColumnSource::Nested { root, .. } => Some((*root, target)),
            FileColumnSource::Lineage { file_col_idx, .. } => {
                file_col_idx.map(|i| (desc.get_column_root_idx(i), &DataType::Int64))
            }
            FileColumnSource::Constant(_) => None,
        };
        let slot = if let Some((root, ty)) = column {
            let index = *roots.entry(root).or_insert_with(|| {
                physical.push((root, ty));
                physical.len() - 1
            });
            if physical[index].1 != ty {
                exn::bail!(IoError::data_corruption(format!(
                    "Conflicting Iceberg physical types for Parquet root {root}"
                )));
            }
            Some(index)
        } else {
            None
        };
        slots.push((ci, slot));
    }
    let cache = morsel
        .projected
        .as_deref()
        .unwrap_or(&morsel.physical.cache);
    let vectors = morsel
        .physical
        .read(morsel, cache, &physical, rows, max_bytes)?;
    for (ci, slot) in slots {
        let stored = slot.map(|index| &vectors[index]);
        let value = match &morsel.column_sources[ci] {
            FileColumnSource::Direct { .. } | FileColumnSource::Nested { .. } => {
                stored.expect("requested physical column").clone()
            }
            FileColumnSource::Promoted { .. } => promote_vector(
                stored.expect("requested promoted column"),
                &morsel.full_schema.field(ci).data_type,
            )?,
            FileColumnSource::Lineage {
                fallback,
                add_position,
                ..
            } => eval_lineage_column(
                morsel.rg_file_row_offset + morsel.start_row_in_rg as u64,
                morsel.num_rows,
                stored,
                *fallback,
                *add_position,
                rows,
            )?,
            FileColumnSource::Constant(value) => Vector::Constant(ConstantVector::new(
                value.clone(),
                rows.map_or(morsel.num_rows, <[u32]>::len),
            )),
        };
        loaded.insert(ci, value);
    }
    Ok(())
}

pub(crate) fn eval_lineage_column(
    start_row: u64,
    num_rows: usize,
    stored: Option<&Vector>,
    fallback: Option<i64>,
    add_position: bool,
    rows: Option<&[u32]>,
) -> exn::Result<Vector, IoError> {
    let len = rows.map_or(num_rows, <[u32]>::len);
    let mut values = Vec::with_capacity(len);
    for r in 0..len {
        if let Some(value) = stored
            .as_ref()
            .map(|v| v.get_scalar(r))
            .filter(|v| !v.is_null())
        {
            values.push(value);
        } else if let Some(base) = fallback {
            let pos = if add_position {
                let row = rows.map_or(r, |rows| rows[r] as usize);
                i64::try_from(start_row + row as u64)
                    .map_err(|_| IoError::overflow("Iceberg row position overflow"))?
            } else {
                0
            };
            values
                .push(ScalarValue::Int64(base.checked_add(pos).ok_or_else(
                    || IoError::overflow("Iceberg row ID overflow"),
                )?));
        } else {
            values.push(ScalarValue::Null(DataType::Int64));
        }
    }
    Vector::from_scalars(&DataType::Int64, &values).map_err(IoError::from_vector)
}
