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

//! Positional delete, deletion vector, and equality delete file decoding for Iceberg scans.

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::ContainerMemory;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::FileReader;
use parquet::file::reader::RowGroupReader;
use parquet::file::reader::SerializedFileReader;
use roaring::RoaringTreemap;

use crate::IoError;
use crate::iceberg::deletion_vector::decode_puffin_dv_blob;
use crate::iceberg::deletion_vector::fetch_puffin_dv_blob_async;
use crate::iceberg::deletion_vector::read_puffin_deletion_vector;
use crate::iceberg::deletion_vector::read_puffin_deletion_vector_from_store;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::iceberg_type_to_ir;
use crate::iceberg::reader::IcebergTableSource;
use crate::iceberg::reader::TrackedFile;
use crate::iceberg::reader::deletes::BoundEqualityDelete;
use crate::iceberg::reader::deletes::DELETE_DECODE_CHARGE_STRIDE;
use crate::iceberg::reader::deletes::EqDeleteMap;
use crate::iceberg::reader::deletes::EqualityDeleteSet;
use crate::iceberg::reader::deletes::PosDeleteMap;
use crate::iceberg::reader::deletes::ResolvedDeletes;
use crate::iceberg::reader::deletes::SurvivingDataIndex;
use crate::iceberg::reader::deletes::collapse_file_equality_deletes;
use crate::iceberg::reader::deletes::equality::Keys;
use crate::iceberg::reader::deletes::equality::delete_budget;
use crate::iceberg::reader::deletes::estimate_pos_delete_map_bytes;
use crate::iceberg::reader::deletes::estimate_roaring_bytes;
use crate::iceberg::reader::evolution::find_parquet_col;
use crate::iceberg::reader::evolution::match_parquet_column;
use crate::iceberg::reader::evolution::promote_vector;
use crate::iceberg::reader::normalize_data_file_key;
use crate::iceberg::reader::pos_delete_applies;
use crate::iceberg::stored_type::StoredType;
use crate::iceberg::stored_type::check_parquet_column;
use crate::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID;
use crate::iceberg::writer::POS_DELETE_POS_FIELD_ID;
use crate::local_io::IoMemoryCharge;
use crate::object_store::admitted_hot_bytes_async;
use crate::object_store::meta_pipeline::run_interleaved_fetch_decode;
use crate::parquet_reader::decode_rg_column_slice;
use crate::parquet_reader::prefetch::ObjectStoreScanMode;

fn struct_field(
    field: &IcebergField,
    id: i32,
    path: &mut Vec<String>,
) -> exn::Result<Option<IcebergField>, IoError> {
    if field.id == id {
        return Ok(Some(field.clone()));
    }
    if field.field_type["type"] == "struct" {
        let children: Vec<IcebergField> =
            serde_json::from_value(field.field_type["fields"].clone())
                .map_err(|e| IoError::data_corruption(format!("Invalid Iceberg struct: {e}")))?;
        for child in children {
            path.push(child.name.clone());
            if let Some(found) = struct_field(&child, id, path)? {
                return Ok(Some(found));
            }
            path.pop();
        }
    }
    Ok(None)
}

pub fn bind_equality_deletes(
    source: &IcebergTableSource,
    raw_eq_deletes: Option<&Arc<Vec<Arc<EqualityDeleteSet>>>>,
) -> exn::Result<(Schema, Vec<IcebergField>, Vec<BoundEqualityDelete>), IoError> {
    let Some(eq_list) = raw_eq_deletes else {
        return Ok((source.schema.clone(), source.ice_fields.clone(), Vec::new()));
    };
    let mut scan_schema = source.schema.clone();
    let mut scan_fields = source.ice_fields.clone();
    let mut scan_indices = source.id_to_col_idx.clone();
    let mut bound_list = Vec::new();
    for sets in crate::iceberg::reader::deletes::equality::group_by_ids(eq_list.iter().cloned()) {
        let mut columns = Vec::new();
        let mut nested = Vec::new();
        for &id in &sets[0].equality_ids {
            if let Some(&idx) = source.id_to_col_idx.get(&id) {
                columns.push(idx);
                continue;
            }
            let (mut root, leaf, path) = source.resolve_iceberg_field_by_id(id)?;
            if !path.is_empty() {
                // A dropped member may share a physical root with a visible struct.
                // Project its historical ID separately so it cannot leak into the output.
                crate::iceberg::reader::variant_evolution::project_struct(
                    &mut root.field_type,
                    &[&path],
                );
                nested.push((columns.len(), path, iceberg_type_to_ir(&leaf.field_type)?));
            }
            let idx = *scan_indices.entry(id).or_insert(scan_schema.len());
            if idx == scan_schema.len() {
                scan_schema.fields.push(goose_ir::Field::new(
                    format!("_iceberg_dropped_{id}"),
                    iceberg_type_to_ir(&root.field_type)?,
                    true,
                ));
                scan_fields.push(root);
            }
            columns.push(idx);
        }
        let mut bound = BoundEqualityDelete::new(columns, sets);
        bound.nested = nested;
        bound_list.push(bound);
    }
    Ok((scan_schema, scan_fields, bound_list))
}

impl IcebergTableSource {
    pub(crate) fn collect_candidate_deletes(
        &self,
        legacy_pos_deletes: &[TrackedFile],
        legacy_eq_deletes: &[TrackedFile],
        zone_filters: &[Expr],
    ) -> exn::Result<(Vec<TrackedFile>, Vec<TrackedFile>), IoError> {
        let mut candidate_pos = legacy_pos_deletes.to_vec();
        let mut candidate_eq = legacy_eq_deletes.to_vec();
        for &m_idx in &self.delete_manifest_indices {
            let manifest = &self.manifest_list[m_idx];
            if self.can_prune_manifest(manifest, zone_filters) {
                continue;
            }
            let parsed = self.load_manifest_cached(m_idx)?;
            candidate_pos.extend(parsed.pos_deletes.iter().cloned());
            candidate_eq.extend(parsed.eq_deletes.iter().cloned());
        }
        Ok((candidate_pos, candidate_eq))
    }

    /// Lazily loads only the positional deletes, Puffin DVs, and equality deletes that apply to
    /// the surviving (unpruned) `surviving_data` files.
    pub(crate) fn resolve_deletes_for_surviving_files(
        &self,
        surviving_data: &[(String, &TrackedFile)],
        legacy_pos_deletes: &[TrackedFile],
        legacy_eq_deletes: &[TrackedFile],
        zone_filters: &[Expr],
    ) -> exn::Result<(PosDeleteMap, EqDeleteMap), IoError> {
        if surviving_data.is_empty()
            || (self.delete_manifest_indices.is_empty()
                && legacy_pos_deletes.is_empty()
                && legacy_eq_deletes.is_empty())
        {
            return Ok((HashMap::new(), HashMap::new()));
        }

        let (candidate_pos, candidate_eq) =
            self.collect_candidate_deletes(legacy_pos_deletes, legacy_eq_deletes, zone_filters)?;
        let live_by_key: HashMap<&str, &TrackedFile> = surviving_data
            .iter()
            .map(|(k, tf)| (k.as_str(), *tf))
            .collect();
        let data_index = SurvivingDataIndex::new(surviving_data);

        // 1. Resolve Puffin DVs and positional delete Parquet files lazily.
        let mut pos_map = HashMap::new();
        let mut vector_files: HashSet<String> = HashSet::new();
        let is_vector = |entry: &TrackedFile| {
            entry.file.file_format.eq_ignore_ascii_case("PUFFIN")
                || entry.file.content_offset.is_some()
        };

        // Pre-validate and batch-prefetch Puffin DVs concurrently when backed by an ObjectStore.
        let mut applicable_dvs: Vec<(&TrackedFile, &TrackedFile, String, String, i64, i64)> =
            Vec::new();
        for delete in candidate_pos.iter().filter(|entry| is_vector(entry)) {
            let df = &delete.file;
            let target = df.referenced_data_file.as_deref().ok_or_else(|| {
                IoError::data_corruption("Deletion vector lacks a referenced data file")
            })?;
            let target_key =
                normalize_data_file_key(&self.table_dir, Some(&self.table_location), target);
            let Some(&data) = live_by_key
                .get(target_key.as_str())
                .filter(|data| pos_delete_applies(delete, data))
            else {
                continue;
            };
            let offset = df
                .content_offset
                .ok_or_else(|| IoError::data_corruption("Deletion vector lacks an offset"))?;
            let size = df
                .content_size_in_bytes
                .ok_or_else(|| IoError::data_corruption("Deletion vector lacks a size"))?;
            let dv_key = self.resolve_checked_location(&df.file_path)?;
            applicable_dvs.push((delete, data, target_key, dv_key, offset, size));
        }
        self.prefetch_puffin_dvs(&applicable_dvs)?;

        for (delete, data, target_key, dv_key, offset, size) in applicable_dvs {
            let df = &delete.file;
            let positions = self.load_puffin_dv_cached(&dv_key, offset, size)?;
            if positions.len() as i64 != df.record_count
                || positions
                    .max()
                    .is_some_and(|max_pos| max_pos >= data.file.record_count as u64)
            {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Deletion vector cardinality or row positions do not match its manifest or data file",
                )));
            }
            if !vector_files.insert(target_key.clone()) {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "More than one deletion vector applies to a data file",
                )));
            }
            pos_map.insert(target_key, positions);
        }

        let mut applicable_pos_files: Vec<(&TrackedFile, Option<String>, String)> = Vec::new();
        for delete in candidate_pos.iter().filter(|entry| !is_vector(entry)) {
            let df = &delete.file;
            let referenced = df
                .referenced_data_file
                .as_deref()
                .map(|fp| normalize_data_file_key(&self.table_dir, Some(&self.table_location), fp));
            if let Some(ref ref_key) = referenced {
                if vector_files.contains(ref_key)
                    || live_by_key
                        .get(ref_key.as_str())
                        .is_none_or(|data| !pos_delete_applies(delete, data))
                {
                    continue;
                }
            } else if !data_index.any_pos_delete_applies(delete, Some(&vector_files)) {
                continue;
            }

            let del_key = self.resolve_checked_location(&df.file_path)?;
            applicable_pos_files.push((delete, referenced, del_key));
        }
        self.prefetch_pos_delete_parquets(&applicable_pos_files)?;

        for (delete, referenced, del_key) in applicable_pos_files {
            let per_file = self.load_pos_delete_parquet_cached(&del_key)?;
            for (target_key, bitmap) in per_file.iter() {
                if vector_files.contains(target_key)
                    || referenced.as_ref().is_some_and(|r| r != target_key)
                {
                    continue;
                }
                if let Some(&data) = live_by_key
                    .get(target_key.as_str())
                    .filter(|data| pos_delete_applies(delete, data))
                {
                    if bitmap
                        .max()
                        .is_some_and(|max_pos| max_pos >= data.file.record_count as u64)
                    {
                        return Err(exn::Exn::new(IoError::internal(
                            "Positional delete lies outside its data file",
                        )));
                    }
                    *Arc::make_mut(pos_map.entry(target_key.clone()).or_default()) |= bitmap;
                }
            }
        }

        // 2. Resolve equality delete Parquet files lazily.
        let mut applicable_eq_files: Vec<(&TrackedFile, Vec<String>, String)> = Vec::new();
        for delete in &candidate_eq {
            let df = &delete.file;
            if df.equality_ids.is_empty() {
                return Err(exn::Exn::new(IoError::internal(format!(
                    "Iceberg equality delete file '{}' has no equality_ids",
                    df.file_path
                ))));
            }
            let matching_keys = data_index.matching_eq_delete_keys(delete, &self.partition_specs);
            if matching_keys.is_empty() {
                continue;
            }
            let del_key = self.resolve_checked_location(&df.file_path)?;
            applicable_eq_files.push((delete, matching_keys, del_key));
        }
        // Spilled files live only in the weak cache. Pin the prefetched sets
        // until the matching data files have taken ownership of them.
        let prefetched = self.prefetch_eq_delete_parquets(&applicable_eq_files)?;

        let mut eq_per_file: HashMap<String, Vec<Arc<EqualityDeleteSet>>> = HashMap::new();
        for (delete, matching_keys, del_key) in applicable_eq_files {
            let eq_set = self.load_eq_delete_parquet_cached(&del_key, &delete.file.equality_ids)?;
            if !eq_set.is_empty() {
                for key in matching_keys {
                    eq_per_file
                        .entry(key)
                        .or_default()
                        .push(Arc::clone(&eq_set));
                }
            }
        }

        drop(prefetched);
        let mut collapsed_cache: HashMap<Vec<usize>, Arc<Vec<Arc<EqualityDeleteSet>>>> =
            HashMap::new();
        let eq = eq_per_file
            .into_iter()
            .map(|(k, sets)| {
                let sig: Vec<usize> = sets.iter().map(|s| Arc::as_ptr(s) as usize).collect();
                let shared = collapsed_cache
                    .entry(sig)
                    .or_insert_with(|| Arc::new(collapse_file_equality_deletes(sets)));
                (k, Arc::clone(shared))
            })
            .collect();

        let ResolvedDeletes { pos, eq } = ResolvedDeletes { pos: pos_map, eq };
        Ok((pos, eq))
    }

    fn delete_io_concurrency(&self) -> usize {
        match self.object_store_opts.mode {
            ObjectStoreScanMode::NaiveSerial => 1,
            _ => self.object_store_opts.io_concurrency.max(1),
        }
    }

    fn prefetch_puffin_dvs(
        &self,
        dvs: &[(&TrackedFile, &TrackedFile, String, String, i64, i64)],
    ) -> exn::Result<(), IoError> {
        let Some(ref store) = self.store else {
            return Ok(());
        };
        let width = self.delete_io_concurrency();
        if width <= 1 || dvs.len() <= 1 {
            return Ok(());
        }
        let mut seen = HashSet::new();
        let uncached: Vec<(String, i64, i64)> = {
            let guard = self.delete_cache.read();
            dvs.iter()
                .filter_map(|(_, _, _, dv_key, offset, size)| {
                    let key = (dv_key.clone(), *offset, *size);
                    (!guard.contains_dv(&key) && seen.insert(key.clone())).then_some(key)
                })
                .collect()
        };
        if uncached.len() <= 1 {
            return Ok(());
        }
        let memory = goose_vector::eval_memory::ReadBudget::current();
        let decoded = run_interleaved_fetch_decode(
            (Arc::clone(store), memory.clone()),
            uncached,
            width,
            |(store, budget), (dv_key, offset, size)| {
                Box::pin(fetch_puffin_dv_blob_async(
                    budget, store, dv_key, *offset, *size,
                ))
            },
            |key, (blob, _input)| {
                let (bm, charge) = decode_puffin_dv_blob(&blob, &memory)?;
                Ok((key.clone(), Arc::new(bm), charge))
            },
        )?;
        let mut guard = self.delete_cache.write();
        for (key, bm, charge) in decoded {
            drop(charge);
            let (_, inserted) = guard.insert_dv(key, bm);
            if inserted {
                self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(())
    }

    fn prefetch_pos_delete_parquets(
        &self,
        files: &[(&TrackedFile, Option<String>, String)],
    ) -> exn::Result<(), IoError> {
        let Some(ref store) = self.store else {
            return Ok(());
        };
        let width = self.delete_io_concurrency();
        if width <= 1 || files.len() <= 1 {
            return Ok(());
        }
        let mut seen = HashSet::new();
        let uncached: Vec<String> = {
            let guard = self.delete_cache.read();
            files
                .iter()
                .filter(|(_, _, del_key)| {
                    !guard.contains_pos(del_key) && seen.insert(del_key.clone())
                })
                .map(|(_, _, del_key)| del_key.clone())
                .collect()
        };
        if uncached.len() <= 1 {
            return Ok(());
        }
        let decoded = run_interleaved_fetch_decode(
            Arc::clone(store),
            uncached,
            width,
            |store, del_key| Box::pin(admitted_hot_bytes_async(store.as_ref(), del_key)),
            |del_key, bytes| {
                let reader = SerializedFileReader::new(bytes)
                    .map_err(crate::object_store::parquet_error_to_io)?;
                let per_file = self.decode_pos_delete_reader(&reader)?;
                Ok((del_key.clone(), Arc::new(per_file)))
            },
        )?;
        let mut guard = self.delete_cache.write();
        for (key, map) in decoded {
            let (_, inserted) = guard.insert_pos(key, map);
            if inserted {
                self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(())
    }

    fn prefetch_eq_delete_parquets(
        &self,
        files: &[(&TrackedFile, Vec<String>, String)],
    ) -> exn::Result<Vec<Arc<EqualityDeleteSet>>, IoError> {
        let Some(ref store) = self.store else {
            return Ok(Vec::new());
        };
        let width = self.delete_io_concurrency();
        if width <= 1 || files.len() <= 1 {
            return Ok(Vec::new());
        }
        let mut seen = HashSet::new();
        let uncached: Vec<(String, Vec<i32>)> = {
            let guard = self.delete_cache.read();
            files
                .iter()
                .filter_map(|(delete, _, del_key)| {
                    let key = (del_key.clone(), delete.file.equality_ids.clone());
                    (!guard.contains_eq(&key) && seen.insert(key.clone())).then_some(key)
                })
                .collect()
        };
        if uncached.len() <= 1 {
            return Ok(Vec::new());
        }
        let decoded = run_interleaved_fetch_decode(
            Arc::clone(store),
            uncached,
            width,
            |store, (del_key, _)| Box::pin(admitted_hot_bytes_async(store.as_ref(), del_key)),
            |(del_key, equality_ids), bytes| {
                let reader = SerializedFileReader::new(bytes)
                    .map_err(crate::object_store::parquet_error_to_io)?;
                let eq_set = self.decode_eq_delete_reader(&reader, del_key, equality_ids)?;
                Ok(((del_key.clone(), equality_ids.clone()), Arc::new(eq_set)))
            },
        )?;
        let mut live = Vec::with_capacity(decoded.len());
        let mut guard = self.delete_cache.write();
        for (key, eq_set) in decoded {
            let (set, inserted) = guard.insert_eq(key, eq_set);
            live.push(set);
            if inserted {
                self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(live)
    }

    fn decode_pos_delete_reader<R: FileReader>(
        &self,
        reader: &R,
    ) -> exn::Result<HashMap<String, RoaringTreemap>, IoError> {
        self.decode_pos_delete_row_groups(reader.metadata(), |rg_idx| {
            reader
                .get_row_group(rg_idx)
                .map_err(|e| exn::Exn::new(crate::object_store::parquet_error_to_io(e)))
        })
    }

    fn decode_pos_delete_row_groups<'a>(
        &self,
        meta: &ParquetMetaData,
        get_rg: impl Fn(usize) -> exn::Result<Box<dyn RowGroupReader + 'a>, IoError>,
    ) -> exn::Result<HashMap<String, RoaringTreemap>, IoError> {
        let pq_cols = meta.file_metadata().schema_descr().columns();
        let fp_idx = find_parquet_col(pq_cols, POS_DELETE_FILE_PATH_FIELD_ID, "file_path")
            .ok_or_else(|| {
                IoError::internal("Positional delete file missing 'file_path' column")
            })?;
        let pos_idx = find_parquet_col(pq_cols, POS_DELETE_POS_FIELD_ID, "pos")
            .ok_or_else(|| IoError::internal("Positional delete file missing 'pos' column"))?;

        // Hoist file_path normalization out of the per-row loop by caching the last raw string
        // run (Iceberg v2 positional delete files are sorted by `(file_path, pos)`).
        let mut per_file: HashMap<String, RoaringTreemap> = HashMap::new();
        let mut last_raw_fp: Option<(String, String)> = None;
        let mut charge = IoMemoryCharge::new(ContainerMemory::current());

        for rg_idx in 0..meta.num_row_groups() {
            let rg_rows = crate::parquet_reader::row_group_rows(meta.row_group(rg_idx))?;
            if rg_rows == 0 {
                continue;
            }
            let rg_reader = get_rg(rg_idx)?;
            let fp_vec =
                decode_rg_column_slice(rg_reader.as_ref(), fp_idx, &DataType::Utf8, 0, rg_rows)?;
            let pos_vec =
                decode_rg_column_slice(rg_reader.as_ref(), pos_idx, &DataType::Int64, 0, rg_rows)?;
            for r in 0..rg_rows {
                if let (ScalarValue::Utf8(target_fp), ScalarValue::Int64(pos)) =
                    (fp_vec.get_scalar(r), pos_vec.get_scalar(r))
                {
                    if pos < 0 {
                        return Err(exn::Exn::new(IoError::internal(
                            "Positional delete lies outside its data file",
                        )));
                    }
                    let norm_key = match &last_raw_fp {
                        Some((prev_raw, prev_key)) if *prev_raw == target_fp => prev_key.clone(),
                        _ => {
                            let k = normalize_data_file_key(
                                &self.table_dir,
                                Some(&self.table_location),
                                &target_fp,
                            );
                            last_raw_fp = Some((target_fp, k.clone()));
                            k
                        }
                    };
                    per_file.entry(norm_key).or_default().insert(pos as u64);
                    if (r + 1) % DELETE_DECODE_CHARGE_STRIDE == 0 {
                        charge.grow_to(
                            estimate_pos_delete_map_bytes(&per_file),
                            "Iceberg positional delete set",
                        )?;
                    }
                } else {
                    exn::bail!(IoError::data_corruption(
                        "Position delete requires non-null file_path and pos"
                    ));
                }
            }
            charge.grow_to(
                estimate_pos_delete_map_bytes(&per_file),
                "Iceberg positional delete set",
            )?;
        }
        Ok(per_file)
    }

    fn decode_eq_delete_reader<R: FileReader>(
        &self,
        reader: &R,
        del_key: &str,
        equality_ids: &[i32],
    ) -> exn::Result<EqualityDeleteSet, IoError> {
        self.decode_eq_delete_row_groups(reader.metadata(), del_key, equality_ids, |rg_idx| {
            reader
                .get_row_group(rg_idx)
                .map_err(|e| exn::Exn::new(crate::object_store::parquet_error_to_io(e)))
        })
    }

    fn decode_eq_delete_row_groups<'a>(
        &self,
        meta: &ParquetMetaData,
        del_key: &str,
        equality_ids: &[i32],
        get_rg: impl Fn(usize) -> exn::Result<Box<dyn RowGroupReader + 'a>, IoError>,
    ) -> exn::Result<EqualityDeleteSet, IoError> {
        let pq_cols = meta.file_metadata().schema_descr().columns();

        let mut col_bindings: Vec<(usize, DataType, DataType)> =
            Vec::with_capacity(equality_ids.len());
        for &eq_id in equality_ids {
            let (_, ice_field, _) = self.resolve_iceberg_field_by_id(eq_id)?;
            let target_dt = iceberg_type_to_ir(&ice_field.field_type)?;
            let file_col_idx = match_parquet_column(meta, &ice_field, self.name_mapping.as_deref())
                .ok_or_else(|| {
                    IoError::internal(format!(
                        "Equality delete file '{del_key}' missing column '{}' (field_id={eq_id})",
                        ice_field.name
                    ))
                })?;
            // Keys compare in microseconds and could match rows of another nanosecond.
            if matches!(
                ice_field.stored_type(),
                Some(StoredType::TimestampNanos { .. })
            ) {
                exn::bail!(IoError::invalid_sql(format!(
                    "Equality deletes on nanosecond timestamp column '{}' are not supported",
                    ice_field.name
                )));
            }
            let file_dt = check_parquet_column(&pq_cols[file_col_idx], &ice_field, &target_dt)?;
            col_bindings.push((file_col_idx, file_dt, target_dt));
        }

        let single = (col_bindings.len() == 1).then(|| &col_bindings[0].2);
        let mut set = EqualityDeleteSet::new(equality_ids.to_vec(), Keys::new(single));
        let mut writer = None;
        let limit = delete_budget();

        for rg_idx in 0..meta.num_row_groups() {
            let rg_rows = crate::parquet_reader::row_group_rows(meta.row_group(rg_idx))?;
            if rg_rows == 0 {
                continue;
            }
            let rg_reader = get_rg(rg_idx)?;
            let mut readers = Vec::with_capacity(col_bindings.len());
            for &(idx, _, _) in &col_bindings {
                readers.push(goose_parquet::decoder::fallback::open_rg_column_reader(
                    rg_reader.as_ref(),
                    idx,
                )?);
            }
            let mut scratch = goose_parquet::decoder::fallback::DecodeScratch::default();
            for start in (0..rg_rows).step_by(DELETE_DECODE_CHARGE_STRIDE) {
                let rows = (rg_rows - start).min(DELETE_DECODE_CHARGE_STRIDE);
                let mut vecs = Vec::with_capacity(col_bindings.len());
                for (reader, (idx, file_dt, target_dt)) in readers.iter_mut().zip(&col_bindings) {
                    let raw = goose_parquet::decoder::fallback::decode_column_chunk(
                        reader,
                        &pq_cols[*idx],
                        file_dt,
                        rows,
                        &mut scratch,
                    )?;
                    vecs.push(if file_dt == target_dt {
                        raw
                    } else {
                        promote_vector(&raw, target_dt)?
                    });
                }
                set.append(&vecs, rows, limit, &mut writer)?;
            }
        }
        set.finish(writer)
    }

    fn load_puffin_dv_cached(
        &self,
        dv_key: &str,
        offset: i64,
        size: i64,
    ) -> exn::Result<Arc<RoaringTreemap>, IoError> {
        let cache_key = (dv_key.to_owned(), offset, size);
        {
            let guard = self.delete_cache.read();
            if let Some(bm) = guard.get_dv(&cache_key) {
                return Ok(bm);
            }
        }
        let bm = if let Some(ref store) = self.store {
            read_puffin_deletion_vector_from_store(store, dv_key, offset, size)?
        } else {
            read_puffin_deletion_vector(Path::new(dv_key), offset, size)?
        };
        let mut charge = IoMemoryCharge::new(ContainerMemory::current());
        charge.grow_to(estimate_roaring_bytes(&bm), "Iceberg deletion vector")?;
        let arc = Arc::new(bm);
        let mut guard = self.delete_cache.write();
        let (cached, inserted) = guard.insert_dv(cache_key, arc);
        if inserted {
            self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
        }
        Ok(cached)
    }

    fn load_pos_delete_parquet_cached(
        &self,
        del_key: &str,
    ) -> exn::Result<Arc<HashMap<String, RoaringTreemap>>, IoError> {
        {
            let guard = self.delete_cache.read();
            if let Some(map) = guard.get_pos(del_key) {
                return Ok(map);
            }
        }
        let (meta, pq_reader) = self.open_parquet_reader(del_key)?;
        let per_file =
            self.decode_pos_delete_row_groups(&meta, |rg_idx| pq_reader.get_row_group(rg_idx))?;
        let arc = Arc::new(per_file);
        let mut guard = self.delete_cache.write();
        let (cached, inserted) = guard.insert_pos(del_key.to_owned(), arc);
        if inserted {
            self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
        }
        Ok(cached)
    }

    // Bind by ID before using names. The evolved struct decoder produces the
    // selected schema's names even if a data file predates a rename or reorder.
    fn resolve_iceberg_field_by_id(
        &self,
        field_id: i32,
    ) -> exn::Result<(IcebergField, IcebergField, Vec<String>), IoError> {
        if let Some(&idx) = self.id_to_col_idx.get(&field_id) {
            let field = &self.ice_fields[idx];
            return Ok((field.clone(), field.clone(), Vec::new()));
        }
        let mut path = Vec::new();
        for fields in std::iter::once(&self.ice_fields)
            .chain(self.all_schemas.iter().rev().map(|s| &s.fields))
        {
            for root in fields {
                if let Some(leaf) = struct_field(root, field_id, &mut path)? {
                    let mut root = root.clone();
                    root.required = false;
                    return Ok((root, leaf, path));
                }
            }
        }
        exn::bail!(IoError::internal(format!(
            "Unknown Iceberg equality field ID {field_id}"
        )))
    }

    fn load_eq_delete_parquet_cached(
        &self,
        del_key: &str,
        equality_ids: &[i32],
    ) -> exn::Result<Arc<EqualityDeleteSet>, IoError> {
        let cache_key = (del_key.to_owned(), equality_ids.to_vec());
        {
            let guard = self.delete_cache.read();
            if let Some(eq) = guard.get_eq(&cache_key) {
                return Ok(eq);
            }
        }
        let (meta, pq_reader) = self.open_parquet_reader(del_key)?;
        let eq_set = self.decode_eq_delete_row_groups(&meta, del_key, equality_ids, |rg_idx| {
            pq_reader.get_row_group(rg_idx)
        })?;
        let arc = Arc::new(eq_set);
        let mut guard = self.delete_cache.write();
        let (cached, inserted) = guard.insert_eq(cache_key, arc);
        if inserted {
            self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
        }
        Ok(cached)
    }
}
