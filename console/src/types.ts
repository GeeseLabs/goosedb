export type Palette = "paper" | "slate" | "dark";
export type PageId = "sql" | "jobs" | "cluster" | "profile";
export type StageExecutionMode = "auto" | "interactive" | "batch";

export interface HealthResponse {
  status: string;
  draining: boolean;
}

export interface SandboxPosture {
  local_path_confinement: boolean;
  auth_required: boolean;
  read_only: boolean;
  memory_limit_bytes: number | null;
  default_max_scan_bytes: number | null;
  default_timeout_ms: number | null;
  scratch_enabled: boolean;
  job_store_tier: string;
  object_cache_enabled: boolean;
  max_cell_input_rows: number;
  max_cell_input_bytes: number;
  notebooks_enabled: boolean;
}

export interface LocalEngineStatus {
  threads: number;
  local_files_root?: string | null;
}

export interface LocalDataFile {
  name: string;
  rel_path: string;
  path: string;
  kind: string;
  size_bytes: number;
  modified_ms?: number | null;
}

export interface LocalFilesResponse {
  enabled: boolean;
  root: string | null;
  root_name: string | null;
  files: LocalDataFile[];
  truncated: boolean;
}

export interface SourceVersionDto {
  table: string;
  kind: string;
  location?: string | null;
  snapshot_id?: number | null;
  etag?: string | null;
  mtime_ms?: number | null;
  size_bytes?: number | null;
  fingerprint: string;
}

export interface SourceVersionDriftDto {
  table: string;
  kind: string;
  status?: "changed" | "unknown";
  previous_fingerprint: string;
  current_fingerprint?: string | null;
  previous_snapshot_id?: number | null;
  current_snapshot_id?: number | null;
  reason: string;
}

export interface NotebookMetaDto {
  name: string;
  title?: string | null;
  updated_at_ms: number;
  size_bytes: number;
}

export interface NotebookListResponse {
  enabled: boolean;
  notebooks: NotebookMetaDto[];
}

export interface NotebookFileResponse {
  etag: string;
  name: string;
  content: string;
  updated_at_ms: number;
  size_bytes: number;
}

export interface CacheStats {
  l1_hits: number;
  l2_hits: number;
  l2_misses: number;
  l2_read_overloads: number;
  l2_read_busy_misses: number;
  l2_read_memory_misses: number;
  write_rejections: number;
  bypasses: number;
  managed_memory_bytes: number;
  managed_memory_limit_bytes: number;
  peak_disk_bytes: number;
  startup_mode: string;
  inner_get_requests: number;
  inner_bytes_transferred: number;
}

// Decimal strings preserve the full u64 range. Older coordinators send numbers.
type WireId = string | number;

export interface WorkerEntry {
  worker_id: string;
  rpc_addr: string;
  http_addr: string | null;
  cpu_cores: number;
  slot_capacity: number;
  active_tasks: number;
  last_heartbeat_ms: number;
  registered_at_ms: number;
  state: string;
  generation: WireId;
  instance_id: WireId;
  cache?: CacheStats | null;
}

export interface ClusterMetrics {
  queued_queries: number;
  active_queries: number;
  healthy_workers: number;
  draining_workers: number;
  idle_seconds: number;
  scale_out_threshold_bytes: number;
  total_cluster_cores: number;
  queued_jobs: number;
}

export interface ClusterResponse {
  coordinator_id?: string;
  mode: string;
  scale_out_threshold_bytes: number;
  workers: WorkerEntry[];
  metrics: ClusterMetrics;
  cache: CacheStatsResponse;
  sandbox: SandboxPosture;
  local_engine?: LocalEngineStatus | null;
}

export interface ClusterReloadResponse {
  reloaded: boolean;
  mounts: number;
  static_tokens: number;
  cluster_tokens: number;
  restart_required_fields?: string[];
  warnings?: string[];
}

export interface WorkspaceDocumentResponse {
  editable: boolean;
  path_basename: string | null;
  content: string;
  etag: string;
  has_auth_section: boolean;
  read_only: boolean;
  has_redacted_secrets?: boolean;
}

export interface WorkspaceChangeDto {
  kind: "added" | "modified" | "removed" | string;
  section: string;
  name: string;
}

export interface PutWorkspaceResponse extends ClusterReloadResponse {
  valid: boolean;
  saved: boolean;
  dry_run: boolean;
  etag: string;
  changes: WorkspaceChangeDto[];
  diff: string;
}

export interface FieldDto {
  name: string;
  data_type: string;
  nullable: boolean;
}

export interface TableRecord {
  name: string;
  kind: string;
  location: string | null;
  paths: string[];
  partition_by: string[];
  namespace: string | null;
  snapshot_id: number | null;
  format_version?: number | null;
  estimated_rows: number | null;
  estimated_bytes: number | null;
  schema_fields: FieldDto[];
}

export interface CatalogView {
  tables: TableRecord[];
  catalogs: Record<string, string[]>;
}

export interface IcebergSnapshotDto {
  snapshot_id: number;
  timestamp_ms: number;
  operation?: string | null;
  summary?: Record<string, string>;
}

export interface FileDiagnosticDto {
  path: string;
  size_bytes: number;
  row_count?: number | null;
  row_group_count?: number | null;
}

export interface TableMaintenanceReport {
  table: TableRecord;
  table_name: string;
  format: string;
  format_version?: number | null;
  location: string;
  file_count: number;
  total_bytes: number;
  total_rows: number;
  total_row_groups: number;
  avg_file_size_bytes: number;
  avg_row_group_rows: number;
  small_file_count: number;
  small_file_threshold_bytes: number;
  delete_file_count: number;
  compaction_recommended: boolean;
  compaction_reason: string;
  current_snapshot_id?: number | null;
  snapshots: IcebergSnapshotDto[];
  files: FileDiagnosticDto[];
}

export interface ScanTimingDto {
  read_intervals: number;
  cpu_samples: number;
  unavailable_samples: number;
  sampled_source_cpu_ms: number | null;
  sampled_source_wall_ms: number;
  claim_calls: number;
  claim_ms: number;
}

export interface MetricsDto {
  wall_time_ms: number;
  rows_in: number;
  rows_out: number;
  batches_in: number;
  batches_out: number;
  morsels_processed: number;
  bytes_scanned: number;
  pruned_row_groups: number;
  pruned_files: number;
  file_counts_incomplete?: boolean;
  spilled_bytes?: number;
  spill_files?: number;
  scan_timing?: ScanTimingDto | null;
}

export interface ShuffleEdge {
  exchange: string;
  sender: number | null;
  receiver: number | null;
  counters: Record<string, number>;
}

export interface TaskDistribution { n: number; p50: number | null; p90: number | null; max: number; approximate: boolean }
export interface TaskAttempt {
  shard: number; worker: string; attempt: WireId | null; start_ns: number; end_ns: number;
  wall_ns: number; input_rows: number | null; phase_ns: number[]; driver_skew_ns?: number | null; slowest_driver?: number | null; replay: boolean; success: boolean;
}
export interface TaskStage {
  stage: string; truncated: boolean; wall_ns?: TaskDistribution; max_p50?: number | null;
  long_tail?: boolean; evidence?: string; unobserved_fraction?: number; replays?: number; failures?: number;
  slowest?: TaskAttempt[]; details?: TaskAttempt[]; phase_ns?: TaskDistribution[];
  buckets?: {row_max_mean: number | null; byte_max_mean: number | null; rows: TaskDistribution; bytes: TaskDistribution; largest_by_bytes: [number,number,number][]} | null;
}

export interface DispatchGroup {
  id: string;
  stages: string[];
  operators?: string[];
  predecessors: string[];
  start_ns: number;
  end_ns: number;
  gap_ns: number;
  half_span_savings_ns: number;
}

export type CriticalPath = { unavailable: string } | {
  span_ns: number;
  path: string[];
  groups: DispatchGroup[];
  savings_ns: Record<string, number>;
};

export interface ShuffleProfileDto {
  critical_path?: CriticalPath;
  stages?: TaskStage[];
  truncated?: boolean;
  edges: ShuffleEdge[];
  missing_workers: string[];
  omitted_edge_count?: number;
  omitted_edge_count_estimated?: boolean;
  omitted_counters?: Record<string, number>;
  prior_attempt_missing?: boolean;
}

export interface QueryTimingDto {
  planning_ns: number;
  open_job_ns: number;
  final_stage_ns: number;
  result_collect_ns: number;
  clear_job_ns: number;
  post_exec_ns: number;
}

export interface StageMemoryDto {
  stage_id: number;
  dispatched_bytes?: number | null;
  effective_bytes: Array<number | null>;
}

export interface ProfileNodeDto {
  query_timing_ns?: QueryTimingDto | null;
  stage_memory?: StageMemoryDto[];
  omitted_stage_memory_count?: number;
  shuffle?: ShuffleProfileDto;
  local_operator_ids?: string[];
  operator: string;
  metrics: MetricsDto;
  children: ProfileNodeDto[];
}

export interface RboTraceDto {
  iteration: number;
  rule: string;
  changed: boolean;
  plan_after: string;
}

export interface FragmentAttemptDto {
  stage: number;
  shard: number;
  width: number;
  attempt: WireId;
  error?: string | null;
  failed_at_ms?: number | null;
  worker: string;
  replay: boolean;
  committed: boolean;
  scanned_splits: number;
  output_chunks: number;
}

export interface JobProgressDto {
  fragment_attempts?: FragmentAttemptDto[];
  attempts?: FragmentAttemptDto[];
  distributed_execution_id?: WireId | null;
  phase?: string | null;
  current_stage: number;
  total_stages: number;
  splits_done: number;
  splits_total: number;
  rows_scanned: number;
  bytes_scanned: number;
  charged_scan_bytes?: number | null;
  estimated_scan_bytes: number;
  spilled_bytes: number;
  active_workers: number;
}

export interface JobResultManifestDto {
  chunk_count: number;
  total_rows: number;
  total_bytes?: number;
  preferred_chunk_rows?: number;
  binary_encoding?: string;
  expires_at_ms?: number | null;
  inline?: boolean;
  spilled?: boolean;
  expired?: boolean;
}

export interface EncodeReportDto {
  profile?: string;
  format?: string;
  codec?: string;
  rows_written?: number;
  bytes_written?: number;
  uncompressed_bytes?: number;
  uncompressed_estimate_bytes?: number;
  compression_ratio?: number;
  [key: string]: unknown;
}

export interface SinkCommitSummary {
  location?: string;
  rows_written?: number;
  files_written?: number;
  bytes_written?: number;
  snapshot_id?: number | null;
}

export interface WorkspacePlanMount {
  name: string;
  kind: string;
  uri: string;
  auth: string;
  tables: string[] | null;
  deferred_fields: string[];
}

export interface WorkspacePlanSecret {
  name: string;
  kind: string;
  scope: string | null;
  sources: string[];
  deferred_fields: string[];
}

export interface WorkspacePlan {
  catalog: string | null;
  mounts: WorkspacePlanMount[];
  secrets: WorkspacePlanSecret[];
}

export interface WorkspaceValidationResponse {
  declarations: number;
  default_stage_execution_mode?: string;
  plan?: WorkspacePlan;
  formatted?: string;
}

export interface SqlLocation {
  primary: { start: number; end: number };
  related?: { start: number; end: number } | null;
  types?: [string, string] | null;
}

export interface JobRecord {
  sql_location?: SqlLocation | null;
  job_id: string;
  ephemeral?: boolean;
  owner_subject?: string;
  tenant_id?: string;
  sql: string;
  params?: Record<string, unknown>;
  state: string;
  routing_mode: string | null;
  stage_execution_mode?: StageExecutionMode | string | null;
  submitted_at_ms?: number | null;
  started_at_ms?: number | null;
  finished_at_ms?: number | null;
  wall_ms: number;
  total_rows: number;
  bytes_scanned: number;
  pruned_row_groups: number;
  pruned_files: number;
  file_counts_incomplete?: boolean;
  needed_workers?: number | null;
  schema: FieldDto[];
  coordinator_id: string;
  result?: JobResultManifestDto | null;
  progress?: JobProgressDto | null;
  attempts?: FragmentAttemptDto[];
  logical_plan?: string | null;
  optimized_plan?: string | null;
  physical_plan?: string | null;
  rbo_trace?: RboTraceDto[];
  profile?: ProfileNodeDto | null;
  sink_summary?: SinkCommitSummary | null;
  encode_report?: EncodeReportDto | null;
  result_uri?: string | null;
  error?: string | null;
  error_code?: string | null;
  explain_text?: string | null;
  source_versions?: SourceVersionDto[];
}

export interface JobsListResponse {
  next_cursor?: string | null;
  total_count: number;
  returned_count: number;
  truncated: boolean;
  jobs: JobRecord[];
}

export type ResultSortDirection = "asc" | "desc";

export type ResultFilterOp =
  | "eq"
  | "neq"
  | "gt"
  | "gte"
  | "lt"
  | "lte"
  | "contains"
  | "is_null"
  | "is_not_null";

export interface ResultSortSpec {
  column_index: number;
  column?: string;
  direction: ResultSortDirection;
}

export interface ResultFilterSpec {
  column_index: number;
  column?: string;
  op: ResultFilterOp;
  value?: string;
}

export interface ResultViewQuery {
  sort?: ResultSortSpec | null;
  filters?: ResultFilterSpec[];
}

export interface ResultChunkResponse {
  chunk_index: number;
  chunk_count: number;
  row_count: number;
  total_rows?: number;
  source_total_rows?: number;
  rows: unknown[][];
}

export interface ColumnHistogramBinDto {
  from: number;
  to: number;
  count: number;
}

export interface ColumnTopValueDto {
  label: string;
  count: number;
  pct: number;
}

export interface ColumnStatsDto {
  name: string;
  data_type: string;
  non_null: number;
  null_count: number;
  null_pct: number;
  distinct: number;
  distinct_capped: boolean;
  min?: string;
  max?: string;
  avg?: number;
  std?: number;
  q25?: number;
  q50?: number;
  q75?: number;
  histogram?: ColumnHistogramBinDto[];
  top_values?: ColumnTopValueDto[];
}

export interface JobColumnStatsResponse {
  total_rows: number;
  columns: ColumnStatsDto[];
}

export interface CacheStatsResponse {
  coordinator: CacheStats | null;
  workers: Record<string, CacheStats>;
}

export interface WorkerSlotDriver {
  tenant: string;
  weight: number;
  service_ns: number;
  runnable: boolean;
}

export interface WorkerSlotEvent {
  sequence: number;
  elapsed_ns: number;
  ticket: number;
  job: number;
  stage: number;
  tenant: string;
  action: string;
  occupied: number;
  pending: number;
}

export interface WorkerSlotsResponse {
  worker_id: string;
  instance_id: WireId;
  capacity: number;
  occupied: number;
  pending: number;
  peak: number;
  weight_conflicts: number;
  elapsed_ns: number;
  thread_cpu_clock?: string | null;
  remote_payload_bytes: number;
  remote_read_ns: number;
  drivers: WorkerSlotDriver[];
  events: WorkerSlotEvent[];
}
