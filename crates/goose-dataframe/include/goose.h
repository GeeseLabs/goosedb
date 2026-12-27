/*
 * Copyright 2026 GooseDB Developers
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef GOOSE_H
#define GOOSE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define GOOSE_ABI_VERSION 1
#define GOOSE_VERSION_MAJOR 0
#define GOOSE_VERSION_MINOR 1
#define GOOSE_VERSION_PATCH 0
#define GOOSE_VERSION_STRING "0.1.0"

#ifndef GOOSE_API
#if defined(_WIN32) && defined(GOOSE_BUILD_SHARED)
#define GOOSE_API __declspec(dllexport)
#elif defined(_WIN32) && defined(GOOSE_USE_SHARED)
#define GOOSE_API __declspec(dllimport)
#elif defined(__GNUC__) || defined(__clang__)
#define GOOSE_API __attribute__((visibility("default")))
#else
#define GOOSE_API
#endif
#endif

#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE

#define ARROW_FLAG_DICTIONARY_ORDERED 1
#define ARROW_FLAG_NULLABLE 2
#define ARROW_FLAG_MAP_KEYS_SORTED 4

struct ArrowSchema {
  const char* format;
  const char* name;
  const char* metadata;
  int64_t flags;
  int64_t n_children;
  struct ArrowSchema** children;
  struct ArrowSchema* dictionary;

  void (*release)(struct ArrowSchema*);
  void* private_data;
};

struct ArrowArray {
  int64_t length;
  int64_t null_count;
  int64_t offset;
  int64_t n_buffers;
  int64_t n_children;
  const void** buffers;
  struct ArrowArray** children;
  struct ArrowArray* dictionary;

  void (*release)(struct ArrowArray*);
  void* private_data;
};

#endif /* ARROW_C_DATA_INTERFACE */

#ifndef ARROW_C_STREAM_INTERFACE
#define ARROW_C_STREAM_INTERFACE

struct ArrowArrayStream {
  int (*get_schema)(struct ArrowArrayStream*, struct ArrowSchema* out);
  int (*get_next)(struct ArrowArrayStream*, struct ArrowArray* out);
  const char* (*get_last_error)(struct ArrowArrayStream*);

  void (*release)(struct ArrowArrayStream*);
  void* private_data;
};

#endif /* ARROW_C_STREAM_INTERFACE */

typedef struct GooseDatabase GooseDatabase;
typedef struct GooseSession GooseSession;

/* Initialize struct_size to sizeof(GooseDbOptions) and zero-initialize unused fields.
 * Zero-initialized fields select engine defaults:
 * - memory_limit_bytes == 0: database/host default memory limit.
 * - num_threads == 0: default execution thread count.
 * - scratch_dir == NULL: in-memory only (no local spill directory).
 * - workspace_dsl == NULL: default empty workspace.
 * - disallow_local_paths == 0: local filesystem paths are allowed (equivalent to
 *   allow_local_paths = true); set non-zero to confine/block local paths.
 *
 * Future minor versions only append fields: older caller prefixes are zero-extended,
 * and newer callers with larger struct_size are accepted when all trailing bytes past
 * sizeof(GooseDbOptions) are zero (up to the library's struct_size cap); non-zero
 * trailing bytes fail explicitly instead of being silently ignored. */
typedef struct GooseDbOptions {
  size_t struct_size;
  uint64_t memory_limit_bytes;
  size_t num_threads;
  const char *scratch_dir;
  /* Inline TOML, JSON object, or {"dsl":"...","base_dir":"/absolute/parent"} for a Goosefile. */
  const char *workspace_dsl;
  /* 0 permits local filesystem paths (default, matching allow_local_paths = true);
   * non-zero confines/forbids local paths (allow_local_paths = false). */
  int disallow_local_paths;
} GooseDbOptions;

/* Initialize struct_size to sizeof(GooseSessionOptions) and zero-initialize unused fields.
 * Zero defaults: memory_limit_bytes == 0 (inherit database limit), num_threads == 0
 * (inherit database thread count), read_only == 0 (read-write), tenant_id == NULL
 * ("default"), timeout_ms == 0 (no session timeout override; inherit workspace limit). */
typedef struct GooseSessionOptions {
  size_t struct_size;
  uint64_t memory_limit_bytes;
  size_t num_threads;
  int read_only;
  const char *tenant_id;
  /* Per-query timeout in milliseconds (0 = no session override; capped by workspace limits). */
  uint64_t timeout_ms;
} GooseSessionOptions;

/* Borrowed statement-local Arrow table passed via GooseQueryOptions.
 * All pointers are borrowed for the duration of the query submission call only;
 * the caller retains ownership and releases schema and batches afterward.
 * If num_batches == 0, batches may be NULL (empty table with the given schema). */
typedef struct GooseTableBinding {
  const char* name;
  const struct ArrowSchema* schema;
  const struct ArrowArray* batches;
  size_t num_batches;
} GooseTableBinding;

/* Initialize struct_size to sizeof(GooseQueryOptions) and zero-initialize unused fields.
 * Zero defaults:
 * - timeout_ms == 0: inherit session/workspace timeout limit.
 * - has_cancel_epoch == 0: sample the session's current cancel epoch at entry
 *   (cancel_epoch must be 0 when has_cancel_epoch == 0).
 * - table_bindings == NULL, num_table_bindings == 0: no statement-local tables. */
typedef struct GooseQueryOptions {
  size_t struct_size;
  /* Per-query timeout in milliseconds (0 = inherit session/workspace limit; capped by both). */
  uint64_t timeout_ms;
  /* Non-zero to require the session's cancel epoch to equal cancel_epoch at submission. */
  int has_cancel_epoch;
  uint64_t cancel_epoch;
  const GooseTableBinding* table_bindings;
  size_t num_table_bindings;
} GooseQueryOptions;

/* Initialize struct_size to sizeof(GooseProgress). On return struct_size reports
 * the populated prefix length (min(caller_size, known_size)) and any extra trailing
 * bytes past the known layout are zeroed.
 * Phases: 0 idle, 1 planning, 2 running, 3 succeeded, 4 failed, 5 cancelled. */
typedef struct GooseProgress {
  size_t struct_size;
  uint32_t phase;
  uint64_t current_stage, total_stages, splits_done, splits_total;
  uint64_t rows_scanned, bytes_scanned, spilled_bytes;
  uint64_t remaining_table_bytes; /* UINT64_MAX for an unlimited query. */
} GooseProgress;

/* Extended snapshot for cancellable job submission, populated by goose_session_job_progress.
 * Initialize progress.struct_size to sizeof(GooseJobProgress). On return progress.struct_size
 * reports the populated byte length and any extra trailing bytes are zeroed. */
typedef struct GooseJobProgress {
  GooseProgress progress;
  uint64_t abi_version, cancel_epoch;
} GooseJobProgress;

GOOSE_API const char* goose_version(void);
/* Returns the runtime C ABI version (matches GOOSE_ABI_VERSION). */
GOOSE_API uint32_t goose_abi_version(void);
/* NULL options use defaults. When supplied, out_error receives NULL on success or a
 * URI-redacted thread-local diagnostic valid until the next open or error lookup on this
 * thread. On failure, goose_last_error_json() also returns the structured JSON report. */
GOOSE_API GooseDatabase* goose_db_open(const char* uri_or_path, const GooseDbOptions* options, const char** out_error);
GOOSE_API void goose_db_close(GooseDatabase* db);
/* NULL db opens a private in-memory database. Child sessions and streams retain it.
 * On failure, out_error and goose_last_error_json() receive redacted diagnostics. */
GOOSE_API GooseSession* goose_session_open(GooseDatabase* db, const GooseSessionOptions* options, const char** out_error);
GOOSE_API void goose_session_close(GooseSession* session);
/* A Goosefile replaces the session workspace. A Goosefile object as above uses file rules. */
GOOSE_API int goose_session_apply_workspace(GooseSession* session, const char* dsl_text);
/* Transfers ownership of stream on success and failure. */
GOOSE_API int goose_session_import_arrow_stream(GooseSession* session, const char* table_name, struct ArrowArrayStream* stream);
/* Parameters are borrowed for this call only. Supply both NULL or a one-row struct
 * with named scalar fields. Release out_stream after consuming it.
 *
 * Stream error format: when out_stream->get_schema or out_stream->get_next returns
 * non-zero, out_stream->get_last_error(out_stream) returns a URI-redacted string of the
 * form "GooseError:<json>" where <json> has the same schema as goose_session_last_error_json
 * (error, error_code, category, retryable, and optional context, causes, truncated).
 * Mid-stream errors from get_next also update goose_session_last_error and
 * goose_session_last_error_json on the originating session while it remains open. */
GOOSE_API int goose_session_query_arrow_stream(GooseSession* session, const char* sql, const struct ArrowSchema* params_schema, const struct ArrowArray* params_row, struct ArrowArrayStream* out_stream);
/* Like goose_session_query_arrow_stream, with explicit per-query options (timeout_ms,
 * cancel_epoch, and borrowed statement-local table bindings). NULL options use defaults. */
GOOSE_API int goose_session_query_arrow_stream_with_options(GooseSession* session, const char* sql, const struct ArrowSchema* params_schema, const struct ArrowArray* params_row, const GooseQueryOptions* options, struct ArrowArrayStream* out_stream);
/* These operations may run concurrently with query submission and Arrow get_next.
 * Close a handle only after all concurrent calls using it have finished. */
GOOSE_API int goose_session_cancel(GooseSession* session);
GOOSE_API int goose_session_progress(const GooseSession* session, GooseProgress* out_progress);
GOOSE_API int goose_session_job_progress(const GooseSession* session, GooseJobProgress* out_progress);
/* The returned URI-redacted diagnostic is valid until the next open or error lookup on this thread. */
GOOSE_API const char* goose_session_last_error(const GooseSession* session);
/* Returns URI-redacted structured JSON for the last session error (error, error_code, category, retryable, context, causes, truncated), or NULL if none. */
GOOSE_API const char* goose_session_last_error_json(const GooseSession* session);
/* Returns URI-redacted structured JSON for the last thread-local error (e.g. from goose_db_open,
 * goose_session_open, or a NULL-session call), or NULL if the last open succeeded / none. */
GOOSE_API const char* goose_last_error_json(void);

#ifdef __cplusplus
}
#endif

#endif /* GOOSE_H */
