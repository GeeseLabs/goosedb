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

/* Initialize struct_size to sizeof(the struct) and zero unused fields.
 * Zero limits use database defaults. Future minor versions only append fields:
 * older caller prefixes are zero-extended and newer trailing bytes must be zero
 * when targeting an older library. This ABI accepts at most one additional
 * zero-initialized uint64_t in an options struct. */
typedef struct GooseDbOptions {
  size_t struct_size;
  uint64_t memory_limit_bytes;
  size_t num_threads;
  const char *scratch_dir;
  /* Inline TOML, YAML, JSON or {"dsl":"...","base_dir":"/absolute/parent"} for a Goosefile. */
  const char *workspace_dsl;
  /* 0 permits local filesystem paths (default); non-zero confines local paths. */
  int disallow_local_paths;
} GooseDbOptions;

typedef struct GooseSessionOptions {
  size_t struct_size;
  uint64_t memory_limit_bytes;
  size_t num_threads;
  int read_only;
  const char *tenant_id;
} GooseSessionOptions;

/* Initialize struct_size to sizeof(GooseProgress). On return struct_size reports
 * the populated prefix length. A single extra uint64_t is zeroed.
 * Phases: 0 idle, 1 planning, 2 running, 3 succeeded, 4 failed, 5 cancelled. */
typedef struct GooseProgress {
  size_t struct_size;
  uint32_t phase;
  uint64_t current_stage, total_stages, splits_done, splits_total;
  uint64_t rows_scanned, bytes_scanned, spilled_bytes;
  uint64_t remaining_table_bytes; /* UINT64_MAX for an unlimited query. */
} GooseProgress;

/* Optional extended snapshot for cancellable submissions. Set progress.struct_size
 * to sizeof(GooseJobProgress) and pass &progress to goose_session_progress. */
typedef struct GooseJobProgress {
  GooseProgress progress;
  uint64_t abi_version, cancel_epoch;
} GooseJobProgress;

GOOSE_API const char* goose_version(void);
/* NULL options use defaults. When supplied, out_error receives NULL on success or a
 * thread-local diagnostic valid until the next open or error lookup on this thread. */
GOOSE_API GooseDatabase* goose_db_open(const char* uri_or_path, const GooseDbOptions* options, const char** out_error);
GOOSE_API void goose_db_close(GooseDatabase* db);
/* NULL db opens a private in-memory database. Child sessions and streams retain it. */
GOOSE_API GooseSession* goose_session_open(GooseDatabase* db, const GooseSessionOptions* options, const char** out_error);
GOOSE_API void goose_session_close(GooseSession* session);
/* A Goosefile replaces the session workspace. A Goosefile object as above uses file rules. */
GOOSE_API int goose_session_apply_workspace(GooseSession* session, const char* dsl_text);
/* Transfers ownership of stream on success and failure. */
GOOSE_API int goose_session_import_arrow_stream(GooseSession* session, const char* table_name, struct ArrowArrayStream* stream);
/* Parameters are borrowed for this call only. Supply both NULL or a one-row struct
 * with named scalar fields. Release out_stream after consuming it.
 * To include argument preparation in cancellation, name the scalar struct
 * "goose.cancel_epoch:<decimal>" using the epoch sampled before preparation. */
GOOSE_API int goose_session_query_arrow_stream(GooseSession* session, const char* sql, const struct ArrowSchema* params_schema, const struct ArrowArray* params_row, struct ArrowArrayStream* out_stream);
/* These operations may run concurrently with query submission and Arrow get_next.
 * Close a handle only after all concurrent calls using it have finished. */
GOOSE_API int goose_session_cancel(GooseSession* session);
GOOSE_API int goose_session_progress(const GooseSession* session, GooseProgress* out_progress);
/* The returned diagnostic is valid until the next open or error lookup on this thread. */
GOOSE_API const char* goose_session_last_error(const GooseSession* session);
/* Returns structured JSON for the last session error (error, error_code, category, retryable, context, causes, truncated), or NULL if none. */
GOOSE_API const char* goose_session_last_error_json(const GooseSession* session);

#ifdef __cplusplus
}
#endif

#endif /* GOOSE_H */
