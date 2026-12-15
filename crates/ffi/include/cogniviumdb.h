#ifndef COGNIVIUMDB_H
#define COGNIVIUMDB_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define COGNIVIUM_ABI_V1_MAJOR 1u
#define COGNIVIUM_ABI_V1_MINOR 9u
#define COGNIVIUM_ABI_V1_VERSION ((COGNIVIUM_ABI_V1_MAJOR << 16u) | COGNIVIUM_ABI_V1_MINOR)
#define COGNIVIUM_V1_MAX_OPEN_CONFIG_BYTES 65536u
#define COGNIVIUM_V1_MAX_EXECUTE_INPUT_BYTES 16777216u
#define COGNIVIUM_V1_MAX_EXECUTE_RESULT_BYTES 67108864u
#define COGNIVIUM_V1_MAX_DATABASE_HANDLES 4096u
#define COGNIVIUM_V1_MAX_RETAINED_OUTPUT_BUFFERS 65536u

typedef uint64_t CogniviumHandle;

typedef struct CogniviumBuffer {
    const uint8_t *data;
    size_t len;
    uint64_t allocation_id;
} CogniviumBuffer;

#define COGNIVIUM_BUFFER_INIT {NULL, 0u, 0u}

/* Apache Arrow C Data and C Stream Interface structures. */
#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE
struct ArrowSchema {
    const char *format;
    const char *name;
    const char *metadata;
    int64_t flags;
    int64_t n_children;
    struct ArrowSchema **children;
    struct ArrowSchema *dictionary;
    void (*release)(struct ArrowSchema *);
    void *private_data;
};
struct ArrowArray {
    int64_t length;
    int64_t null_count;
    int64_t offset;
    int64_t n_buffers;
    int64_t n_children;
    const void **buffers;
    struct ArrowArray **children;
    struct ArrowArray *dictionary;
    void (*release)(struct ArrowArray *);
    void *private_data;
};
#endif
#ifndef ARROW_C_STREAM_INTERFACE
#define ARROW_C_STREAM_INTERFACE
struct ArrowArrayStream {
    int (*get_schema)(struct ArrowArrayStream *, struct ArrowSchema *);
    int (*get_next)(struct ArrowArrayStream *, struct ArrowArray *);
    const char *(*get_last_error)(struct ArrowArrayStream *);
    void (*release)(struct ArrowArrayStream *);
    void *private_data;
};
#endif
#define COGNIVIUM_ARROW_STREAM_INIT {NULL, NULL, NULL, NULL, NULL}

typedef enum CogniviumStatus {
    COGNIVIUM_STATUS_OK = 0,
    COGNIVIUM_STATUS_INVALID_ARGUMENT = 1,
    COGNIVIUM_STATUS_INVALID_HANDLE = 2,
    COGNIVIUM_STATUS_INVALID_OPERATION = 3,
    COGNIVIUM_STATUS_DATABASE_ERROR = 4,
    COGNIVIUM_STATUS_INVALID_BUFFER = 5,
    COGNIVIUM_STATUS_INTERNAL_ERROR = 6,
    COGNIVIUM_STATUS_RESOURCE_EXHAUSTED = 7,
    COGNIVIUM_STATUS_PANIC = 255
} CogniviumStatus;

typedef enum CogniviumOperation {
    COGNIVIUM_OPERATION_QUERY = 1,
    COGNIVIUM_OPERATION_INGEST = 2,
    COGNIVIUM_OPERATION_GRAPH_RAG = 3,
    COGNIVIUM_OPERATION_VERIFY_ANSWER = 4,
    COGNIVIUM_OPERATION_UPSERT_RESOURCE = 5,
    COGNIVIUM_OPERATION_GET_RESOURCE = 6,
    COGNIVIUM_OPERATION_DELETE_RESOURCE = 7,
    COGNIVIUM_OPERATION_SEARCH_RESOURCES = 8,
    COGNIVIUM_OPERATION_UPSERT_MEMORY = 9,
    COGNIVIUM_OPERATION_LIST_MEMORIES = 10,
    COGNIVIUM_OPERATION_DELETE_MEMORY = 11,
    COGNIVIUM_OPERATION_OUTBOX = 12,
    COGNIVIUM_OPERATION_ACK_OUTBOX = 13,
    COGNIVIUM_OPERATION_SEARCH_MEMORIES = 14,
    COGNIVIUM_OPERATION_REAP_EXPIRED_MEMORIES = 15,
    COGNIVIUM_OPERATION_REAP_RETAINED_ARTIFACTS = 16,
    COGNIVIUM_OPERATION_GET_DELETION_RECORD = 17,
    COGNIVIUM_OPERATION_ESTABLISH_DELETION_HOLD = 18,
    COGNIVIUM_OPERATION_RELEASE_DELETION_HOLD = 19,
    COGNIVIUM_OPERATION_RECORD_MEMORY_FEEDBACK = 20,
    COGNIVIUM_OPERATION_RECORD_REVIEWED_MEMORY_FEEDBACK = 21,
    COGNIVIUM_OPERATION_SEARCH_MEMORY_FEEDBACK = 22,
    COGNIVIUM_OPERATION_GET_MEMORY_FEEDBACK = 23,
    COGNIVIUM_OPERATION_CONSOLIDATE_MEMORY = 24,
    COGNIVIUM_OPERATION_GET_MEMORY_CONSOLIDATION = 25,
    COGNIVIUM_OPERATION_ADJUDICATE_MEMORY_FEEDBACK = 26,
    COGNIVIUM_OPERATION_GET_MEMORY_FEEDBACK_ADJUDICATION = 27,
    COGNIVIUM_OPERATION_SEARCH_MEMORY_FEEDBACK_ADJUDICATIONS = 28
} CogniviumOperation;

/* Returns (major << 16) | minor and never allocates. */
uint32_t cognivium_abi_version(void);

/*
 * config_json is a UTF-8 object: {"data_dir":"/durable/path"}. The optional
 * "api_keys" string configures credentials for deletion governance,
 * memory-feedback/consolidation operation IDs 18 through 28, and authenticated
 * resource writes. Optional "security_anchor_control_file" is an absolute path
 * to the private host-owned object-security control file and requires api_keys.
 * A configured security handle is refreshed before it is returned. Inputs are
 * copied, parsed, cleared on release and never returned.
 * On success, handle_out is non-zero and error_out is empty. On failure,
 * handle_out is zero and error_out contains a finite UTF-8 JSON error.
 * The two output objects and input bytes must not overlap.
 */
uint32_t cognivium_v1_open(
    const uint8_t *config_json,
    size_t config_len,
    CogniviumHandle *handle_out,
    CogniviumBuffer *error_out);

/*
 * Removes the handle from the registry. A configured security identity and
 * source are invalidated and an active bounded refresh is drained before the
 * call returns. Other operations that already acquired a database reference
 * may finish; later operations return INVALID_HANDLE.
 */
uint32_t cognivium_v1_close(CogniviumHandle handle, CogniviumBuffer *error_out);

/*
 * Executes one operation envelope:
 * {"tenant":"...","idempotency_key":"...","request":{...}}
 * Memory-feedback mutations and consolidation require initiator_bearer_token;
 * deletion-governance operations require both initiator_bearer_token and
 * approval_bearer_token. Resource upsert/delete require initiator_bearer_token
 * when the handle has security_anchor_control_file and then accept optional
 * "purpose" and "workspace" strings. All bearer fields are sensitive
 * caller-owned data.
 * idempotency_key is required only for mutation operation IDs. output is a
 * complete finite JSON success or error and never a borrowed database view.
 * RESOURCE_EXHAUSTED asks the caller to reduce request/result concurrency or
 * release outstanding buffers before retrying with the same idempotency key.
 * If the output registry itself is full, RESOURCE_EXHAUSTED has an empty
 * output because retaining another error buffer would violate the hard limit.
 */
uint32_t cognivium_v1_execute_json(
    CogniviumHandle handle,
    uint32_t operation,
    const uint8_t *input_json,
    size_t input_len,
    CogniviumBuffer *output);

/*
 * Refreshes the immutable private security source selected at open. Calls for
 * one handle are serialized and do not hold the global handle registry lock.
 * The finite JSON result includes refresh_interval_ms. The host must refresh
 * by that interval; stale or failed sources reject authenticated writes.
 */
uint32_t cognivium_v1_refresh_security(
    CogniviumHandle handle,
    CogniviumBuffer *output);

/*
 * Opens an authenticated Arrow C Stream. input_json is a bounded object with
 * initiator_bearer_token, request (QueryRequest), optional purpose/workspace,
 * page_rows and execution. A configured security control source is required.
 * The stream has one total request deadline of 1..30000 ms. Each get_next
 * reauthenticates the original bearer and returns at most one governed batch.
 * get_last_error returns a stable code valid until the next callback/release.
 * On success the caller must invoke stream.release exactly once. Each returned
 * ArrowArray must be released independently, even after stream.release or
 * cognivium_v1_close. Do not copy or mutate the Arrow structures. Serialize
 * callbacks and release for one stream; database close may run concurrently.
 * stream_out and error_out must be distinct writable, uninitialized storage.
 */
uint32_t cognivium_v1_query_arrow(
    CogniviumHandle handle,
    const uint8_t *input_json,
    size_t input_len,
    struct ArrowArrayStream *stream_out,
    CogniviumBuffer *error_out);

/*
 * Releases a non-empty buffer exactly once. The structure is zeroed after a
 * successful release. Do not copy, mutate, dereference after free, or reuse an
 * output structure before releasing its current allocation.
 */
uint32_t cognivium_v1_buffer_free(CogniviumBuffer *buffer);

#ifdef __cplusplus
}
#endif

#endif
