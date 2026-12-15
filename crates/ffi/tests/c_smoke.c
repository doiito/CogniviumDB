#include "cogniviumdb.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

_Static_assert(COGNIVIUM_STATUS_PANIC == 255, "status constants changed");
_Static_assert(COGNIVIUM_OPERATION_ACK_OUTBOX == 13, "operation constants changed");
_Static_assert(COGNIVIUM_OPERATION_SEARCH_MEMORIES == 14, "operation constants changed");
_Static_assert(COGNIVIUM_OPERATION_GET_MEMORY_CONSOLIDATION == 25,
               "existing operation constants changed");
_Static_assert(COGNIVIUM_OPERATION_ADJUDICATE_MEMORY_FEEDBACK == 26,
               "adjudication operation is not tail-appended");
_Static_assert(COGNIVIUM_OPERATION_SEARCH_MEMORY_FEEDBACK_ADJUDICATIONS == 28,
               "adjudication operations are not contiguous");
_Static_assert(sizeof(CogniviumHandle) == sizeof(uint64_t), "handle width changed");
_Static_assert(sizeof(struct ArrowArrayStream) == 5u * sizeof(void *),
               "Arrow C Stream layout changed");
_Static_assert(COGNIVIUM_V1_MAX_EXECUTE_INPUT_BYTES == 16777216u,
               "execute input limit changed");

static int contains(const CogniviumBuffer *buffer, const char *expected) {
    size_t expected_len = strlen(expected);
    if (expected_len > buffer->len) {
        return 0;
    }
    for (size_t index = 0; index <= buffer->len - expected_len; ++index) {
        if (memcmp(buffer->data + index, expected, expected_len) == 0) {
            return 1;
        }
    }
    return 0;
}

static void print_buffer(const CogniviumBuffer *buffer) {
    if (buffer->data != NULL && buffer->len != 0u) {
        (void)fwrite(buffer->data, 1u, buffer->len, stderr);
    }
    (void)fputc('\n', stderr);
}

static void require_status(uint32_t actual, uint32_t expected, const char *label,
                           const CogniviumBuffer *buffer) {
    if (actual != expected) {
        (void)fprintf(stderr, "%s: expected %u, got %u\n", label, expected, actual);
        print_buffer(buffer);
        exit(1);
    }
}

static CogniviumHandle open_database(const char *data_dir) {
    char config[4096];
    int written = snprintf(config, sizeof(config), "{\"data_dir\":\"%s\"}", data_dir);
    if (written <= 0 || (size_t)written >= sizeof(config)) {
        (void)fputs("data directory is too long for C smoke\n", stderr);
        exit(1);
    }
    CogniviumHandle handle = 0u;
    CogniviumBuffer error = COGNIVIUM_BUFFER_INIT;
    uint32_t status = cognivium_v1_open((const uint8_t *)config, (size_t)written,
                                        &handle, &error);
    require_status(status, COGNIVIUM_STATUS_OK, "open", &error);
    if (handle == 0u || error.data != NULL || error.len != 0u || error.allocation_id != 0u) {
        (void)fputs("open returned an invalid success state\n", stderr);
        exit(1);
    }
    return handle;
}

static void close_database(CogniviumHandle handle) {
    CogniviumBuffer error = COGNIVIUM_BUFFER_INIT;
    require_status(cognivium_v1_close(handle, &error), COGNIVIUM_STATUS_OK,
                   "close", &error);
}

int main(int argc, char **argv) {
    if (argc != 2) {
        (void)fputs("usage: c_smoke DATA_DIR\n", stderr);
        return 2;
    }
    if (cognivium_abi_version() != COGNIVIUM_ABI_V1_VERSION) {
        (void)fputs("ABI version mismatch\n", stderr);
        return 1;
    }

    CogniviumHandle handle = open_database(argv[1]);
    static const char arrow_request[] =
        "{\"initiator_bearer_token\":\"reader-key\",\"request\":{\"cypher\":\"MATCH (r:Resource) RETURN r.id LIMIT 1\",\"deadline_ms\":30000}}";
    struct ArrowArrayStream arrow_stream = COGNIVIUM_ARROW_STREAM_INIT;
    CogniviumBuffer arrow_error = COGNIVIUM_BUFFER_INIT;
    require_status(cognivium_v1_query_arrow(handle, (const uint8_t *)arrow_request,
                                            strlen(arrow_request), &arrow_stream, &arrow_error),
                   COGNIVIUM_STATUS_INVALID_ARGUMENT,
                   "Arrow query requires configured security", &arrow_error);
    if (arrow_stream.release != NULL || !contains(&arrow_error, "SECURITY_REQUIRED")) {
        (void)fputs("unauthenticated Arrow stream was published\n", stderr);
        return 1;
    }
    require_status(cognivium_v1_buffer_free(&arrow_error), COGNIVIUM_STATUS_OK,
                   "free Arrow error", &arrow_error);
    CogniviumBuffer unsupported_refresh = COGNIVIUM_BUFFER_INIT;
    require_status(cognivium_v1_refresh_security(handle, &unsupported_refresh),
                   COGNIVIUM_STATUS_INVALID_ARGUMENT,
                   "refresh without configured security", &unsupported_refresh);
    require_status(cognivium_v1_buffer_free(&unsupported_refresh),
                   COGNIVIUM_STATUS_OK, "free refresh error", NULL);
    static const char write_request[] =
        "{\"tenant\":\"tenant-c\",\"idempotency_key\":\"c-resource-1\","
        "\"request\":{\"id\":\"c-resource\",\"payload\":{\"kind\":\"resource\","
        "\"iri\":\"urn:c-sdk\",\"scope\":\"c-smoke\"}}}";
    CogniviumBuffer output = COGNIVIUM_BUFFER_INIT;
    require_status(cognivium_v1_execute_json(
                       handle, COGNIVIUM_OPERATION_UPSERT_RESOURCE,
                       (const uint8_t *)write_request, strlen(write_request), &output),
                   COGNIVIUM_STATUS_OK, "resource write", &output);
    if (!contains(&output, "\"id\":\"c-resource\"")
        || !contains(&output, "\"idempotent_replay\":false")) {
        (void)fputs("resource write response mismatch\n", stderr);
        print_buffer(&output);
        return 1;
    }
    CogniviumBuffer copied = output;
    require_status(cognivium_v1_buffer_free(&output), COGNIVIUM_STATUS_OK,
                   "buffer free", &output);
    require_status(cognivium_v1_buffer_free(&copied), COGNIVIUM_STATUS_INVALID_BUFFER,
                   "copied buffer double free", &copied);
    close_database(handle);

    handle = open_database(argv[1]);
    static const char read_request[] =
        "{\"tenant\":\"tenant-c\",\"request\":{\"id\":\"c-resource\"}}";
    require_status(cognivium_v1_execute_json(
                       handle, COGNIVIUM_OPERATION_GET_RESOURCE,
                       (const uint8_t *)read_request, strlen(read_request), &output),
                   COGNIVIUM_STATUS_OK, "resource reopen read", &output);
    if (!contains(&output, "urn:c-sdk")) {
        (void)fputs("durable resource was not visible after reopen\n", stderr);
        print_buffer(&output);
        return 1;
    }
    require_status(cognivium_v1_buffer_free(&output), COGNIVIUM_STATUS_OK,
                   "read buffer free", &output);
    close_database(handle);
    return 0;
}
