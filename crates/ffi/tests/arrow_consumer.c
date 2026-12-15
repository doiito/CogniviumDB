#include "cogniviumdb.h"

#include <stdint.h>
#include <string.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Built both as C11 and C++17; the Rust fixture supplies a real governed stream. */
int cognivium_test_consume_arrow(struct ArrowArrayStream *stream) {
    struct ArrowSchema schema = {0};
    if (stream == NULL || stream->get_schema == NULL
        || stream->get_schema(stream, &schema) != 0) return 1;
    if (schema.release == NULL || schema.n_children != 1
        || strcmp(schema.format, "+s") != 0
        || strcmp(schema.children[0]->format, "u") != 0) return 2;

    struct ArrowArray array = {0};
    if (stream->get_next(stream, &array) != 0 || array.release == NULL) return 3;
    if (array.length != 1 || array.n_children != 1) return 4;

    /* The array's buffers must survive an independently released stream. */
    stream->release(stream);
    if (stream->release != NULL) return 5;
    struct ArrowArray *ids = array.children[0];
    if (ids == NULL || ids->length != 1 || ids->n_buffers != 3) return 6;
    const int32_t *offsets = (const int32_t *)ids->buffers[1];
    const char *values = (const char *)ids->buffers[2];
    if (offsets == NULL || values == NULL || offsets[0] != 0
        || offsets[1] != 14 || memcmp(values, "arrow-resource", 14) != 0) return 7;

    array.release(&array);
    schema.release(&schema);
    if (array.release != NULL || schema.release != NULL) return 8;
    return 0;
}

#ifdef __cplusplus
}
#endif
