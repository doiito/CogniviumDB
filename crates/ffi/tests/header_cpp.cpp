#include "cogniviumdb.h"

#include <cstdint>
#include <type_traits>

static_assert(std::is_standard_layout<CogniviumBuffer>::value,
              "CogniviumBuffer must have standard layout");
static_assert(sizeof(CogniviumHandle) == sizeof(std::uint64_t),
              "CogniviumHandle must remain 64-bit");
static_assert(COGNIVIUM_ABI_V1_VERSION == 65545u, "ABI version encoding changed");
static_assert(COGNIVIUM_OPERATION_GET_MEMORY_CONSOLIDATION == 25,
              "existing operation constants changed");
static_assert(COGNIVIUM_OPERATION_ADJUDICATE_MEMORY_FEEDBACK == 26,
              "adjudication operation is not tail-appended");
static_assert(COGNIVIUM_OPERATION_SEARCH_MEMORY_FEEDBACK_ADJUDICATIONS == 28,
              "adjudication operations are not contiguous");
static_assert(std::is_standard_layout<ArrowArrayStream>::value,
              "ArrowArrayStream must have standard layout");

int main() {
    CogniviumBuffer buffer = COGNIVIUM_BUFFER_INIT;
    ArrowArrayStream stream = COGNIVIUM_ARROW_STREAM_INIT;
    return buffer.data == nullptr && buffer.len == 0u && buffer.allocation_id == 0u
               && stream.release == nullptr ? 0 : 1;
}
