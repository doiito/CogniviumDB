#include "cogniviumdb.h"

#include <cstdint>
#include <type_traits>

static_assert(std::is_standard_layout<CogniviumBuffer>::value,
              "CogniviumBuffer must have standard layout");
static_assert(sizeof(CogniviumHandle) == sizeof(std::uint64_t),
              "CogniviumHandle must remain 64-bit");
static_assert(COGNIVIUM_ABI_V1_VERSION == 65537u, "ABI version encoding changed");

int main() {
    CogniviumBuffer buffer = COGNIVIUM_BUFFER_INIT;
    return buffer.data == nullptr && buffer.len == 0u && buffer.allocation_id == 0u ? 0 : 1;
}
