"""Deterministic paired statistics matching cognivium_testkit::benchmark."""

def distribution(samples):
    ordered = sorted(samples)
    def percentile(n):
        return ordered[(len(samples) * n + 99) // 100 - 1]
    return {"samples_ns": samples, "p50_ns": percentile(50), "p95_ns": percentile(95), "p99_ns": percentile(99)}


def interval(old, new):
    differences = [b / a - 1.0 for a, b in zip(old, new)]
    seed, draws, mask = 0x752EADE3AE79ABC1, [], 2**64 - 1
    for _ in range(2000):
        total = 0.0
        for _ in old:
            seed ^= (seed << 13) & mask
            seed ^= seed >> 7
            seed ^= (seed << 17) & mask
            total += differences[seed % len(old)]
        draws.append(total / len(old))
    draws.sort()
    return {"mean_relative_change": sum(differences) / len(old), "lower": draws[49], "upper": draws[1949], "replicates": 2000}
