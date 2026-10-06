//! Independent default-cadence acceptance ledger, not derived from the registry or planner.
//! See ADR-0373: 20 business commits/window, four TTL commits every second
//! window, eight ordinary slots, one source bootstrap, and coalesced refresh.
const HEADS: [u64; 65] = [
    20, 44, 64, 97, 117, 141, 161, 191, 211, 235, 255, 285, 305, 329, 349, 376, 396, 420, 440, 470,
    490, 514, 534, 564, 584, 608, 628, 658, 678, 702, 722, 752, 772, 796, 816, 846, 866, 890, 910,
    940, 960, 984, 1004, 1034, 1054, 1078, 1098, 1125, 1145, 1169, 1189, 1219, 1239, 1263, 1283,
    1313, 1333, 1357, 1377, 1407, 1427, 1451, 1471, 1501, 1521,
];

pub(super) fn default_head_after(windows: u64) -> u64 {
    assert!((1..=65).contains(&windows));
    HEADS[windows as usize - 1]
}

pub(super) fn default_generation_after(index: &str, windows: u64) -> u64 {
    assert!((1..=65).contains(&windows));
    if index == "claim-graph-analytics" {
        return 1 + windows / 4;
    }
    let first = match index {
        "claim-fulltext" => 4,
        "claim-vector" => 8,
        "claim-graph" => 12,
        "resource-current" => 20,
        "memory-fulltext" => 24,
        "memory-temporal" => 28,
        "claim-sparse" => 32,
        _ => panic!("unknown independent acceptance index"),
    };
    let rotations = if windows < first {
        0
    } else {
        1 + (windows - first) / 32
    };
    let bootstrap = u64::from(index == "claim-graph" && windows >= 4);
    1 + rotations + bootstrap
}
