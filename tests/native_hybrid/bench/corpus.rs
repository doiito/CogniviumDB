//! The corpus is independent of query mode, selected split, and scores.
use std::collections::BTreeSet;

pub(super) const MINI: usize = 256;

struct Case {
    category: &'static str,
    query: &'static str,
    answer: &'static str,
    negative: &'static str,
}

// Alternating development and held-out cases. Never generate document vectors
// from query text, relevance, or expected rank.
// Fictional public examples preserve query categories and near-match cases.
const CASES: &[Case] = &[
    Case {
        category: "person",
        query: "样例员甲负责哪项巡检",
        answer: "样例员甲负责管网巡检。",
        negative: "样例员乙负责设备保养。",
    },
    Case {
        category: "person",
        query: "演示员丙的实验方向",
        answer: "演示员丙研究电阻测量。",
        negative: "演示员丁研究温度标定。",
    },
    Case {
        category: "case",
        query: "（2101）燚0000民初101号",
        answer: "（2101）燚0000民初101号示例文书已归档。",
        negative: "（2101）燚0000民初1010号示例文书已归档。",
    },
    Case {
        category: "case",
        query: "（2102）淼0000执231号",
        answer: "（2102）淼0000执231号示例通知已完成。",
        negative: "（2102）淼0000执213号示例通知已完成。",
    },
    Case {
        category: "entity",
        query: "示例甲材料试验站",
        answer: "示例甲材料试验站今天开放。",
        negative: "示例乙材料试验站今天闭馆。",
    },
    Case {
        category: "entity",
        query: "演示甲设备服务点地址",
        answer: "演示甲设备服务点地址为样例路一号。",
        negative: "演示乙设备服务点地址为样例路二号。",
    },
    Case {
        category: "term",
        query: "滚动轴承径向间隙测量",
        answer: "滚动轴承径向间隙使用量表测量。",
        negative: "齿轮传动误差使用编码器测量。",
    },
    Case {
        category: "term",
        query: "锂离子电池温度监测",
        answer: "锂离子电池温度监测采用温度探头。",
        negative: "电动机振动监测使用加速度仪。",
    },
    Case {
        category: "paraphrase",
        query: "图书借阅到期如何续期",
        answer: "阅读材料可以在归还日期前延长借阅期限。",
        negative: "样例读者归还书籍后注销借阅记录。",
    },
    Case {
        category: "paraphrase",
        query: "预约提前取消能否退回费用",
        answer: "用户可以按规则取消预订并退还预付款。",
        negative: "预订结束后应领取入场凭证。",
    },
    Case {
        category: "traditional",
        query: "電腦設備異常通報",
        answer: "电脑设备异常报告已提交。",
        negative: "供电线路异常报告已发送。",
    },
    Case {
        category: "traditional",
        query: "實驗室預約儀器",
        answer: "实验室可预约测量仪器。",
        negative: "会议室可预约投影设备。",
    },
    Case {
        category: "identity",
        query: "样例编号 ＡＢ－１２３４",
        answer: "样例编号 AB-1234 已审核。",
        negative: "样例编号 AB-12340 已审核。",
    },
    Case {
        category: "identity",
        query: "演示单 ＣＤ－２３４５",
        answer: "演示单 CD-2345 已复核。",
        negative: "演示单 CD-2435 已复核。",
    },
    Case {
        category: "mixed",
        query: "Linux SSD 数据页对齐",
        answer: "Linux 上 SSD 数据页对齐说明。",
        negative: "Linux CPU 线程调度说明。",
    },
    Case {
        category: "mixed",
        query: "Rust Arrow 字符串列",
        answer: "Rust 读取 Arrow UTF-8 字符串列。",
        negative: "Rust 字符串排序演示。",
    },
    Case {
        category: "repeat",
        query: "样例查询",
        answer: "样例查询",
        negative: "样例更新",
    },
    Case {
        category: "repeat",
        query: "演示巡检",
        answer: "演示巡检",
        negative: "演示报修",
    },
    Case {
        category: "long",
        query: "金属垫片的检测周期",
        answer: "金属垫片的检测周期为三个月。",
        negative: "玻璃样品的检测周期为一个月。",
    },
    Case {
        category: "long",
        query: "样例测量站探头更换日期",
        answer: "样例测量站探头更换日期为八月上旬。",
        negative: "示例观测站仪器验收日期为九月。",
    },
];

#[derive(serde::Serialize, Debug)]
pub(super) struct Probe {
    pub category: &'static str,
    pub text: &'static str,
    pub relevant: Vec<usize>,
}

fn copies(c: &Case) -> usize {
    if c.category == "repeat" { 2 } else { 1 }
}

pub(super) fn probes(holdout: bool) -> Vec<Probe> {
    CASES
        .iter()
        .enumerate()
        .filter(|(i, _)| i % 2 == usize::from(holdout))
        .map(|(i, c)| Probe {
            category: c.category,
            text: c.query,
            relevant: (i * 3..i * 3 + copies(c)).collect(),
        })
        .collect()
}

pub(super) fn document(i: usize) -> String {
    if let Some(c) = CASES.get(i / 3) {
        let part = i % 3;
        if part < copies(c) || part == 2 {
            let text = if part == 2 { c.negative } else { c.answer };
            return if c.category == "long" {
                format!(
                    "{}{}",
                    "本次设备巡查记录经现场复核并存入档案。".repeat(80),
                    text
                )
            } else {
                text.to_owned()
            };
        }
    }
    let topics = [
        "城市绿化",
        "合同履约",
        "物流中转",
        "档案保管",
        "水电巡检",
        "线路验收",
        "仓库盘点",
        "设备维护",
        "采购合同",
        "开庭公告",
        "电池报废",
        "试验设计",
        "房屋租赁",
        "零件维修",
        "应用服务",
        "授权管理",
    ];
    let activities = [
        "补交材料",
        "结束归档",
        "到期复核",
        "入库登记",
        "异常排查",
        "复查任务",
        "变更通知",
        "需求分析",
    ];
    let mut u = (i as u64).wrapping_mul(0x9e3779b97f4a7c15);
    u ^= u >> 29;
    format!(
        "{} {} 编号 REF-{i:08}，{}组在{}月完成第{}次记录。",
        topics[u as usize % topics.len()],
        activities[(u >> 16) as usize % activities.len()],
        u % 317,
        (u >> 7) % 12 + 1,
        i % 99 + 1
    )
}

pub(super) fn validate(probes: &[Probe], rows: usize) {
    assert!(!probes.is_empty());
    let mut seen = BTreeSet::new();
    for p in probes {
        assert!(seen.insert(p.text));
        assert!(!p.relevant.is_empty() && p.relevant.iter().all(|id| *id < rows));
        assert!(p.relevant.windows(2).all(|w| w[0] < w[1]));
    }
}

#[test]
fn development_and_holdout_have_disjoint_questions_and_targets() {
    let a = probes(false);
    let b = probes(true);
    validate(&a, MINI);
    validate(&b, MINI);
    assert_eq!(a.len(), 10);
    assert_eq!(b.len(), 10);
    for x in &a {
        assert!(b.iter().any(|y| y.category == x.category));
        for y in &b {
            assert_ne!(x.text, y.text);
            for n in &x.relevant {
                assert!(!y.relevant.contains(n));
                assert_ne!(document(*n), document(y.relevant[0]));
            }
        }
    }
    for x in a.iter().chain(&b) {
        assert_ne!(document(x.relevant[0]), document(x.relevant[0] + 2));
        if x.category == "repeat" {
            assert_eq!(document(x.relevant[0]), document(x.relevant[1]));
        }
    }
}
