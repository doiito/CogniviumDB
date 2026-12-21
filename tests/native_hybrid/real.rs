//! Explicit offline validation on 16 fictional Chinese query pairs.
//! No external assets required by the ordinary native contract tests.
use super::*;
use cognivium_common::Digest;
use cogniviumdb::{BgeM3Batch, BgeM3Precision, BgeM3Row, BgeM3Tokenizer};
use ort::{
    session::{RunOptions, Session, builder::GraphOptimizationLevel},
    value::TensorRef,
};
use std::{
    fs,
    io::Read,
    path::{Path, PathBuf},
};

const PAIRS: [(&str, &str); 16] = [
    (
        "查询案号（2101）燚0000民初101号",
        "（2101）燚0000民初101号的示例通知已送达。",
    ),
    (
        "（2101）燚0000民初110号的日期",
        "（2101）燚0000民初110号的示例通知已送达。",
    ),
    (
        "DEMO-2101-0012 何时到期",
        "编号 DEMO-2101-0012 的示例协议有效期至四月。",
    ),
    (
        "协议 DEMO-2101-0021 截止日期",
        "编号 DEMO-2101-0021 的示例协议有效期至五月。",
    ),
    ("示例甲资料服务站登记", "示例甲资料服务站的登记流程完成。"),
    ("示例乙资料服务站登记", "示例乙资料服务站的登记流程完成。"),
    ("網路設備維修費用", "网络设备修理开支按规定报销。"),
    ("电器保险费用怎么报销", "电器投保开支报销需要相关凭证。"),
    (
        "试验人员工资迟发如何处理",
        "试验人员未按期收到劳动报酬可申请处理。",
    ),
    ("怎样撤销已提交的预约订单", "未开始的预约可以取消下单。"),
    ("预约取消怎么退钱", "预约结束前取消可申请退款。"),
    (
        "存储空间快满怎么解决",
        "磁盘容量告急时可以按规定清理临时文件。",
    ),
    (
        "全文索引更新失败怎样处理",
        "文本搜索重新建立词项索引时发生错误。",
    ),
    ("多语言稀疏向量查找", "使用稀疏嵌入查找多语言文档。"),
    ("示例金额２００元", "演示记录中规定金额200元。"),
    ("示例金额20元", "演示记录中规定金额20元。"),
];
const GRAPH: &str = "138d09ae2920b7e8731f01cba6b5ad996fd64bdfe34971e2d22ecbcf322e25b1";
const WEIGHTS: &str = "cfa52ffdb65db76612d6c3ad92130221822f613004113e8c0af18c5eab81a81d";
const TOKENIZER: &str = "6710678b12670bc442b99edc952c4d996ae309a7020c1fa0096dd245c2faf790";
fn verify(path: &Path, pin: &str) {
    use sha2::{Digest as _, Sha256};
    use std::fmt::Write;
    assert!(path.symlink_metadata().unwrap().is_file());
    let mut file = fs::File::open(path).unwrap();
    let mut buf = vec![0; 256 * 1024];
    let mut digest = Sha256::new();
    loop {
        let n = file.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        digest.update(&buf[..n]);
    }
    let mut hex = String::new();
    for b in digest.finalize() {
        write!(&mut hex, "{b:02x}").unwrap();
    }
    assert_eq!(hex, pin);
}
pub(super) fn encode(
    tokenizer: &BgeM3Tokenizer,
    session: &mut Session,
    texts: &[&str],
) -> Vec<BgeM3Row> {
    let mut rows = vec![];
    for chunk in texts.chunks(4) {
        let mut budget = CandidateBudget::new(100_000, 0, Deadline::after(Duration::from_secs(60)));
        let batch = tokenizer.prepare(chunk, &mut budget).unwrap();
        let ids = TensorRef::from_array_view((batch.shape(), batch.input_ids())).unwrap();
        let mask = TensorRef::from_array_view((batch.shape(), batch.attention_mask())).unwrap();
        let options = RunOptions::new()
            .unwrap()
            .with_outputs(BgeM3Batch::outputs());
        let outputs = session
            .run_with_options(
                ort::inputs!["input_ids"=>ids,"attention_mask"=>mask],
                &options,
            )
            .unwrap();
        assert_eq!(outputs.len(), 2);
        assert!(outputs.get("colbert_vecs").is_none());
        rows.extend(batch.decode(&outputs, &mut budget).unwrap());
    }
    rows
}
fn aliases() -> Vec<Vec<String>> {
    [
        ["網路", "网络"],
        ["維修", "修理"],
        ["費用", "开支"],
        ["设备", "器材"],
        ["保险", "投保"],
        ["工资", "劳动报酬"],
        ["拖欠", "未按期支付"],
        ["撤销", "取消"],
        ["订单", "下单"],
        ["退钱", "退款"],
        ["存储空间", "磁盘容量"],
        ["快满", "告急"],
    ]
    .into_iter()
    .map(|pair| pair.map(String::from).to_vec())
    .collect()
}

pub(super) fn load_encoder() -> (BgeM3, BgeM3Tokenizer, Session) {
    let assets = PathBuf::from(std::env::var_os("COGNIVIUM_BGE_M3").unwrap());
    let library = PathBuf::from(std::env::var_os("COGNIVIUM_BGE_ORT").unwrap());
    verify(
        &library,
        "245a6f8c38127551057a1cd1ffd59f0a186a227ade4f3492dea2494eb565542e",
    );
    verify(&assets.join("bge-m3.onnx"), GRAPH);
    verify(&assets.join("model.onnx.data"), WEIGHTS);
    verify(&assets.join("tokenizer.json"), TOKENIZER);
    let model = BgeM3::from_sha256(GRAPH, WEIGHTS, TOKENIZER, 8192).unwrap();
    let tokenizer = BgeM3Tokenizer::from_verified_bytes(
        model.clone(),
        &fs::read(assets.join("tokenizer.json")).unwrap(),
    )
    .unwrap();
    let digest = Digest::blake3(&fs::read(&library).unwrap());
    cognivium_learned_sparse_fastembed::initialize_onnx_runtime(
        &library,
        &digest,
        64 * 1024 * 1024,
        &mut CandidateBudget::new(1, 64 * 1024 * 1024, deadline()),
    )
    .unwrap();
    let session = Session::builder()
        .unwrap()
        .with_intra_threads(1)
        .unwrap()
        .with_inter_threads(1)
        .unwrap()
        .with_config_entry("session.disable_prepacking", "1")
        .unwrap()
        .with_optimization_level(GraphOptimizationLevel::Disable)
        .unwrap()
        .commit_from_file(assets.join("bge-m3.onnx"))
        .unwrap();
    (model, tokenizer, session)
}

#[test]
#[ignore = "requires pinned offline BGE-M3 files and Linux x86_64 ORT 1.30.0"]
fn pinned_chinese_three_channel_retrieval() {
    let (model, tokenizer, mut session) = load_encoder();
    let docs = encode(&tokenizer, &mut session, &PAIRS.map(|p| p.1));
    let queries = encode(&tokenizer, &mut session, &PAIRS.map(|p| p.0));
    drop(session);
    for precision in [BgeM3Precision::F32, BgeM3Precision::F16] {
        let docs = round_trip(&model, &docs, &PAIRS.map(|p| p.1), precision, "docs");
        let queries = round_trip(&model, &queries, &PAIRS.map(|p| p.0), precision, "queries");
        let baseline = check_rankings(&model, &docs, &queries, false);
        if precision == BgeM3Precision::F32 {
            let packed = check_rankings(&model, &docs, &queries, true);
            assert_eq!(packed, baseline);
        }
    }
}

fn round_trip(
    model: &BgeM3,
    rows: &[BgeM3Row],
    texts: &[&str],
    precision: BgeM3Precision,
    kind: &str,
) -> Vec<BgeM3Row> {
    assert_eq!(rows.len(), texts.len());
    let mut bytes = 0;
    let mut original = 0;
    let mut max_dense = 0f32;
    let mut max_sparse = 0f32;
    let mut entries = 0;
    let mut output = Vec::new();
    for (row, text) in rows.iter().zip(texts) {
        let terms = &row.sparse.as_embedding().entries;
        entries += terms.len();
        let mut budget = CandidateBudget::new(2 * (row.dense.len() + terms.len()), 0, deadline());
        let blob = model
            .encode_pair(text, &row.dense, &row.sparse, precision, &mut budget)
            .unwrap();
        bytes += blob.len();
        original += serde_json::to_vec(&row.dense).unwrap().len() + 136 + 16 * terms.len();
        let (dense, sparse) = model
            .decode_pair(text, &blob, precision, &mut budget)
            .unwrap();
        assert_eq!(budget.remaining_candidates(), 0);
        assert_eq!(dense.len(), row.dense.len());
        assert_eq!(sparse.as_embedding().entries.len(), terms.len());
        if precision == BgeM3Precision::F32 {
            assert_eq!(sparse.dense_blake3(), row.sparse.dense_blake3());
            assert_eq!(sparse.as_embedding(), row.sparse.as_embedding());
        }
        for (v, w) in dense.iter().zip(&row.dense) {
            max_dense = max_dense.max((v - w).abs());
        }
        for (v, w) in sparse.as_embedding().entries.iter().zip(terms) {
            assert_eq!(v.term_id, w.term_id);
            max_sparse = max_sparse.max((v.weight - w.weight).abs());
        }
        output.push(BgeM3Row { dense, sparse });
    }
    println!(
        "BGE_PAIR {kind} {precision:?} rows={} entries={entries} encoded={bytes} original={original} dense_err={max_dense} sparse_err={max_sparse}",
        rows.len()
    );
    assert!(bytes < original);
    if precision == BgeM3Precision::F32 {
        assert_eq!((max_dense, max_sparse), (0., 0.));
    } else {
        assert!(max_dense < 0.001 && max_sparse < 0.01);
    }
    output
}

fn check_rankings(
    model: &BgeM3,
    docs: &[BgeM3Row],
    queries: &[BgeM3Row],
    binary: bool,
) -> [Vec<usize>; 6] {
    let dir = tempfile::tempdir().unwrap();
    let runtime = cogniviumdb::DatabaseRuntime::default();
    let runtime = if binary {
        runtime.with_binary_bge_m3_projections()
    } else {
        runtime
    };
    let db = Arc::new(Database::open_with_runtime(config(&dir, model), runtime).unwrap());
    let mut ids = vec![];
    for (i, doc) in docs.iter().enumerate() {
        assert_eq!(
            doc.sparse.source_blake3(),
            blake3::hash(PAIRS[i].1.as_bytes()).as_bytes()
        );
        let mut value = input(&format!("doc-{i}"), PAIRS[i].1, Vec::new());
        value
            .attach_bge_m3_pair(
                model,
                BgeM3Row {
                    dense: doc.dense.clone(),
                    sparse: doc.sparse.clone(),
                },
            )
            .unwrap();
        ids.push(
            db.ingest("tenant-a", &format!("doc-{i}"), value)
                .unwrap()
                .claim_ids[0]
                .clone(),
        );
    }
    let report = db.checkpoint().unwrap();
    println!(
        "BGE_STORAGE packed={binary} recovery_pack={}",
        report.recovery_pack_bytes
    );
    drop(db);
    let db = Arc::new(Database::open(config(&dir, model)).unwrap());
    #[cfg(target_os = "linux")]
    println!(
        "BGE_FILES packed={binary} base={} total={}",
        crate::bench::directory_bytes(&dir.path().join("base")),
        crate::bench::directory_bytes(dir.path())
    );
    let versions = publish(&db, model, 1024);
    let lease = db.frozen_hybrid_claims("tenant-a", versions).unwrap();
    let mut ranks = [const { Vec::new() }; 6];
    let mut micros = [const { Vec::new() }; 6];
    let mut work = [0usize; 6];
    let mut io = [0u64; 6];
    for (i, row) in queries.iter().enumerate() {
        let mut q = query();
        q.sparse = Some(HybridChannel {
            input: row.sparse.as_embedding().clone(),
            weight: 1.,
            limit: 16,
        });
        q.vector = Some(HybridChannel {
            input: row.dense.clone(),
            weight: 1.,
            limit: 16,
        });
        q.fulltext = Some(HybridChannel {
            input: HybridText::Chinese {
                text: PAIRS[i].0.into(),
                aliases: vec![],
            },
            weight: 1.,
            limit: 16,
        });
        q.limit = 16;
        for mode in 0..6 {
            let mut r = q.clone();
            match mode {
                0 => {
                    r.fulltext = None;
                    r.sparse = None;
                }
                1 => {
                    r.fulltext = None;
                    r.vector = None;
                }
                2 => {
                    r.sparse = None;
                }
                3 => {}
                _ => {
                    r.fulltext.as_mut().unwrap().input = HybridText::Chinese {
                        text: PAIRS[i].0.into(),
                        aliases: aliases(),
                    };
                    r.vector.as_mut().unwrap().weight = 2.;
                    // On a short page a large k rewards even very late
                    // incidental matches almost as much as a first place.
                    if mode == 5 {
                        r.rank_constant = 1;
                    }
                }
            }
            let page = lease.search(&r).unwrap();
            let rank = page
                .fused
                .iter()
                .position(|x| x.id.as_str() == ids[i])
                .map_or(0, |v| v + 1);
            ranks[mode].push(rank);
            micros[mode].push(page.elapsed_micros);
            work[mode] += r.max_index_work - page.remaining_index_work;
            io[mode] += r.max_index_io_bytes - page.remaining_index_io_bytes;
        }
    }
    for (i, name) in [
        "dense",
        "sparse",
        "bm25+dense",
        "three-equal",
        "three-zh-dense2",
        "three-zh-dense2-k1",
    ]
    .iter()
    .enumerate()
    {
        let rs = &ranks[i];
        let first = rs.iter().filter(|&&v| v == 1).count();
        let top5 = rs.iter().filter(|&&v| (1..=5).contains(&v)).count();
        let ndcg = rs
            .iter()
            .filter(|&&v| (1..=10).contains(&v))
            .map(|&v| 1. / ((v + 1) as f64).log2())
            .sum::<f64>()
            / rs.len() as f64;
        micros[i].sort_unstable();
        println!(
            "{name} ranks={rs:?} top1={first} top5={top5} nDCG10={ndcg:.5} p50_us={} max_us={} work={} io={}",
            micros[i][7], micros[i][15], work[i], io[i]
        );
    }
    assert!(ranks[0].iter().all(|v| *v == 1));
    assert_eq!(&ranks[1][..6], &[1; 6]);
    // Keep k=60 as a separate control, including its known order-cancellation miss.
    assert!(ranks[5].iter().all(|v| (1..=5).contains(v)));
    assert!(
        ranks[5].iter().filter(|&&v| v == 1).count()
            >= ranks[2].iter().filter(|&&v| v == 1).count()
    );
    ranks
}
