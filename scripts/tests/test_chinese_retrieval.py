"""Counterexamples for the native benchmark verifier without models or I/O load."""

import importlib.util
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

spec = importlib.util.spec_from_file_location(
    "chinese_retrieval",
    Path(__file__).resolve().parents[1] / "bench-chinese-retrieval.py",
)
driver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(driver)


def experiment():
    plan = dict(
        layout="single",
        fulltext="builtin.bm25",
        labels="a" * 64,
        k=10,
        dimensions=64,
        rows=256,
        repeats=1,
        real_bge_m3=False,
        holdout=False,
        index_work=50,
        index_io_bytes=50,
    )
    stages = [
        ("ZH_PLAN", plan),
        ("ZH_LOAD", dict(rows=256, source="b" * 64, peak_rss_kib=99)),
        (
            "ZH_INDEX",
            dict(
                snapshot=256,
                provider_us={
                    "builtin.bm25": 2,
                    "builtin.ann": 3,
                    "builtin.sparse.paged": 4,
                },
            ),
        ),
        ("ZH_REOPEN", dict(snapshot=256)),
    ]
    for phase in driver.PHASES:
        for mode in driver.MODES:
            samples = [
                dict(
                    category=c,
                    quality=dict(
                        relevant=2 if c == "repeat" else 1,
                        ranks=[],
                        reciprocal=0,
                        recall=0,
                        ndcg=0,
                    ),
                    ordered_ids="c" * 64,
                    us=10,
                    work=1,
                    logical_bytes=5,
                    io=dict(read_bytes=0, write_bytes=0, rchar=3, wchar=0),
                )
                for c in driver.CATEGORIES
            ]
            summary = dict(
                n=10,
                recall=0,
                mrr=0,
                ndcg=0,
                top1=0,
                work=10,
                logical_bytes=50,
                read_bytes=0,
                write_bytes=0,
                rchar=30,
                wchar=0,
                max_us=10,
                p50_us=10,
                p95_us=10,
                p99_us=None,
                p999_us=None,
            )
            stages.append(
                (
                    "ZH_RESULT",
                    dict(
                        mode=mode,
                        phase=phase,
                        summary=summary,
                        peak_rss_kib=25,
                        samples=samples,
                    ),
                )
            )
    return stages


class Verify(unittest.TestCase):
    def parse(self, stages, passed=True, fulltext="memory"):
        args = SimpleNamespace(
            rows=256,
            repeats=1,
            split="dev",
            encoder="synthetic",
            layout="single",
            fulltext=fulltext,
        )
        with TemporaryDirectory() as d:
            log = Path(d) / "raw.log"
            with log.open("w") as f:
                for key, event in stages:
                    print(key, json.dumps(event), file=f)
                if passed:
                    print(
                        "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured;",
                        file=f,
                    )
            return driver.parse_result(log, args)

    def test_ann_comparison_rejects_missing_and_unexpected_stages(self):
        stages = experiment()
        with self.assertRaisesRegex(ValueError, "unexpected ANN pair"):
            self.parse(stages + [("ZH_ANN_PAIR", {})])
        stages[0][1]["compare_ann"] = True
        with self.assertRaisesRegex(ValueError, "unexpected ANN pair"):
            self.parse(stages)

    def test_ann_comparison_requires_only_the_vector_generation_to_change(self):
        old = dict(fulltext=1, vector=2, sparse=3)
        events = dict(ZH_INDEX=dict(generations=old), ZH_PLAN={})
        for new in (
            old,
            dict(old, vector=1),
            dict(old, vector=3, sparse=4),
            dict(old, vector=3, fulltext=5),
        ):
            pair = dict(
                algorithm="builtin.vector.graph.stratified",
                generations=new,
                rebuild_us=1,
                reopen_us=1,
                lease_us=1,
            )
            with self.assertRaisesRegex(ValueError, "generation change"):
                driver.check_ann_pair(pair, None, events, {})

    def test_fulltext_selection_must_match_plan_and_measured_providers(self):
        stages = experiment()
        with self.assertRaisesRegex(ValueError, "fulltext provider"):
            self.parse(stages, fulltext="paged")
        stages[0][1]["fulltext"] = "builtin.bm25.paged"
        with self.assertRaisesRegex(ValueError, "fulltext provider"):
            self.parse(stages, fulltext="paged")
        timings = stages[2][1]["provider_us"]
        timings["builtin.bm25.paged"] = timings.pop("builtin.bm25")
        self.parse(stages, fulltext="paged")
        timings["builtin.bm25.paged"] = 0
        with self.assertRaisesRegex(ValueError, "fulltext provider"):
            self.parse(stages, fulltext="paged")

    def test_partition_bounds_and_continuity(self):
        with self.assertRaisesRegex(ValueError, "100000"):
            driver.partition_width(1_000_000, "single")
        args = SimpleNamespace(rows=256, repeats=1, layout="sparse-partitions")
        events = {
            "ZH_PLAN": dict(
                layout=args.layout,
                measurement="sum_of_independent_requests",
                partitions=2,
                partition_rows=128,
            ),
            "ZH_INDEX": dict(snapshot=[1, 2], generations=[1, 1]),
        }
        shards = [
            dict(
                id=i,
                start=i * 128,
                end=(i + 1) * 128,
                snapshot=i + 1,
                reopen=i + 1,
                calls=30,
                generation=1,
            )
            for i in range(2)
        ]
        self.assertEqual(driver.check_partitions(events, shards, args), 2)
        for bad in [
            shards[:1],
            shards[::-1],
            [shards[0], dict(shards[1], start=127)],
            [shards[0], dict(shards[1], calls=29)],
            [shards[0], dict(shards[1], reopen=1)],
        ]:
            with self.assertRaises(ValueError):
                driver.check_partitions(events, bad, args)

    def test_complete(self):
        self.assertEqual(self.parse(experiment())["peak_rss_kib"], 99)
        self.assertEqual(
            self.parse(experiment())["results"]["first"]["hybrid"]["n"], 10
        )

    def test_omissions_and_duplicates(self):
        stages = experiment()
        for subset in [stages[1:], stages[:-1], stages + stages[-1:]]:
            with self.assertRaises(ValueError):
                self.parse(subset)
        with self.assertRaisesRegex(ValueError, "successful test"):
            self.parse(stages, passed=False)

    def test_misreported_metrics(self):
        for name, value in [
            ("n", 0),
            ("mrr", 1),
            ("top1", 1),
            ("p99_us", 10),
            ("logical_bytes", 0),
        ]:
            with self.subTest(name=name), self.assertRaises(ValueError):
                stages = experiment()
                stages[-1][1]["summary"][name] = value
                self.parse(stages)

    def test_probe_category_rank_and_digest(self):
        for name, value in [
            ("category", "case"),
            ("ordered_ids", "f" * 64),
            ("quality", dict(relevant=1, ranks=[2, 2], reciprocal=0, recall=0, ndcg=0)),
        ]:
            with self.subTest(name=name), self.assertRaises(ValueError):
                stages = experiment()
                stages[-1][1]["samples"][0][name] = value
                self.parse(stages)

    def test_wrong_corpus_or_snapshot(self):
        for index, key, value in [
            (0, "holdout", True),
            (0, "dimensions", 1024),
            (1, "rows", 128),
            (3, "snapshot", 257),
            (0, "index_work", 0),
        ]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                stages = experiment()
                stages[index][1][key] = value
                self.parse(stages)


class StudyCases(unittest.TestCase):
    def test_exact_reference_requires_complete_unique_rows_correct_overlap_and_labels(
        self,
    ):
        args = SimpleNamespace(rows=256, split="holdout")
        truth = []
        for category in driver.CATEGORIES:
            labels = driver.expected_rows(category, True)
            truth.append(
                dict(
                    category=category,
                    relevant=labels,
                    exact=list(range(120, 152)),
                    ann=list(range(125, 157)),
                    overlap10=5,
                    overlap32=27,
                    quality=dict(
                        ranks=[], relevant=len(labels), recall=0, reciprocal=0, ndcg=0
                    ),
                )
            )
        oracle = dict(rows=256, payload=100, truth=truth)
        dense = {row["category"]: row["ann"][:10] for row in truth}
        driver.check_oracle(oracle, args, dense)
        with self.assertRaisesRegex(ValueError, "truth"):
            driver.check_oracle(dict(oracle, truth=truth[:-1]), args, dense)
        for key, value in [
            ("exact", [1] * 32),
            ("exact", [256] + list(range(31))),
            ("overlap10", 7),
            ("overlap32", 30),
            ("relevant", [0]),
        ]:
            bad = [dict(truth[0], **{key: value}), *truth[1:]]
            with self.subTest(key=key), self.assertRaises(ValueError):
                driver.check_oracle(dict(oracle, truth=bad), args, dense)

    def test_controls_are_required_and_held_out_rows_are_disjoint(self):
        for category in driver.CATEGORIES:
            dev = set(driver.expected_rows(category, False))
            self.assertTrue(dev.isdisjoint(driver.expected_rows(category, True)))
        args = SimpleNamespace(layout="single", split="holdout")
        events = {"ZH_INDEX": {"snapshot": 5}, "ZH_PLAN": {"labels": "0" * 64}}
        study = dict(
            snapshot=5,
            calibration=dict(
                split="dev", peak_us=[4, 2, 2], target_us=6, labels="0" * 64
            ),
        )
        with self.assertRaisesRegex(ValueError, "calibration"):
            driver.check_study(study, args, events, {})
        study["calibration"]["labels"] = "a" * 64
        study["channels"] = [32, 32, 32]
        with self.assertRaisesRegex(ValueError, "route"):
            driver.check_study(study, args, events, {})
        study.update(channels=[0, 32, 32], variants={})
        with self.assertRaisesRegex(ValueError, "incomplete"):
            driver.check_study(study, args, events, {})

    def test_write_activity_cannot_hide_a_failed_worker_or_invalid_watermark(self):
        args = SimpleNamespace(rows=64, layout="single")
        counters = dict(durable=0, head=1, worker_errors=0)
        writes = [dict(end=64, batch_us=[9], activity=counters)]
        self.assertEqual(driver.check_writes(writes, [], args)["activity"], [counters])
        for bad in [dict(counters, worker_errors=1), dict(counters, durable=2)]:
            with self.assertRaisesRegex(ValueError, "storage activity"):
                driver.check_writes([dict(writes[0], activity=bad)], [], args)

    def test_batch_latency_accounting_needs_all_samples_and_slow_batch_events(self):
        args = SimpleNamespace(rows=256, layout="single")
        writes = [dict(end=256, batch_us=[9, 600000, 8, 11])]
        event = dict(offset=64, elapsed_us=600000, failed=False)
        result = driver.check_writes(writes, [event], args)
        self.assertEqual(result["p50_us"], 9)
        self.assertIsNone(result["p999_us"])
        for invalid in [
            [],
            [dict(event, offset=128)],
            [event, event],
            [dict(event, failed=True)],
        ]:
            with self.assertRaises(ValueError):
                driver.check_writes(writes, invalid, args)


if __name__ == "__main__":
    unittest.main()
