import importlib.util
import json
import shutil
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "lib" / "akvs"))
import end


def snapshot(folder):
    return {p.relative_to(folder): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


class ReportTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.report = root / "dyn"
        self.output = root / "copy"
        self.data = self.report / "data"
        self.data.mkdir(parents=True)
        (self.report / "index.html").write_bytes(b"<html></html>")
        self.dictionary = root / "words.txt"
        self.dictionary.write_text("execute\nDB_*\n", encoding="utf-8-sig")
        self.write("fo.js", 'akvs_fo=[{"1:0":{"f":"1","l":"0","n":"__scriptfile__1"},'
                   '"1:1":{"f":"1","l":"2","n":"run"},"1:2":{"f":"1","l":"4","n":"unused"}}]')
        self.write("fo_dyn.js", 'akvs_fo_dyn = {"1:0":1,"1:1":1};')
        self.write("fo_rel_dyn.js", 'akvs_fo_rel_dyn = {"1:0":{"1:1":"SD"}};')
        self.write("fo_rel.js", 'akvs_fo_rel = {"1:0":["1:1"]};\nakvs_fo_undefined_rel = {};')
        self.write("fo_redundant.js", 'akvs_fo_redundant = ["1:2"];')

    def write(self, name, text):
        (self.data / name).write_text(text, encoding="utf-8")

    def metadata(self, count):
        metrics = dict(fo_count=3, fo_without_def_count=count, fo_redundant_count=1,
                       dyn_fo_count=2, dyn_fo_rel_count=1, dyn_fo_rel_count_confirmed=1,
                       fo_rel_count=1)
        self.write("metrics.js", "akvs_metrics={};\n" + "".join(
            f"akvs_metrics['{key}'] = {value};\n" for key, value in metrics.items()))
        self.write("fo_withoutdef.js", "akvs_fo_without_def = [];\n"
                   "akvs_fo_without_def_calls = [];\n"
                   "akvs_fo_without_def_items_in_chunk = 500;\n"
                   f"akvs_fo_without_def_part_count = {int(count > 0)};\n"
                   f"akvs_fo_without_def_count = {count};\n")

    def with_names(self):
        names = ["db_query", "Execute", "preExecute", "dbXquery"]
        self.metadata(len(names))
        (self.data / "fo_without_def").mkdir()
        counts = dict.fromkeys(names, 1)
        calls = {name: [{"qid": "1:1", "l": i, "f": {"id": 1}}]
                 for i, name in enumerate(names, 5)}
        self.write("fo_without_def/0.js", f"akvs_fo_without_def[0] = {json.dumps(counts)};")
        self.write("fo_without_def/calls_0.js",
                   f"akvs_fo_without_def_calls[0] = {json.dumps(calls)};")
        self.write("metrics.json", '{"foCount":3,"foWithoutDefCount":4,"fo_redundant_count":1}')

    def process(self, **kwargs):
        return end.process(self.report, self.output, dictionary=self.dictionary, **kwargs)

    def assert_copy(self, before, *extra):
        self.assertEqual(snapshot(self.report), before)
        files = snapshot(self.output)
        for name in ("end.stats.json", *extra):
            json.loads(files.pop(Path(name)).decode("utf-8-sig"))
        self.assertEqual(files, before)

    def test_exact_and_wildcard_ignore_case_and_preserve_original_names(self):
        self.with_names()
        before = snapshot(self.report)
        stats = self.process()
        self.assertEqual(stats["known_external"], ["Execute", "db_query"])
        self.assertEqual(json.loads((self.output / "end.stats.json").read_text(
            encoding="utf-8-sig")), stats)
        self.assert_copy(before)

    def test_zero_count_needs_neither_chunks_nor_metrics_json(self):
        self.metadata(0)
        self.assertEqual(self.process()["known_external"], [])

    def test_repeated_assignment_is_rejected_even_after_valid_tail(self):
        self.with_names()
        with (self.data / "fo_rel.js").open("a", encoding="utf-8") as file:
            file.write("\nakvs_fo_rel = {};")
        with self.assertRaises(ValueError):
            self.process()
        self.assertFalse(self.output.exists())

    def test_inconsistent_count_leaves_no_copy(self):
        self.with_names()
        self.metadata(5)
        with self.assertRaises(ValueError):
            self.process()
        self.assertFalse(self.output.exists())

    def test_existing_directory_is_preserved(self):
        self.with_names()
        self.output.mkdir()
        (self.output / "existing").write_bytes(b"keep")
        with self.assertRaises((ValueError, FileExistsError)):
            self.process()
        self.assertEqual(snapshot(self.output), {Path("existing"): b"keep"})

    def test_file_trace_rejects_simulation(self):
        self.with_names()
        with self.assertRaises(ValueError):
            self.process(trace_type="file", simulate_percent=100)
        self.assertFalse(self.output.exists())

    def test_generated_simulation_is_separate_from_report(self):
        self.with_names()
        before = snapshot(self.report)
        self.process(trace_type="generated", simulate_percent=100, seed=7)
        self.assert_copy(before, "end.simulation.json")
        model = json.loads((self.output / end.MODEL).read_text(encoding="utf-8"))
        self.assertEqual(model["added_pairs"], [["1:0", "1:2"]])
        self.assertEqual(model["remaining_redundant"], [])

    def test_bad_json_is_identified_before_copy(self):
        self.with_names()
        self.write("metrics.json", "{")
        with self.assertRaisesRegex(ValueError, "metrics.json"):
            self.process()
        self.assertFalse(self.output.exists())

    def test_multiple_chunks_and_missing_pair(self):
        self.metadata(11)
        path = self.data / "fo_withoutdef.js"
        path.write_text(path.read_text(encoding="utf-8").replace("part_count = 1;", "part_count = 11;")
                        .replace("chunk = 500;", "chunk = 1;"), encoding="utf-8")
        folder = self.data / "fo_without_def"
        folder.mkdir()
        for i in range(11):
            self.write(f"fo_without_def/{i}.js", f'akvs_fo_without_def[{i}] = {{"f{i}":0}};')
            self.write(f"fo_without_def/calls_{i}.js",
                       f'akvs_fo_without_def_calls[{i}] = {{"f{i}":[]}};')
        self.assertEqual(len(self.process()["unclassified"]), 11)
        (folder / "calls_10.js").unlink()
        with self.assertRaisesRegex(OSError, "calls_10.js"):
            end.process(self.report, self.output.parent / "other", dictionary=self.dictionary)

    def test_pipeline_publishes_only_after_successful_check(self):
        self.with_names()
        root = self.report.parent
        script = Path(__file__).resolve().parents[2] / "scripts" / "akvs-analyze.py"
        spec = importlib.util.spec_from_file_location("akvs_analyze", script)
        pipeline = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(pipeline)
        src = root / "unpacked/P/src"
        src.mkdir(parents=True)
        (src / "a.py").write_text("pass", encoding="utf-8")
        trace = root / "trace.log"
        trace.write_text("test", encoding="utf-8")
        cfg = dict(server="local", port=0, login="", password="", timeout=1, level=2,
                   java="java", jar="jar", trace_file=str(trace))

        def fake_command(cmd, cwd, log, step):
            if step == "analyze static":
                (Path(cmd[cmd.index("-o") + 1]) / "reports/data").mkdir(parents=True)
            elif step == "analyze dynamic":
                shutil.copytree(self.report, Path(cmd[cmd.index("-o") + 1]) / "P-report")
            elif step == "akvs-trace.py":
                Path(cmd[cmd.index("--out") + 1]).write_bytes(b"synthetic")
                Path(cmd[cmd.index("--stats-json") + 1]).write_text(
                    '{"config":{"seed":73},"stats":{"functions_covered":2}}', encoding="utf-8")
            else:
                self.assertEqual(step, "akvs-trace.py --validate")
            return True

        with patch.multiple(pipeline, UNPACKED_DIR=str(root / "unpacked"),
                            WORK_ROOT=str(root / "work"), RESULTS_DIR=str(root / "results"),
                            SUMMARY_DIR=str(root / "summary"), ProjectLogger=Mock(),
                            run_cmd=fake_command, akvs_purge_slot=Mock(),
                            akvs_delete_project=Mock(return_value=True), akvs_download_server_log=Mock()):
            self.assertEqual(pipeline.process_project("P", cfg, False, []), "success")
            published = snapshot(root / "results/P/akvs")
            self.assertIn(Path(end.STATS), published)
            self.assertEqual(published, snapshot(root / "summary/P"))
            self.assertEqual(snapshot(root / "results/P/akvs.original"), snapshot(self.report))
            cfg.update(trace_file=None, gen=pipeline.GenConfig(), simulate_percent=99)
            self.assertEqual(pipeline.process_project("P", cfg, False, []), "success")
            published = snapshot(root / "results/P/akvs")
            self.assertEqual(json.loads(published[Path(end.MODEL)])["seed"], 73)
            manifest = end.read_json(root / "results/P/akvs.run.json")
            self.assertEqual(manifest["postprocess"]["simulation"], end.MODEL)
            self.write("fo_rel.js", "invalid")
            self.assertEqual(pipeline.process_project("P", cfg, False, []), "failed")
            self.assertEqual(pipeline.akvs_download_server_log.call_args.args[2], "end")
            self.assertEqual(published, snapshot(root / "results/P/akvs"))
            self.assertEqual(published, snapshot(root / "summary/P"))


if __name__ == "__main__":
    unittest.main()
