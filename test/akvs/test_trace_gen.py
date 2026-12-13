"""Тесты генератора трассы АК-ВС (lib/akvs/trace_gen.py, scripts/akvs-trace.py).

Тесты идут через интерфейс модуля: загрузка статики, генерация, валидация,
и через CLI как подпроцесс. Эталонные sha256 фиксируют побайтную трассу:
рефакторинг не должен менять трассу при том же seed и тех же данных.

Запуск из корня репозитория:
    python -m unittest discover -s test/akvs -v
"""

import dataclasses
import hashlib
import json
import os
import random
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
TRACE_CLI = os.path.join(ROOT, "scripts", "akvs-trace.py")
sys.path.insert(0, os.path.join(ROOT, "lib", "akvs"))
import trace_gen as tg  # noqa: E402


# -----------------------------------------------------------------------------
# Синтетическая статика
# -----------------------------------------------------------------------------
def make_static(n=300, seed=1, layers=8, back_edges=0.05, undefined=0.05,
                max_calls=4, max_branches=3):
    """Детерминированный граф вызовов: слои, обратные рёбра (рекурсия),
    вызовы неопределённых ФО, ветви. Возвращает (fn_ids, fo_rel, branch_map)."""
    r = random.Random(seed)
    fns = ["{}:{}".format(1 + i // 50, 10 + i * 10) for i in range(n)]
    layer = {f: i * layers // n for i, f in enumerate(fns)}
    by_layer = {}
    for f in fns:
        by_layer.setdefault(layer[f], []).append(f)
    rel = {}
    for f in fns:
        nxt = by_layer.get(layer[f] + 1, [])
        calls = r.sample(nxt, min(len(nxt), r.randint(0, max_calls))) if nxt else []
        if r.random() < back_edges:
            calls.append(r.choice(fns))
        if r.random() < undefined:
            calls.append("999:{}".format(r.randint(1, 50)))
        rel[f] = calls
    br = {}
    for f in fns:
        a, b = f.split(":")
        k = r.randint(0, max_branches)
        if k:
            br[f] = ["{}:{}".format(a, int(b) + j + 1) for j in range(k)]
    return fns, rel, br


def branch_ids(br):
    return {b for v in br.values() for b in v}


def gen(fns, rel, br, **kw):
    """Трасса в памяти: (lines, stats)."""
    kw.setdefault("seed", 42)
    return tg.generate_trace(tg.StaticData(fns, rel, br), tg.GenConfig(**kw))


def sha(lines):
    return hashlib.sha256(("\n".join(lines) + "\n").encode()).hexdigest()


def write_static_dir(d, fns, rel, br, fo_as_object=False):
    fo = {f: {} for f in fns} if fo_as_object else fns
    with open(os.path.join(d, "fo.js"), "w", encoding="utf-8") as f:
        f.write("akvs_fo = " + json.dumps(fo) + ";")
    with open(os.path.join(d, "fo_rel.js"), "w", encoding="utf-8") as f:
        f.write("akvs_fo_rel = " + json.dumps(rel) + ";")
    with open(os.path.join(d, "fo_branch_rel.js"), "w", encoding="utf-8") as f:
        f.write("akvs_fo_branch_rel = " + json.dumps(br) + ";")


def parse_spans(lines):
    """Разбор трассы в события с родителем: [(obj, kind, parent_obj, parent_kind,
    owner_fn)], где owner_fn — ближайшая открытая функция."""
    stack = []
    out = []
    for ln in lines:
        obj, kind, io = ln.rsplit(":", 2)[0], ln.split(":")[2], ln.split(":")[3]
        if io == "i":
            parent = stack[-1] if stack else (None, None)
            owner = next((o for o, k in reversed(stack) if k == "f"), None)
            out.append((obj, kind, parent[0], parent[1], owner))
            stack.append((obj, kind))
        else:
            stack.pop()
    return out


# -----------------------------------------------------------------------------
# Генератор
# -----------------------------------------------------------------------------
class GeneratorInvariants(unittest.TestCase):

    def setUp(self):
        self.fns, self.rel, self.br = make_static()

    def test_trace_validates_against_id_tables(self):
        lines, _ = gen(self.fns, self.rel, self.br)
        self.assertEqual(tg.validate_trace(lines, self.fns, branch_ids(self.br)), [])

    def test_same_seed_same_trace_other_seed_other_trace(self):
        a, _ = gen(self.fns, self.rel, self.br, seed=7)
        b, _ = gen(self.fns, self.rel, self.br, seed=7)
        c, _ = gen(self.fns, self.rel, self.br, seed=8)
        self.assertEqual(a, b)
        self.assertNotEqual(a, c)

    def test_coverage_hits_target_exactly(self):
        for cf, cb in ((0.5, 0.5), (0.95, 0.93), (1.0, 1.0)):
            with self.subTest(cf=cf, cb=cb):
                lines, st = gen(self.fns, self.rel, self.br,
                                coverage_functions=cf, coverage_branches=cb)
                self.assertEqual(st["functions_covered"], st["functions_target"])
                self.assertEqual(st["branches_covered"], st["branches_target"])

    def test_zero_coverage_overshoots_to_entry_points(self):
        # Точки входа покрываются всегда — цель 0 недостижима (перелёт).
        _, st = gen(self.fns, self.rel, self.br, coverage_functions=0.0)
        self.assertEqual(st["functions_target"], 0)
        self.assertGreaterEqual(st["functions_covered"], 1)

    def test_calls_follow_fo_rel_and_top_level_is_entry_points(self):
        lines, st = gen(self.fns, self.rel, self.br)
        called = {c for v in self.rel.values() for c in v}
        roots = {f for f in self.fns if f not in called}
        for obj, kind, pobj, pkind, owner in parse_spans(lines):
            if kind != "f":
                continue
            if owner is None:
                self.assertIn(obj, roots)
            else:
                self.assertIn(obj, self.rel.get(owner, ()), (owner, obj))

    def test_branch_only_inside_owner_span_and_not_inside_other_branch(self):
        lines, _ = gen(self.fns, self.rel, self.br)
        owner_of = {b: f for f, v in self.br.items() for b in v}
        for obj, kind, pobj, pkind, owner in parse_spans(lines):
            if kind == "b":
                self.assertEqual(pkind, "f")
                self.assertEqual(owner, owner_of[obj])

    def test_stats_match_trace(self):
        lines, st = gen(self.fns, self.rel, self.br)
        f_hit = {ln.split(":f:i")[0] for ln in lines if ln.endswith(":f:i")}
        b_hit = {ln.split(":b:i")[0] for ln in lines if ln.endswith(":b:i")}
        self.assertEqual(st["events"], len(lines))
        self.assertEqual(st["functions_covered"], len(f_hit))
        self.assertEqual(st["branches_covered"], len(b_hit))
        self.assertEqual(st["functions_total"], len(self.fns))
        self.assertGreater(st["undefined_calls"], 0)

    def test_target_events_and_budget(self):
        _, st = gen(self.fns, self.rel, self.br, target_events=50000, max_events=200000)
        self.assertGreaterEqual(st["events"], 50000)
        self.assertFalse(st["budget_hit"])
        _, st = gen(self.fns, self.rel, self.br, target_events=50000, max_events=1000)
        self.assertTrue(st["budget_hit"])

    def test_random_seed_is_recorded(self):
        cfg = tg.GenConfig(seed=None)
        _, st = tg.generate_trace(tg.StaticData(self.fns, self.rel, self.br), cfg)
        self.assertEqual(st["seed_source"], "random")
        self.assertTrue(1 <= st["seed"] < 2 ** 53)
        again, st2 = gen(self.fns, self.rel, self.br, seed=st["seed"])
        self.assertEqual(st2["seed_source"], "explicit")

    def test_edge_cases(self):
        cases = {
            "no_relations_no_branches": (self.fns[:20], {}, {}),
            "pure_cycle": (["1:1", "1:2", "1:3"],
                           {"1:1": ["1:2"], "1:2": ["1:3"], "1:3": ["1:1"]}, {}),
            "self_recursion": (["1:1", "1:2"], {"1:1": ["1:1", "1:2"]},
                               {"1:1": ["1:5"]}),
            "chain_200": (["1:{}".format(i) for i in range(1, 201)],
                          {"1:{}".format(i): ["1:{}".format(i + 1)] for i in range(1, 200)}, {}),
        }
        for name, (fns, rel, br) in cases.items():
            for cf in (0.0, 0.5, 1.0):
                with self.subTest(name=name, cf=cf):
                    lines, st = gen(fns, rel, br, coverage_functions=cf, max_depth=300)
                    self.assertEqual(tg.validate_trace(lines, fns, branch_ids(br)), [])
                    self.assertGreaterEqual(st["functions_covered"], st["functions_target"])
        _, st = gen(*cases["chain_200"], coverage_functions=0.5, max_depth=300)
        self.assertEqual(st["functions_covered"], 100)

    def test_unbound_and_duplicate_branches_counted_not_emitted(self):
        # Без branch.js ветвь — всё, чего нет в fo.js; 7:7 и 7:8 ни к одной
        # функции не привязаны.
        br = {"1:1": ["1:5", "1:6"], "1:2": ["1:6"], "7:7": ["7:8"]}
        lines, st = gen(["1:1", "1:2"], {"1:1": ["1:2"]}, br, coverage_branches=1.0,
                        unbound_branches=False)
        self.assertEqual(st["branches_unbound"], 2)
        self.assertEqual(st["duplicate_branches"], 1)
        self.assertEqual(st["branches_total"], 2)
        self.assertNotIn("7:8:b:i", lines)

    def test_invalid_config_raises(self):
        with self.assertRaises(ValueError):
            gen(self.fns, self.rel, self.br, coverage_functions=95)

    def test_golden_sha256(self):
        # Эталон: побайтная трасса не должна меняться при рефакторинге.
        lines, _ = gen(self.fns, self.rel, self.br, seed=42)
        self.assertEqual(sha(lines), GOLDEN["default_seed42"])
        lines, _ = gen(self.fns, self.rel, self.br, seed=7, coverage_functions=0.6,
                       coverage_branches=0.5, target_events=20000, branch_take=0.3)
        self.assertEqual(sha(lines), GOLDEN["tuned_seed7"])


def span_edges(lines):
    """Пары (родитель, ребёнок) по вложенности трассы и повторы ребёнка в
    одном экземпляре спана родителя: (edges, repeats), repeats — {id: max}."""
    stack = []
    edges = set()
    repeats = {}
    for ln in lines:
        a, b, kind, io = ln.split(":")
        obj = a + ":" + b
        if io == "i":
            if stack:
                pobj, seen = stack[-1]
                edges.add((pobj, obj))
                seen[obj] = seen.get(obj, 0) + 1
                repeats[obj] = max(repeats.get(obj, 0), seen[obj])
            stack.append((obj, {}))
        else:
            stack.pop()
    return edges, repeats


class RealExport(object):
    """Уменьшенная обезличенная выгрузка NPUR.21001 (стенд 2026-12-11):
    файлы 21, 22, 29, 34, 38 (PHP) и 6 JS-ветвей файла 55, не привязанных
    сервером ни к чему."""

    DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "npur21001-tree")

    def setUp(self):
        self.static = tg.load_static(self.DIR)
        with open(os.path.join(self.DIR, "fo_branch_rel.js"), encoding="utf-8") as f:
            text = f.read()
        rel = json.loads(text[text.index("=") + 1:text.index(";\n")])[0]
        self.edges = {(k, x) for k, v in rel.items() for x in v}
        self.fns = set(self.static.fn_ids)

    def gen(self, **kw):
        kw.setdefault("seed", 42)
        return tg.generate_trace(self.static, tg.GenConfig(**kw))


class TreeFromRealExport(RealExport, unittest.TestCase):
    """fo_branch_rel.js как у сервера АК-ВС — дерево: функция -> ветви,
    ветвь -> вложенные ветви и вызовы."""

    def test_load_real_format(self):
        st = self.static
        self.assertEqual(len(st.fn_ids), 85)
        self.assertEqual(len(st.branch_ids), 149)
        self.assertEqual(sum(len(v) for v in st.branch_map.values()), 189)
        self.assertEqual(st.branches["21:28"], "switch")

    def test_stats_tree(self):
        # 34:22 в вырезанном куске недостижима из точек входа (вызывающие
        # остались за его пределами) — её 3 ветви покрыть нельзя.
        lines, st = self.gen(coverage_functions=1.0, coverage_branches=1.0,
                             unbound_branches=False)
        self.assertEqual(tg.validate_trace(lines, self.static.fn_ids, self.static.branch_ids), [])
        self.assertEqual(st["unreachable_functions"], 1)
        self.assertEqual(st["branches_total"], 143)
        self.assertEqual(st["branches_server"], 149)
        self.assertEqual(st["branches_unbound"], 6)
        self.assertEqual(st["unknown_relations"], 0)
        self.assertEqual(st["branches_covered"], 140)
        self.assertAlmostEqual(st["coverage_branches_server"], 140 / 149)
        self.assertNotIn("orphan_branches", st)
        self.assertFalse(any(ln.startswith("55:") for ln in lines))

    def test_full_coverage_shows_every_branch_relation(self):
        # Сервер подтверждает связь по вложенности в трассе: при полном
        # покрытии каждая ветвь достижимой функции стоит внутри своего
        # родителя (функции или ветви). Вызовы, как и в теле функции, могут
        # пропускаться (child_skip) — их связи не гарантируются.
        lines, _ = self.gen(coverage_functions=1.0, coverage_branches=1.0)
        edges, _ = span_edges(lines)
        hit_f = {ln[:-4] for ln in lines if ln.endswith(":f:i")}
        tree = tg._Tree(self.static)
        need = {(p, c) for p, c in self.edges
                if c in tree.owner and tree.owner[c] in hit_f}
        self.assertEqual(len(need), 140)
        self.assertEqual(need - edges, set())

    def test_nesting_follows_tree(self):
        # Ветвь — только внутри своего родителя по дереву; вызов внутри
        # ветви — только если сервер относит его к этой ветви; вызов в теле
        # функции — по fo_rel.js и не из тех, что сервер относит к её ветвям.
        lines, _ = self.gen()
        edges, _ = span_edges(lines)
        for p, c in edges:
            if c in self.fns and p in self.fns:
                self.assertIn(c, self.static.fo_rel.get(p, ()), (p, c))
            else:
                self.assertIn((p, c), self.edges)

    def test_only_loops_repeat(self):
        lines, _ = self.gen(loop_repeat=0.9, target_events=20000)
        _, repeats = span_edges(lines)
        kinds = self.static.branches
        looped = {b for b, n in repeats.items() if n > 1 and b in kinds}
        self.assertTrue(looped)
        self.assertEqual({kinds[b] for b in looped} - {"foreach", "for", "while"}, set())

    def test_golden_sha256(self):
        lines, _ = self.gen()
        self.assertEqual(sha(lines), GOLDEN["tree_seed42"])
        # Без непривязанных ветвей — побайтно трасса v5 до смены умолчания.
        lines, _ = self.gen(unbound_branches=False)
        self.assertEqual(sha(lines), GOLDEN["tree_seed42_no_unbound"])

    def test_coverage_targets_on_tree(self):
        for cf, cb in ((0.95, 0.93), (0.6, 0.5)):
            with self.subTest(cf=cf, cb=cb):
                lines, st = self.gen(coverage_functions=cf, coverage_branches=cb)
                self.assertEqual(tg.validate_trace(lines, self.static.fn_ids,
                                                   self.static.branch_ids,
                                                   allow_top_branches=True), [])
                self.assertGreaterEqual(st["functions_covered"], st["functions_target"])
                self.assertGreaterEqual(st["branches_covered"], st["branches_target"])
                self.assertLessEqual(st["branches_covered"], st["branches_target"] + 3)


class BlocksEstimate(unittest.TestCase):
    """Оценка покрытия блоков: первый блок пройденной функции и блок
    «id ветви + 1» (правило сервера, стенд 2026-12-13)."""

    def static(self):
        # функция 1:1 -> ветви 1:10 (тело 1:11), 1:20 (у ветви нет блока 1:21)
        # функция 1:2 без блоков (как JS)
        st = tg.StaticData(["1:1", "1:2"], {"1:1": ["1:2"]},
                           {"1:1": ["1:10", "1:20"]},
                           branches={"1:10": "if", "1:20": "if"})
        st.blocks = {"1:5", "1:11", "1:12", "1:30"}
        st.fn_first_block = {"1:1": "1:5"}
        return st

    def test_rule(self):
        st = self.static()
        self.assertEqual(tg.expected_blocks(st, {"1:1"}, {"1:10", "1:20"}), {"1:5", "1:11"})
        self.assertEqual(tg.expected_blocks(st, {"1:2"}, set()), set())

    def test_stats_and_loading(self):
        with tempfile.TemporaryDirectory() as d:
            write_static_dir(d, ["1:1", "1:2"], {"1:1": ["1:2"]}, {"1:1": ["1:10", "1:20"]})
            with open(os.path.join(d, "bb.js"), "w", encoding="utf-8") as f:
                f.write("akvs_bb=[" + json.dumps({b: {"f": "1"} for b in
                                                  ("1:5", "1:11", "1:12", "1:30")}) + "];")
            with open(os.path.join(d, "fo_bb_rel.js"), "w", encoding="utf-8") as f:
                f.write("akvs_fo_bb_rel = " + json.dumps({"1:1": ["1:5", "1:12"]}) + ";")
            static = tg.load_static(d)
            self.assertEqual(static.fn_first_block, {"1:1": "1:5"})
            _, st = tg.generate_trace(static, tg.GenConfig(seed=1, coverage_functions=1.0,
                                                           coverage_branches=1.0))
        self.assertEqual((st["bb_total"], st["bb_covered"], st["bb_ceiling"]), (4, 2, 2))
        self.assertAlmostEqual(st["coverage_bb"], 0.5)

    def test_no_block_files(self):
        _, st = tg.generate_trace(tg.StaticData(["1:1"]), tg.GenConfig(seed=1))
        self.assertEqual((st["bb_total"], st["bb_covered"], st["coverage_bb"]), (0, 0, 0.0))


class BranchKindsAndUnknown(unittest.TestCase):

    def test_catch_dropped_first(self):
        fns = ["1:1"]
        kinds = {}
        rel = {"1:1": []}
        for i in range(40):
            b = "1:{}".format(100 + i)
            kinds[b] = "catch" if i % 2 else "if"
            rel["1:1"].append(b)
        static = tg.StaticData(fns, {}, rel, branches=kinds)
        lines, _ = tg.generate_trace(static, tg.GenConfig(seed=3, coverage_branches=0.5))
        hit = {ln[:-4] for ln in lines if ln.endswith(":b:i")}
        n_catch = sum(1 for b in hit if kinds[b] == "catch")
        self.assertLess(n_catch, len(hit) - n_catch)

    def test_unknown_relations_counted(self):
        static = tg.StaticData(["1:1"], {}, {"1:1": ["1:5", "9:9"], "1:5": ["8:8"]},
                               branches={"1:5": "if"})
        lines, st = tg.generate_trace(static, tg.GenConfig(coverage_branches=1.0))
        self.assertEqual(st["unknown_relations"], 2)
        self.assertEqual(st["branches_total"], 1)
        self.assertIn("1:5:b:i", lines)

    def test_call_in_branch_removed(self):
        self.assertNotIn("call_in_branch", {f.name for f in dataclasses.fields(tg.GenConfig)})


class CallCoverage(RealExport, unittest.TestCase):
    """Связи вызовов: (функция, вызов в теле) и (ветвь, вызов в ней). Сервер
    подтверждает связь ветвь -> вызов по вложенности, а fo_rel — по
    ближайшей функции вверх по трассе (стенд 2026-12-11: 514 = 514)."""

    def call_edges(self, tree):
        out = {(f, c) for f, v in tree.body.items() for c in v}
        out |= {(b, c) for b, v in tree.calls.items() for c in v}
        return out

    def test_calls_reach_target_and_stats_match_trace(self):
        lines, st = self.gen()
        tree = tg._Tree(self.static)
        edges, _ = span_edges(lines)
        hit_f = {ln[:-4] for ln in lines if ln.endswith(":f:i")}
        hit_b = {ln[:-4] for ln in lines if ln.endswith(":b:i")}
        allc = self.call_edges(tree)
        eligible = {(p, c) for p, c in allc if c in hit_f and (p in hit_f or p in hit_b)}
        covered = allc & edges
        self.assertEqual(st["calls_total"], len(allc))
        self.assertEqual(st["calls_eligible"], len(eligible))
        self.assertEqual(st["calls_target"], tg._target(0.90, len(eligible)))
        self.assertEqual(st["calls_covered"], len(covered))
        self.assertGreaterEqual(st["calls_covered"], st["calls_target"])
        fo_pairs = {(f, c) for f, v in self.static.fo_rel.items() for c in v if c in self.fns}
        fo_hit = {(owner, obj) for obj, kind, _p, _k, owner in parse_spans(lines)
                  if kind == "f" and owner is not None}
        self.assertEqual(st["fo_rel_total"], len(fo_pairs))
        self.assertEqual(st["fo_rel_covered"], len(fo_pairs & fo_hit))

    def test_full_call_coverage(self):
        _, st = self.gen(coverage_calls=1.0)
        self.assertEqual(st["calls_covered"], st["calls_eligible"])

    def test_call_fixup_keeps_function_and_branch_coverage(self):
        _, a = self.gen(coverage_calls=0.0)
        _, b = self.gen(coverage_calls=1.0)
        self.assertEqual(a["calls_target"], 0)
        self.assertLess(a["calls_covered"], b["calls_covered"])
        for k in ("functions_covered", "branches_covered"):
            self.assertEqual(a[k], b[k], k)

    def test_unbound_branches_on_by_default_and_can_be_disabled(self):
        _, st = self.gen()
        self.assertGreater(st["branches_unbound_covered"], 0)
        lines, st = self.gen(unbound_branches=False)
        self.assertEqual(st["branches_unbound_covered"], 0)
        self.assertFalse(any(ln.startswith("55:") for ln in lines))

    def test_unbound_branches_flag(self):
        # 6 JS-ветвей файла 55 сервер ни к чему не привязал: с флагом они
        # идут отдельными прогонами вне функций в конце трассы.
        lines, st = self.gen(coverage_functions=1.0, coverage_branches=1.0,
                             unbound_branches=True)
        unb = ["55:{}".format(i) for i in range(233, 239)]
        tail = []
        for b in unb:
            tail += [b + ":b:i", b + ":b:o"]
        self.assertEqual(lines[-len(tail):], tail)
        self.assertEqual(st["branches_unbound_covered"], 6)
        self.assertEqual(st["branches_covered"], 140)
        self.assertAlmostEqual(st["coverage_branches_server"], 146 / 149)
        fns, brs = self.static.fn_ids, self.static.branch_ids
        self.assertEqual(tg.validate_trace(lines, fns, brs, allow_top_branches=True), [])
        self.assertTrue(tg.validate_trace(lines, fns, brs))
        _, st = self.gen(coverage_branches=0.5, unbound_branches=True)
        self.assertEqual(st["branches_unbound_covered"], 3)

    def test_unbound_branches_write_trace_and_cli(self):
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, "trace.log")
            st = tg.write_trace(self.static, tg.GenConfig(seed=1, unbound_branches=True), out)
            self.assertGreater(st["branches_unbound_covered"], 0)
            code, msg = run_cli("--validate", out, "--static-data", self.DIR,
                                "--no-unbound-branches")
            self.assertEqual(code, 1, msg)
            code, msg = run_cli("--validate", out, "--static-data", self.DIR)
            self.assertEqual(code, 0, msg)
            code, msg = run_cli("--static-data", self.DIR, "--out", out, "--seed", "1",
                                "--unbound-branches", "--coverage-calls", "0.5")
            self.assertEqual(code, 0, msg)
            self.assertIn("Покрытие вызовов", msg)

    def test_flag_field_roundtrip(self):
        import argparse
        cfg = tg.GenConfig(unbound_branches=True)
        self.assertTrue(tg.GenConfig.from_dict(json.loads(json.dumps(cfg.as_dict())))
                        .unbound_branches)
        self.assertTrue(tg.GenConfig(unbound_branches=1).validate())
        p = argparse.ArgumentParser()
        tg.GenConfig.add_arguments(p)
        self.assertTrue(p.parse_args([]).unbound_branches)
        self.assertTrue(p.parse_args(["--unbound-branches"]).unbound_branches)
        self.assertFalse(p.parse_args(["--no-unbound-branches"]).unbound_branches)


GOLDEN = {
    "default_seed42": "9852be64bf8a8c956012b7561b15059b455f1b48ce901d1a462d78d9facd12ee",
    "tuned_seed7": "103d8fa1869fe09127333e7388f9c2c9779b87a6682c98dc505081b5e1d72c92",
    "tree_seed42": "82f70425c013b6cbfd4f51de9bf9e3d421c240eccea8f1433ff8d604b06dfb84",
    "tree_seed42_no_unbound": "d715731713a09c05736e5579ea446c3df26890271cf0141feb51d94a5be12675",
}


# -----------------------------------------------------------------------------
# Валидатор
# -----------------------------------------------------------------------------
class ValidatorCatches(unittest.TestCase):

    def check(self, lines, fragment, fns=None, brs=None):
        errs = tg.validate_trace(lines, fns, brs)
        self.assertTrue(any(fragment in e for e in errs), errs)

    def test_errors(self):
        self.check(["1:1:f:i", "garbage", "1:1:f:o"], "неверный формат")
        self.check(["1:1:f:o"], "без входа")
        self.check(["1:1:f:i", "1:2:f:i", "1:1:f:o", "1:2:f:o"], "несбалансированная")
        self.check(["1:5:b:i", "1:5:b:o"], "вне спана функции")
        self.check(["1:1:f:i"], "стек не пуст")
        self.check(["9:9:f:i", "9:9:f:o"], "отсутствует в fo.js", fns={"1:1"})
        self.check(["1:1:f:i", "9:9:b:i", "9:9:b:o", "1:1:f:o"],
                   "отсутствует в fo_branch_rel.js", fns={"1:1"}, brs=set())

    def test_good_trace(self):
        self.assertEqual(tg.validate_trace(["1:1:f:i", "1:2:b:i", "1:2:b:o", "1:1:f:o"]), [])


# -----------------------------------------------------------------------------
# Загрузка статики и CLI
# -----------------------------------------------------------------------------
def run_cli(*args):
    p = subprocess.run([sys.executable, TRACE_CLI, *args],
                       capture_output=True, text=True, encoding="utf-8")
    return p.returncode, p.stdout + p.stderr


class StaticDataAndCli(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.d = self.tmp.name
        self.fns, self.rel, self.br = make_static(n=120, seed=3)
        write_static_dir(self.d, self.fns, self.rel, self.br)
        self.out = os.path.join(self.d, "trace.log")

    def tearDown(self):
        self.tmp.cleanup()

    def test_parsing_tolerates_formats(self):
        with open(os.path.join(self.d, "fo_rel.js"), "w", encoding="utf-8") as f:
            f.write('akvs_x = {\n  "1:2": [],\n  "1:3" : [ "1:4", "1:4", "x" ],\n};\n')
        self.assertEqual(tg.load_static(self.d).fo_rel, {"1:2": [], "1:3": ["1:4"]})

    def test_load_static_optional_files_and_errors(self):
        os.remove(os.path.join(self.d, "fo_branch_rel.js"))
        st = tg.load_static(self.d)
        self.assertEqual(st.fn_ids, self.fns)
        self.assertEqual(st.branch_map, {})
        self.assertEqual(len(st.warnings), 1)
        with self.assertRaises(tg.AkvsDataError):
            tg.load_static(os.path.join(self.d, "nope"))

    def test_write_trace_is_atomic_and_matches_memory(self):
        st = tg.load_static(self.d)
        stats = tg.write_trace(st, tg.GenConfig(seed=5), self.out)
        with open(self.out, encoding="utf-8") as f:
            self.assertEqual(f.read().splitlines(), gen(self.fns, self.rel, self.br, seed=5)[0])
        self.assertEqual(tg.validate_file(self.out, st).error_count, 0)
        with self.assertRaises(ValueError):
            tg.write_trace(st, tg.GenConfig(runs=0), self.out)
        with open(self.out, encoding="utf-8") as f:
            self.assertEqual(len(f.read().splitlines()), stats["events"])
        self.assertFalse(os.path.exists(self.out + ".tmp"))

    def test_config_roundtrip_and_cli_flags(self):
        import argparse
        cfg = tg.GenConfig(seed=None, runs=3)
        back = tg.GenConfig.from_dict(json.loads(json.dumps(cfg.as_dict())))
        self.assertEqual((back.seed, back.runs, back.seed_source), (None, 3, "random"))
        with self.assertRaises(ValueError):
            tg.GenConfig.from_dict({"bogus": 1})
        p = argparse.ArgumentParser()
        tg.GenConfig.add_arguments(p, suppress=True)
        a = p.parse_args(["--seed", "random", "--max-depth", "16"])
        c = tg.GenConfig.from_args(a, base=tg.GenConfig(seed=9, runs=2))
        self.assertEqual((c.seed, c.max_depth, c.runs), (None, 16, 2))
        self.assertIn("seed", tg.GenConfig(seed=-3).validate()[0])

    def test_cli_generates_matches_library_and_writes_stats(self):
        stats = os.path.join(self.d, "stats.json")
        code, out = run_cli("--static-data", self.d, "--out", self.out,
                            "--seed", "5", "--stats-json", stats)
        self.assertEqual(code, 0, out)
        with open(self.out, encoding="utf-8") as f:
            cli_lines = f.read().splitlines()
        lib_lines, _ = gen(self.fns, self.rel, self.br, seed=5)
        self.assertEqual(cli_lines, lib_lines)
        with open(stats, encoding="utf-8") as f:
            payload = json.load(f)
        self.assertEqual(payload["generator_version"], tg.GENERATOR_VERSION)
        self.assertEqual(payload["config"]["seed"], 5)
        self.assertEqual(payload["stats"]["events"], len(cli_lines))

    def test_fo_as_object_gives_same_trace(self):
        code, _ = run_cli("--static-data", self.d, "--out", self.out, "--seed", "5", "--quiet")
        with open(self.out, encoding="utf-8") as f:
            a = f.read()
        write_static_dir(self.d, self.fns, self.rel, self.br, fo_as_object=True)
        code2, _ = run_cli("--static-data", self.d, "--out", self.out, "--seed", "5", "--quiet")
        with open(self.out, encoding="utf-8") as f:
            b = f.read()
        self.assertEqual((code, code2), (0, 0))
        self.assertEqual(a, b)

    def test_config_file_with_flag_override(self):
        # Так akvs-analyze.py передаёт параметры: JSON + (здесь) флаг поверх.
        conf = os.path.join(self.d, "conf.json")
        stats = os.path.join(self.d, "stats.json")
        with open(conf, "w", encoding="utf-8") as f:
            json.dump(tg.GenConfig(seed=11, runs=2, max_depth=8).as_dict(), f)
        code, out = run_cli("--static-data", self.d, "--out", self.out, "--quiet",
                            "--config", conf, "--runs", "3", "--stats-json", stats)
        self.assertEqual(code, 0, out)
        with open(stats, encoding="utf-8") as f:
            c = json.load(f)["config"]
        self.assertEqual((c["seed"], c["runs"], c["max_depth"]), (11, 3, 8))
        with open(conf, "w", encoding="utf-8") as f:
            json.dump({"bogus": 1}, f)
        code, out = run_cli("--static-data", self.d, "--out", self.out, "--config", conf)
        self.assertEqual(code, 2, out)

    def test_bad_config_exit_2(self):
        code, out = run_cli("--static-data", self.d, "--out", self.out,
                            "--coverage-functions", "95")
        self.assertEqual(code, 2, out)

    def test_data_error_exit_1_and_old_trace_untouched(self):
        with open(self.out, "w", encoding="utf-8") as f:
            f.write("old\n")
        with open(os.path.join(self.d, "fo.js"), "w", encoding="utf-8") as f:
            f.write("akvs_fo = [];")
        code, out = run_cli("--static-data", self.d, "--out", self.out)
        self.assertEqual(code, 1, out)
        with open(self.out, encoding="utf-8") as f:
            self.assertEqual(f.read(), "old\n")
        self.assertFalse(os.path.exists(self.out + ".tmp"))

    def test_missing_fo_js_exit_1(self):
        os.remove(os.path.join(self.d, "fo.js"))
        code, out = run_cli("--static-data", self.d, "--out", self.out)
        self.assertEqual(code, 1, out)

    def test_validate_mode(self):
        code, _ = run_cli("--static-data", self.d, "--out", self.out, "--quiet")
        self.assertEqual(code, 0)
        code, out = run_cli("--validate", self.out, "--static-data", self.d)
        self.assertEqual(code, 0, out)
        with open(self.out, "a", encoding="utf-8") as f:
            f.write("1:1:f:o\n")
        code, out = run_cli("--validate", self.out)
        self.assertEqual(code, 1, out)


if __name__ == "__main__":
    unittest.main()
