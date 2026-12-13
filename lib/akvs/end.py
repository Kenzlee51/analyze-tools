#!/usr/bin/env python3
"""Проверка отчёта АК-ВС и классификация ФО без изменения серверных данных."""

import argparse
from fnmatch import fnmatchcase
import json
from pathlib import Path
import random
import re
import shutil
import tempfile

DICTIONARY = Path(__file__).with_name("dictionary.txt")
STATS = "end.stats.json"
MODEL = "end.simulation.json"
FO = "akvs_fo_without_def"


def unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"повтор ключа {key!r}")
        result[key] = value
    return result


def read_json(path):
    try:
        value = json.loads(path.read_text(encoding="utf-8-sig"), object_pairs_hook=unique)
    except ValueError as exc:
        raise ValueError(f"{path}: {exc}") from exc
    if not isinstance(value, dict):
        raise ValueError(f"{path}: ожидался объект")
    return value


def assignment(path, variable):
    """Разбираем только известные присваивания, без выполнения JS."""
    text = path.read_text(encoding="utf-8-sig").strip()
    decoder = json.JSONDecoder(object_pairs_hook=unique)

    def parse(source, name):
        match = re.match(rf"(?:var\s+)?{re.escape(name)}\s*=\s*", source)
        if not match:
            raise ValueError(f"ожидалось присваивание {name}")
        value, offset = decoder.raw_decode(source, match.end())
        return value, source[offset:].strip().removeprefix(";").strip()

    try:
        result, tail = parse(text, variable)
        if tail and variable == "akvs_fo_rel":
            _, tail = parse(tail, "akvs_fo_undefined_rel")
        if tail:
            raise ValueError("лишние данные после присваивания")
        return result
    except ValueError as exc:
        raise ValueError(f"{path}: {exc}") from exc


def counter(text, pattern, path):
    matches = re.findall(rf"(?m)^\s*(?:var\s+)?{pattern}\s*=\s*(\d+)\s*(?:;|$)", text)
    if len(matches) != 1:
        raise ValueError(f"{path}: ожидалось одно числовое значение {pattern}")
    return int(matches[0])


def undefined(data, expected):
    folder = data / "fo_without_def"
    header = data / "fo_withoutdef.js"
    indices = set()
    if folder.exists():
        for path in folder.iterdir():
            match = re.fullmatch(r"(?:calls_)?(\d+)\.js", path.name)
            if match:
                indices.add(int(match[1]))
    if not expected and not indices and not header.exists():
        return {}

    text = header.read_text(encoding="utf-8-sig")
    count = counter(text, FO + "_count", header)
    parts = counter(text, FO + "_part_count", header)
    size = counter(text, FO + "_items_in_chunk", header)
    if count != expected or (count and not size):
        raise ValueError(f"{header}: неверное количество ФО или размер части")
    if not count and not indices and parts in (0, 1):
        return {}
    if len(indices) != parts or sorted(indices) != list(range(parts)):
        raise ValueError(f"{folder}: нарушена нумерация частей (ожидалось {parts})")

    objects = {}
    for i in range(parts):
        counts = assignment(folder / f"{i}.js", f"{FO}[{i}]")
        calls = assignment(folder / f"calls_{i}.js", f"{FO}_calls[{i}]")
        if (not isinstance(counts, dict) or not isinstance(calls, dict)
                or counts.keys() != calls.keys() or len(counts) > size):
            raise ValueError(f"{folder}: неверная пара {i}.js и calls_{i}.js")
        for name, n in counts.items():
            if (name in objects or type(n) is not int or not isinstance(calls[name], list)
                    or n != len(calls[name])):
                raise ValueError(f"{folder}/{i}.js: повтор или неверное число вызовов {name!r}")
            objects[name] = n
    if len(objects) != count:
        raise ValueError(f"{header}: заявлено {count} ФО, найдено {len(objects)}")
    return objects


def metrics(data, warnings):
    path = data / "metrics.js"
    text = path.read_text(encoding="utf-8-sig")
    keys = ("fo_count", "fo_without_def_count", "fo_redundant_count", "fo_rel_count",
            "dyn_fo_count", "dyn_fo_rel_count", "dyn_fo_rel_count_confirmed")
    values = {key: counter(text, rf"""akvs_metrics\[['"]{key}['"]\]""", path)
              for key in keys}
    path = data / "metrics.json"
    if not path.exists():
        warnings.append("metrics.json отсутствует, проверены только метрики JS")
        return values
    other = read_json(path)
    for key, value in values.items():
        first, *rest = key.split("_")
        for alias in (key, first + "".join(word.title() for word in rest)):
            if alias in other and str(other[alias]) != str(value):
                raise ValueError(f"{path}: {alias} расходится с metrics.js ({value})")
    return values


def graph(data):
    def load(name):
        value = assignment(data / f"{name}.js", "akvs_" + name)
        if isinstance(value, list) and len(value) == 1 and isinstance(value[0], dict):
            value = value[0]
        if not isinstance(value, dict):
            raise ValueError(f"{name}.js: ожидался объект")
        return value

    ids = set(load("fo"))
    active = set(load("fo_dyn"))
    redundant = assignment(data / "fo_redundant.js", "akvs_fo_redundant")
    if (not isinstance(redundant, list) or not all(isinstance(v, str) for v in redundant)
            or len(set(redundant)) != len(redundant) or not ids.issuperset(redundant)):
        raise ValueError("fo_redundant.js: неверный список ФО")
    if not active <= ids:
        raise ValueError("fo_dyn.js: неизвестные ФО")

    static, dynamic = set(), {}
    for src, targets in load("fo_rel").items():
        if (src not in ids or not isinstance(targets, list)
                or not all(isinstance(t, str) and t in ids for t in targets)
                or len(set(targets)) != len(targets)):
            raise ValueError(f"fo_rel.js: неверные связи {src}")
        static.update((src, dst) for dst in targets)
    for src, statuses in load("fo_rel_dyn").items():
        if src not in ids or not isinstance(statuses, dict):
            raise ValueError(f"fo_rel_dyn.js: неверный источник {src}")
        for dst, status in statuses.items():
            if dst not in ids or status not in ("S", "D", "SD"):
                raise ValueError(f"fo_rel_dyn.js: неверная связь {src} → {dst}")
            dynamic[src, dst] = status
    return ids, active, redundant, static, dynamic


def inspect_report(data, dictionary, trace_stats):
    warnings = []
    values = metrics(data, warnings)
    objects = undefined(data, values["fo_without_def_count"])
    ids, active, redundant, static, dynamic = graph(data)
    observed = {
        "fo_count": len(ids),
        "fo_redundant_count": len(redundant),
        "dyn_fo_count": len(active),
        "dyn_fo_rel_count": len(dynamic),
        "dyn_fo_rel_count_confirmed": sum(s == "SD" for s in dynamic.values()),
    }
    for key, count in observed.items():
        if values[key] != count:
            raise ValueError(f"metrics.js: {key} = {values[key]}, по данным отчёта {count}")
    # Серверный fo_rel_count может учитывать больше связей, чем экспорт fo_rel.js.
    if len(static) != values["fo_rel_count"]:
        warnings.append(f"metrics.js: fo_rel_count = {values['fo_rel_count']}, "
                        f"в fo_rel.js уникальных пар {len(static)}")
    if static != {pair for pair, status in dynamic.items() if "S" in status}:
        warnings.append("Статические связи fo_rel_dyn.js отличаются от fo_rel.js")
    if trace_stats is not None:
        for key, count in (("functions_total", len(ids)), ("functions_covered", len(active))):
            if key in trace_stats and trace_stats[key] != count:
                warnings.append(f"trace.stats.json: {key} = {trace_stats[key]}, в отчёте {count}")

    patterns = [s.strip().casefold() for s in dictionary.read_text(encoding="utf-8-sig").splitlines()
                if s.strip() and not s.lstrip().startswith("#")]
    known = sorted(name for name in objects
                   if any(fnmatchcase(name.casefold(), pattern) for pattern in patterns))
    stats = {
        "metrics": values, "static_pairs": len(static),
        "known_external": known, "unclassified": sorted(objects.keys() - set(known)),
        "undefined_calls": sum(objects.values()),
        "redundant_in_trace": sorted(active.intersection(redundant)),
        "warnings": warnings,
    }
    return stats, static, redundant


def simulate(static, redundant, percent, seed):
    """Отдельная модель случайных связей, без подмены статусов сервера."""
    rng = random.Random(seed)
    sources = sorted({node for pair in static for node in pair})
    added, remaining = [], []
    for item in redundant:
        if sources and rng.randrange(100) < percent:
            source = rng.choice(sources)
            if source != item and (source, item) not in static:
                added.append([source, item])
                continue
        remaining.append(item)
    return {"synthetic": True, "seed": seed, "percent": percent,
            "added_pairs": added, "remaining_redundant": remaining}


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if read_json(path) != value:
        raise ValueError(f"{path}: ошибка проверки после записи")


def process(report, output, *, trace_type="file", dictionary=DICTIONARY,
            trace_stats=None, simulate_percent=0, seed=0):
    """Проверить отчёт и подготовить новую папку. Исходные файлы не меняются."""
    if trace_type not in ("generated", "file") or not 0 <= simulate_percent <= 100:
        raise ValueError("Неверный тип трассы или процент моделирования")
    if simulate_percent and trace_type != "generated":
        raise ValueError("Моделирование доступно только с синтетической трассой")
    if simulate_percent and type(seed) is not int:
        raise ValueError("Для моделирования нужен фактический seed генератора")
    if trace_stats is not None and not isinstance(trace_stats, dict):
        raise ValueError("trace.stats.json: ожидался объект stats")
    source, dest = Path(report).resolve(), Path(output).resolve()
    if dest.exists() or dest.is_relative_to(source):
        raise ValueError(f"Нужна новая папка вне исходного отчёта: {dest}")
    if any((source / name).exists() for name in (STATS, MODEL)):
        raise ValueError(f"{source}: нужен исходный отчёт без результатов end.py")

    inputs = (Path(dictionary), trace_stats)
    info, static, redundant = inspect_report(source / "data", *inputs)
    stats = {**info, "trace_type": trace_type, "simulation": None}
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent) as tmp:
        staged = Path(tmp) / "report"
        shutil.copytree(source, staged)
        if simulate_percent:
            model = simulate(static, redundant, simulate_percent, seed)
            save(staged / MODEL, model)
            stats["simulation"] = {"file": MODEL, "seed": seed, "percent": simulate_percent,
                                   "added_pairs": len(model["added_pairs"])}
        save(staged / STATS, stats)
        if inspect_report(staged / "data", *inputs) != (info, static, redundant):
            raise ValueError("Результат проверки копии отличается от исходного отчёта")
        staged.rename(dest)
    return stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path, nargs="?", default=Path("dyn"))
    parser.add_argument("-o", "--output", type=Path, default=Path("processed"))
    parser.add_argument("--dictionary", type=Path, default=DICTIONARY)
    parser.add_argument("--synthetic", action="store_true")
    parser.add_argument("--simulate-percent", type=int, default=0)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--trace-stats", type=Path)
    args = parser.parse_args()
    if args.trace_stats and not args.synthetic:
        parser.error("--trace-stats требует --synthetic")
    try:
        trace = read_json(args.trace_stats) if args.trace_stats else {}
        seed = args.seed if args.seed is not None else trace.get("config", {}).get("seed", 0)
        stats = process(args.report, args.output, dictionary=args.dictionary,
                        trace_type="generated" if args.synthetic else "file",
                        trace_stats=trace["stats"] if args.trace_stats else None,
                        simulate_percent=args.simulate_percent, seed=seed)
    except (OSError, ValueError, KeyError) as exc:
        parser.error(str(exc))
    print(f"Отчёт проверен. Совпадений по словарю: {len(stats['known_external'])}")
    for warning in stats["warnings"]:
        print("Предупреждение:", warning)


if __name__ == "__main__":
    main()
