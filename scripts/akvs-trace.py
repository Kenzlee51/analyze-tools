#!/usr/bin/env python3
"""
=============================================================================
akvs-trace.py — генерация trace.log динамического этапа АК-ВС
=============================================================================

Воспроизводимая (seed) стеково-сбалансированная трасса с заданным покрытием
функций/ветвей, построенная по результатам статического этапа. Трасса
загружается на сервер АК-ВС как результат динамического этапа (см.
scripts/akvs-analyze.py --synthetic), отчёт по ней считает сам сервер. Модель генерации — в шапке lib/akvs/trace_gen.py.

ИСПОЛЬЗОВАНИЕ:
    python3 scripts/akvs-trace.py --static-data DIR --out FILE [опции]
    python3 scripts/akvs-trace.py --validate FILE [--static-data DIR]

ОПЦИИ:
    --static-data DIR    каталог с fo.js, fo_rel.js, fo_branch_rel.js
                         (выгрузка data статического этапа)
    --out FILE           куда записать trace.log (атомарно)
    --config FILE        параметры генерации из JSON (поля GenConfig, как
                         config в --stats-json); флаги ниже — поверх него
    --stats-json FILE    записать статистику и полный набор параметров
                         генерации (для манифеста прогона)
    --validate FILE      не генерировать, а проверить готовую трассу
                         (со --static-data — ещё и по таблицам id)
    --quiet              не печатать статистику

    Параметры генерации (--seed, --coverage-functions, --runs, ...) — см.
    --help; их список, умолчания и проверки задаёт trace_gen.GenConfig.
    Без --seed и без --config seed случайный на запуск (печатается и
    пишется в --stats-json).

КОДЫ ВОЗВРАТА: 0 — успех; 1 — ошибка данных/валидации; 2 — ошибка CLI.

ПРИМЕРЫ:
    python3 scripts/akvs-trace.py --static-data work/in/data --out out/trace.log
    python3 scripts/akvs-trace.py --static-data data --out trace.log \
        --seed 7 --coverage-functions 1.0 --coverage-branches 1.0
    python3 scripts/akvs-trace.py --static-data data --out trace.log \
        --seed 7 --target-events 3000000 --max-events 5000000
    python3 scripts/akvs-trace.py --validate out/trace.log --static-data data
=============================================================================
"""

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "lib", "akvs"))
import trace_gen  # noqa: E402


def _fix_console():
    """Чтобы кириллица в выводе не роняла скрипт на Windows-консоли."""
    for name in ("stdout", "stderr"):
        stream = getattr(sys, name)
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            try:
                stream.reconfigure(errors="replace")
            except Exception:
                pass


def _make_config(args):
    """База — --config FILE или умолчания GenConfig со случайным seed;
    поверх — явно заданные флаги. Ошибка формата файла — ValueError."""
    if args.config:
        with open(args.config, encoding="utf-8") as f:
            base = trace_gen.GenConfig.from_dict(json.load(f))
    else:
        base = trace_gen.GenConfig(seed=None)
    return trace_gen.GenConfig.from_args(args, base=base)


def _write_json_atomic(path, payload):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
        f.write("\n")
    os.replace(tmp, path)


def cmd_generate(args):
    def log(msg):
        if not args.quiet:
            print(msg)

    # Параметры проверяем до чтения данных: опечатка вида 95 вместо 0.95
    # иначе молча превращалась в цель 100%.
    try:
        cfg = _make_config(args)
    except (OSError, ValueError) as e:
        print("[ОШИБКА] --config {}: {}".format(args.config, e))
        return 2
    cfg_errors = cfg.validate()
    if cfg_errors:
        for e in cfg_errors:
            print("[ОШИБКА] {}".format(e))
        return 2

    static = trace_gen.load_static(args.static_data)
    log("Функций (fo.js)         : {}".format(len(static.fn_ids)))
    log("Связей ФО (fo_rel.js)  : {}".format(len(static.fo_rel)))
    log("Ветвей (сервер)         : {}".format(len(static.branch_ids)))
    for w in static.warnings:
        log("ВНИМАНИЕ: {}".format(w))
    if cfg.target_events > cfg.max_events:
        log("ВНИМАНИЕ: --target-events {} больше --max-events {}: объём "
            "ограничен бюджетом".format(cfg.target_events, cfg.max_events))

    try:
        stats = trace_gen.write_trace(static, cfg, args.out)
    except trace_gen.TraceSelfCheckError as e:
        print("[ОШИБКА] Сгенерированная трасса не прошла самопроверку "
              "(это баг генератора), {} ошибок:".format(e.error_count))
        for msg in e.errors:
            print("  - {}".format(msg))
        return 1

    log("Трасса записана        : {} ({} событий)".format(args.out, stats["events"]))
    log("Покрытие функций       : {}/{} ({:.1%}), цель {:.0%}".format(
        stats["functions_covered"], stats["functions_total"],
        stats["coverage_functions"], cfg.coverage_functions))
    log("Покрытие ветвей        : {}/{} ({:.1%}), цель {:.0%}; от всех на сервере "
        "{}/{} ({:.1%}), не привязаны сервером: {}".format(
            stats["branches_covered"], stats["branches_total"],
            stats["coverage_branches"], cfg.coverage_branches,
            stats["branches_covered"] + stats["branches_unbound_covered"],
            stats["branches_server"],
            stats["coverage_branches_server"], stats["branches_unbound"]))
    log("Покрытие вызовов       : {}/{} ({:.1%}), цель {:.0%}; fo_rel по ближайшей "
        "функции {}/{}".format(
            stats["calls_covered"], stats["calls_eligible"], stats["coverage_calls"],
            cfg.coverage_calls, stats["fo_rel_covered"], stats["fo_rel_total"]))
    if stats["bb_total"]:
        log("Блоки (оценка)         : {}/{} ({:.1%}); потолок при всех функциях и "
            "ветвях {} ({:.1%})".format(
                stats["bb_covered"], stats["bb_total"], stats["coverage_bb"],
                stats["bb_ceiling"], float(stats["bb_ceiling"]) / stats["bb_total"]))
    if cfg.unbound_branches:
        log("Непривязанных ветвей   : {}/{} (вне функций)".format(
            stats["branches_unbound_covered"], stats["branches_unbound"]))
    log("Прогонов / доборов     : {}/{}".format(stats["runs"], stats["fixup_runs"]))
    if stats["undefined_calls"]:
        log("Вызовов неопределённых ФО (в трассу не попадают): {}".format(
            stats["undefined_calls"]))
    if stats["unknown_relations"] or stats["duplicate_branches"]:
        log("ВНИМАНИЕ: связей на неизвестные id: {}, ветвей у второго родителя: {} "
            "(не учитываются в покрытии)".format(
                stats["unknown_relations"], stats["duplicate_branches"]))
    if stats["unreachable_functions"]:
        log("ВНИМАНИЕ: функций, недостижимых из точек входа: {}".format(
            stats["unreachable_functions"]))
    if stats["budget_hit"]:
        log("ВНИМАНИЕ: сценарные прогоны упёрлись в бюджет --max-events {}; "
            "покрытие добрано принудительными прогонами".format(cfg.max_events))
    if stats["functions_covered"] < stats["functions_target"]:
        log("ВНИМАНИЕ: цель по функциям не достигнута ({} < {})".format(
            stats["functions_covered"], stats["functions_target"]))
    if stats["branches_covered"] < stats["branches_target"]:
        log("ВНИМАНИЕ: цель по ветвям не достигнута ({} < {})".format(
            stats["branches_covered"], stats["branches_target"]))
    log("Seed                   : {} ({})".format(
        cfg.seed, "задан явно" if cfg.seed_source == "explicit" else "случайный"))

    if args.stats_json:
        _write_json_atomic(args.stats_json, {
            "generator_version": trace_gen.GENERATOR_VERSION,
            "config": cfg.as_dict(), "stats": stats})
    return 0


def cmd_validate(args):
    if not os.path.isfile(args.validate):
        print("[ОШИБКА] Файл трассы не найден: {}".format(args.validate))
        return 1
    static = trace_gen.load_static(args.static_data) if args.static_data else None
    # Потоково: трасса в миллионы строк не читается в память целиком
    v = trace_gen.validate_file(args.validate, static, max_errors=50,
                                allow_top_branches=getattr(args, "unbound_branches",
                                                           trace_gen.GenConfig().unbound_branches))
    if v.error_count:
        print("[ОШИБКА] {}: {} ошибок валидации:".format(args.validate, v.error_count))
        for e in v.errors:
            print("  - {}".format(e))
        if v.error_count > len(v.errors):
            print("  ... и ещё {}".format(v.error_count - len(v.errors)))
        return 1
    print("{}: OK ({} событий, стек сбалансирован)".format(args.validate, v.lineno))
    return 0


def main():
    _fix_console()
    parser = argparse.ArgumentParser(
        description="Генерация/валидация trace.log динамического этапа АК-ВС",
        epilog="Подробности см. в шапке файла и в lib/akvs/trace_gen.py.")
    parser.add_argument("--static-data", metavar="DIR",
                        help="каталог с fo.js, fo_rel.js, fo_branch_rel.js")
    parser.add_argument("--out", metavar="FILE", help="куда записать trace.log")
    parser.add_argument("--config", metavar="FILE",
                        help="параметры генерации из JSON; флаги — поверх него")
    parser.add_argument("--stats-json", metavar="FILE",
                        help="записать статистику и параметры генерации (JSON)")
    parser.add_argument("--validate", metavar="FILE",
                        help="проверить готовую трассу вместо генерации")
    parser.add_argument("--quiet", action="store_true", help="не печатать статистику")
    # Незаданные флаги не попадают в namespace: накладываются поверх --config.
    # Без --config seed случайный на запуск.
    trace_gen.GenConfig.add_arguments(parser, suppress=True, seed=None)
    args = parser.parse_args()

    try:
        if args.validate:
            return cmd_validate(args)
        if not args.static_data or not args.out:
            parser.error("нужны --static-data и --out (или --validate FILE)")
        return cmd_generate(args)
    except trace_gen.AkvsDataError as e:
        print("[ОШИБКА] {}".format(e))
        return 1
    except OSError as e:
        print("[ОШИБКА] Ошибка ввода-вывода: {}".format(e))
        return 1


if __name__ == "__main__":
    sys.exit(main())
