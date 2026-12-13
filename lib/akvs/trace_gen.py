#!/usr/bin/env python3
"""
trace_gen.py — детерминированный генератор трассы динамического этапа АК-ВС.

Замена lib/akvs/dyn.py. Отличия от dyn.py:

  - воспроизводимость: один seed -> побайтно одинаковая трасса; seed=None —
    случайный seed на запуск (фактический пишется в config/stats);
  - стековая дисциплина по построению: каждый вход f:i закрывается своим
    f:o, ветви вложены в спан функции-владельца (dyn.py писал «звёздочки»
    из статического списка связей);
  - вложенность по дереву fo_branch_rel.js (v4): функция -> ветви верхнего
    уровня, ветвь -> вложенные ветви и вызовы, которые сервер относит к ней.
    Сервер подтверждает связь по вложенности в трассе; ветви, не
    привязанные сервером ни к одной функции, в трассу не попадают;
  - события внутри спана (ветви и вложенные вызовы) идут в порядке
    возрастания <файл>:<строка> идентификатора, как в тексте программы;
  - повторные входы/выходы: трасса состоит из нескольких сценарных
    прогонов, функции и ветви срабатывают многократно (как при реальном
    выполнении), а не ровно по одному разу;
  - покрытие замкнуто относительно графа вызовов: непокрытый вызывающий =>
    непокрытые вызываемые. dyn.py помечал вызванными ВСЕ функции из fo.js,
    что противоречило наличию избыточных ФО в статике;
  - непокрытые функции выбираются по графу вызовов: исключается только
    функция, не доминирующая ни над одной покрытой (не единственный путь /
    не единственный вызывающий); чаще исключаются глубокие (depth_decay),
    редко вызываемые (rare_penalty) и боковые ветви-обработчики
    (error_penalty), реже — магистральный поток;
  - целевое покрытие добирается принудительными прогонами до факта, а не
    угадывается независимым Бернулли по связям;
  - за один проход функция или ветвь проходит лишь подмножество своих
    ветвей (branch_take, catch — реже), а не все сразу: взаимоисключающие
    ветви не встречаются в одном спане систематически, как у реального
    выполнения; повторяются только циклы (loop_repeat, max_repeats);
  - функции с ветвями исключаются из покрытия в последнюю очередь: иначе
    вместе с функцией теряются её ветви и цель по ветвям недостижима;
  - связи вызовов (v5): (функция, вызов в теле) и (ветвь, вызов в ней)
    добираются до coverage_calls от связей между пройденными узлами.
    Сервер подтверждает ветвь -> вызов по вложенности, а fo_rel — по
    ближайшей функции вверх по трассе;
  - ветви, не привязанные сервером ни к одной функции, идут в конце
    трассы отдельными прогонами вне функций (доля coverage_branches;
    unbound_branches, по умолчанию включено; с --no-unbound-branches в
    трассу не попадают);
  - точки входа (корни графа вызовов) покрываются с вероятностью
    root_coverage (по умолчанию 1.0 — как при реальном запуске);
  - вызовы функций без определения (id есть в fo_rel.js, но нет в fo.js)
    в трассу не попадают: датчики ставятся только на определённые ФО;
  - потоковая генерация: события уходят в _TraceSink (файл кусками), трасса
    целиком в памяти не держится; целевой объём — target_events.

Формат строк трассы (как у dyn.py, сервер его принимает):

    <файл>:<строка>:<f|b>:<i|o>      например 12:34:f:i

Модуль — библиотека; CLI — scripts/akvs-trace.py. Интерфейс:

    load_static(dir) -> StaticData        чтение fo.js / fo_rel.js / fo_branch_rel.js / branch.js
    GenConfig                             параметры; единственный источник флагов
                                          CLI (add_arguments / from_args / from_dict)
    write_trace(static, cfg, path) -> stats   потоково, атомарно, с самопроверкой
    generate_trace(static, cfg) -> (lines, stats)   в памяти (малые трассы, тесты)
    validate_file(path, static=None) / validate_trace(lines, ...) / TraceValidator
    AkvsDataError, TraceSelfCheckError, GENERATOR_VERSION, seed_arg

Всё с префиксом _ — внутреннее. Тесты: test/akvs/test_trace_gen.py.
"""

import argparse
import json
import math
import os
import random
import re
from dataclasses import asdict, dataclass, field, fields


GENERATOR_VERSION = "5"

LINE_RE = re.compile(r"^(\d+:\d+):([fb]):([io])$")
ID_FIND = re.compile(r"\d+:\d+")
ID_FULL = re.compile(r"^\d+:\d+$")


class AkvsDataError(ValueError):
    """Ошибка формата data-файлов АК-ВС (с указанием файла)."""
    pass


# =============================================================================
# ЧТЕНИЕ DATA-ФАЙЛОВ (JS-присваивания вида akvs_x = {...};)
# =============================================================================
def _read_text(path):
    with open(path, "r", encoding="utf-8-sig") as f:
        return f.read()


def _strip_assignment(text):
    """Отрезает LHS присваивания: 'akvs_fo_rel = {...};' -> '{...};'.

    Если присваивания нет (файл — просто JSON), возвращает текст как есть.
    """
    s = text.strip()
    m = re.match(r"[A-Za-z_$][\w.$]*(\[[^\]]*\])?\s*=", s)
    if m:
        return s[m.end():]
    return s


def _loads_jsonish(rhs, source):
    """json.loads с терпимостью к хвостовой ';' и хвостовым запятым.

    Порядок ключей объектов сохраняется (dict упорядочен с Python 3.7):
    от него зависит порядок функций fo.js, а с ним — трасса при том же seed.
    """
    s = rhs.strip()
    if s.endswith(";"):
        s = s[:-1].rstrip()
    try:
        return json.loads(s)
    except ValueError:
        pass
    try:
        # после значения идут другие присваивания (fo_branch_rel.js сервера:
        # «...}]; akvs_fo_branch_undefined_rel = {};») — берём первое
        return json.JSONDecoder().raw_decode(s)[0]
    except ValueError:
        pass
    s2 = re.sub(r",(\s*[}\]])", r"\1", s)
    try:
        return json.loads(s2)
    except ValueError as e:
        raise AkvsDataError("{}: не удалось разобрать данные как JSON: {}".format(source, e))


def _unwrap(data):
    """Сервер АК-ВС пишет объект в обёртке-списке: akvs_fo=[{...}]."""
    if isinstance(data, list) and len(data) == 1 and isinstance(data[0], dict):
        return data[0]
    return data


def _load_functions(path):
    """Список id функций из fo.js (порядок файла, без дубликатов).

    Сначала пробуем структурный разбор (список или объект с id в ключах),
    при неудаче — выборку id regex'ом, как делал dyn.py.
    """
    text = _read_text(path)
    try:
        data = _unwrap(_loads_jsonish(_strip_assignment(text), path))
    except AkvsDataError:
        data = None
    ids = []
    if isinstance(data, list):
        ids = [str(x) for x in data]
    elif isinstance(data, dict):
        ids = [str(k) for k in data.keys()]
    if not any(ID_FULL.match(i) for i in ids):
        ids = ID_FIND.findall(text)
    seen = set()
    out = []
    for i in ids:
        if ID_FULL.match(i) and i not in seen:
            seen.add(i)
            out.append(i)
    if not out:
        raise AkvsDataError("{}: не найдено ни одного идентификатора ФО".format(path))
    return out


def _load_relations(path):
    """Связи {id: [id, ...]} из fo_rel.js / fo_branch_rel.js.

    Структурный разбор, при неудаче — regex-разбор формата "K":["v1","v2"]
    (как dyn.py). Пустые списки значений ("1:2":[]) — валидны (dyn.py их
    молча терял: его regex требовал хотя бы одно значение).
    """
    text = _read_text(path)
    try:
        data = _unwrap(_loads_jsonish(_strip_assignment(text), path))
    except AkvsDataError:
        data = None
    rel = {}
    if isinstance(data, dict):
        for k, v in data.items():
            k = str(k)
            if not ID_FULL.match(k):
                continue
            if isinstance(v, list):
                vals = []
                for x in v:
                    x = str(x)
                    if ID_FULL.match(x) and x not in vals:
                        vals.append(x)
                rel[k] = vals
            else:
                rel[k] = []
        if rel:
            return rel
    for m in re.finditer(r'"(\d+:\d+)"\s*:\s*\[([^\]]*)\]', text):
        key = m.group(1)
        vals = rel.setdefault(key, [])
        for v in ID_FIND.findall(m.group(2)):
            if v not in vals:
                vals.append(v)
    return rel


def _load_branches(path):
    """Ветви сервера из branch.js: {id: вид} (if, foreach, catch, ...)."""
    data = _unwrap(_loads_jsonish(_strip_assignment(_read_text(path)), path))
    if not isinstance(data, dict):
        raise AkvsDataError("{}: ожидается объект ветвей".format(path))
    out = {}
    for k, v in data.items():
        k = str(k)
        if ID_FULL.match(k):
            out[k] = str(v.get("n", "")) if isinstance(v, dict) else ""
    return out


def _load_blocks(path):
    """id базовых блоков из bb.js (ключи объекта)."""
    data = _unwrap(_loads_jsonish(_strip_assignment(_read_text(path)), path))
    if not isinstance(data, dict):
        raise AkvsDataError("{}: ожидается объект блоков".format(path))
    return {str(k) for k in data if ID_FULL.match(str(k))}


def _next_id(obj):
    f, n = obj.split(":")
    return "{}:{}".format(f, int(n) + 1)


def expected_blocks(static, hit_f, hit_b):
    """Блоки, которые сервер засчитает по пройденным функциям и ветвям.

    Датчиков на блоки сервер не ставит, покрытие блоков он выводит из
    событий f/b (восстановлено по стенду 2026-12-13, NPUR.21001: совпало
    4830 из 4844, ещё ~6% предсказанных под if/catch сервер не засчитал):
    первый блок пройденной функции (fo_bb_rel.js) и блок «id ветви + 1» —
    первый блок тела пройденной ветви. Блок после ветви и else-блоки не
    засчитываются. Блоки сервер строит только для PHP.
    """
    out = set()
    for f in hit_f:
        b = static.fn_first_block.get(f)
        if b is not None:
            out.add(b)
    for br in hit_b:
        b = _next_id(br)
        if b in static.blocks:
            out.add(b)
    return out


@dataclass
class StaticData:
    """Выгрузка статического этапа: всё, что генератору нужно знать о проекте.

    fn_ids     — id функций из fo.js (порядок файла, без дубликатов);
    fo_rel     — {caller: [callee, ...]} из fo_rel.js ({} — файла нет);
    branch_map — связи fo_branch_rel.js ({} — файла нет). Это дерево:
                 функция -> ветви, ветвь -> вложенные ветви и вызываемые
                 в ней функции; плоский формат (только функция -> ветви) —
                 частный случай;
    branches   — {ветвь: вид} из branch.js ({} — файла нет: тогда ветвью
                 считается любой id связей, которого нет в fo.js);
    blocks     — id базовых блоков из bb.js (пусто — файла нет);
    fn_first_block — {функция: её первый блок} из fo_bb_rel.js;
    warnings   — что не нашлось при загрузке (для вывода пользователю).

    Блоки на трассу не влияют — только на оценку в статистике
    (expected_blocks).
    """
    fn_ids: list
    fo_rel: dict = field(default_factory=dict)
    branch_map: dict = field(default_factory=dict)
    branches: dict = field(default_factory=dict)
    blocks: set = field(default_factory=set)
    fn_first_block: dict = field(default_factory=dict)
    warnings: list = field(default_factory=list)

    @property
    def branch_ids(self):
        """Все ветви сервера (знаменатель «от всех на сервере»)."""
        if self.branches:
            return set(self.branches)
        fns = set(self.fn_ids)
        ids = set(self.branch_map)
        for v in self.branch_map.values():
            ids.update(v)
        return ids - fns


def load_static(static_dir):
    """Читает fo.js / fo_rel.js / fo_branch_rel.js / branch.js (и bb.js /
    fo_bb_rel.js — для оценки покрытия блоков) из каталога статики.

    fo.js обязателен (нет файла или в нём нет ни одного id — AkvsDataError),
    без остальных трасса строится без вызовов / без ветвей (warnings).
    """
    if not os.path.isdir(static_dir):
        raise AkvsDataError("каталог статических данных не найден: {}".format(static_dir))
    fo_path = os.path.join(static_dir, "fo.js")
    if not os.path.isfile(fo_path):
        raise AkvsDataError("не найден обязательный файл: {}".format(fo_path))
    static = StaticData(_load_functions(fo_path))
    rel_path = os.path.join(static_dir, "fo_rel.js")
    if os.path.isfile(rel_path):
        static.fo_rel = _load_relations(rel_path)
    else:
        static.warnings.append("{} не найден — трасса без вложенных вызовов".format(rel_path))
    br_path = os.path.join(static_dir, "fo_branch_rel.js")
    if os.path.isfile(br_path):
        static.branch_map = _load_relations(br_path)
    else:
        static.warnings.append("{} не найден — трасса без ветвей".format(br_path))
    kinds_path = os.path.join(static_dir, "branch.js")
    if os.path.isfile(kinds_path):
        static.branches = _load_branches(kinds_path)
    bb_path = os.path.join(static_dir, "bb.js")
    fo_bb_path = os.path.join(static_dir, "fo_bb_rel.js")
    if os.path.isfile(bb_path) and os.path.isfile(fo_bb_path):
        static.blocks = _load_blocks(bb_path)
        static.fn_first_block = {f: v[0] for f, v in _load_relations(fo_bb_path).items() if v}
    return static


# =============================================================================
# ПАРАМЕТРЫ ГЕНЕРАЦИИ — единственный источник: CLI-флаги akvs-trace.py и
# akvs-analyze.py строятся отсюда (add_arguments / from_args)
# =============================================================================
def seed_arg(value):
    """Тип аргумента --seed: целое >= 0 или random / -1 (-> None, случайный)."""
    v = str(value).strip().lower()
    if v in ("random", "-1"):
        return None
    try:
        n = int(v)
    except ValueError:
        raise argparse.ArgumentTypeError(
            "ожидается целое >= 0 или random, получено {!r}".format(value))
    if n < 0:
        raise argparse.ArgumentTypeError(
            "seed должен быть >= 0 (или random / -1), получено {}".format(n))
    return n


def _p(default, help, kind="prob"):
    """Поле GenConfig: default + текст справки + вид проверки диапазона."""
    return field(default=default, metadata={"help": help, "kind": kind})


@dataclass
class GenConfig:
    """Параметры генерации. Вероятности и штрафы — доли 0..1.

    seed=None — случайный seed на запуск (resolve_seed); фактический seed
    после resolve_seed() лежит в self.seed, источник — в self.seed_source.
    """
    seed: int | None = _p(42, "seed ГПСЧ; random или -1 — случайный на запуск "
                              "(фактический пишется в статистику)", "seed")
    coverage_functions: float = _p(0.95, "целевое покрытие функций 0..1")
    coverage_branches: float = _p(0.93, "целевое покрытие ветвей 0..1")
    coverage_calls: float = _p(0.90, "целевое покрытие связей вызовов 0..1 (от связей "
                                     "между пройденными функциями и ветвями)")
    runs: int = _p(5, "сценарных прогонов (если не задан --target-events)", "pos")
    max_depth: int = _p(64, "предохранитель вложенности вызовов", "pos")
    max_repeats: int = _p(4, "макс. повторов цикла (foreach/for/while) за проход", "pos")
    child_skip: float = _p(0.25, "вероятность пропуска вызова в конкретном прогоне")
    loop_repeat: float = _p(0.35, "вероятность ещё одной итерации цикла")
    branch_take: float = _p(0.5, "доля ветвей функции за один её вызов")
    root_coverage: float = _p(1.0, "покрытие точек входа 0..1")
    depth_decay: float = _p(0.97, "затухание покрытия с глубиной вызова")
    max_recursion: int = _p(1, "повторных входов функции, уже стоящей в стеке", "nonneg")
    max_events: int = _p(1000000, "бюджет (потолок) событий сценарных прогонов; "
                                  "добор покрытия в него не входит", "pos")
    target_events: int = _p(0, "целевой объём трассы в событиях; 0 — по --runs", "nonneg")
    rare_penalty: float = _p(0.3, "штраф покрытию редко вызываемых функций")
    error_penalty: float = _p(0.5, "штраф покрытию боковых веток-обработчиков и catch")
    unbound_branches: bool = _p(True, "выводить ветви, не привязанные сервером ни к "
                                      "одной функции, отдельными прогонами вне функций "
                                      "(доля coverage_branches)", "flag")
    seed_source: str = field(default="explicit", init=False)

    def __post_init__(self):
        self.seed_source = "explicit" if self.seed is not None else "random"

    # --- CLI ---------------------------------------------------------------
    @classmethod
    def add_arguments(cls, parser, suppress=False, **defaults):
        """Добавляет в parser флаг --имя-поля на каждый параметр.

        defaults переопределяют умолчания полей (например, seed=None).
        suppress=True — незаданные флаги не попадают в namespace (тогда
        from_args накладывает только явно заданные поверх базы).
        """
        group = parser.add_argument_group("параметры генерации трассы")
        for f in fields(cls):
            if not f.init:
                continue
            kind = f.metadata["kind"]
            default = defaults.get(f.name, f.default)
            if kind == "flag":
                group.add_argument(
                    "--" + f.name.replace("_", "-"), action=argparse.BooleanOptionalAction,
                    default=argparse.SUPPRESS if suppress else default,
                    help="{} (default: {})".format(
                        f.metadata["help"], "да" if default else "нет"))
                continue
            typ = seed_arg if kind == "seed" else (float if kind == "prob" else int)
            shown = "random" if default is None else default
            group.add_argument(
                "--" + f.name.replace("_", "-"), type=typ,
                default=argparse.SUPPRESS if suppress else default,
                metavar="INT|random" if kind == "seed" else ("F" if kind == "prob" else "INT"),
                help="{} (default: {})".format(f.metadata["help"], shown))

    @classmethod
    def from_args(cls, args, base=None):
        """GenConfig из argparse namespace поверх base (по умолчанию — GenConfig())."""
        cfg = base if base is not None else cls()
        for f in fields(cls):
            if f.init and hasattr(args, f.name):
                setattr(cfg, f.name, getattr(args, f.name))
        cfg.__post_init__()
        return cfg

    @classmethod
    def from_dict(cls, d):
        """GenConfig из словаря параметров (as_dict / JSON). Служебные ключи
        generator_version и seed_source пропускаются, неизвестные — ValueError."""
        names = {f.name for f in fields(cls) if f.init}
        unknown = set(d) - names - {"generator_version", "seed_source"}
        if unknown:
            raise ValueError("неизвестные параметры генерации: " + ", ".join(sorted(unknown)))
        return cls(**{k: v for k, v in d.items() if k in names})

    # --- seed, проверка, сериализация ---------------------------------------
    def resolve_seed(self):
        """Фиксирует seed: при None — случайный (из os.urandom). Идемпотентно.

        Случайный seed < 2**53: целое без потери точности читается и из
        JSON-потребителей с double (JavaScript), см. манифест akvs.run.json.
        """
        if self.seed is None:
            self.seed = random.SystemRandom().randrange(1, 2 ** 53)
            self.seed_source = "random"
        return self.seed

    def validate(self):
        """Проверка диапазонов. Возвращает список ошибок (пустой = ок)."""
        errors = []
        for f in fields(self):
            if not f.init:
                continue
            v = getattr(self, f.name)
            kind = f.metadata["kind"]
            if kind == "seed":
                if v is not None and (not isinstance(v, int) or v < 0):
                    errors.append("seed = {} должно быть целым >= 0".format(v))
                continue
            if kind == "flag":
                if not isinstance(v, bool):
                    errors.append("{} = {!r} должно быть true/false".format(f.name, v))
                continue
            if not isinstance(v, (int, float)) or isinstance(v, bool):
                errors.append("{} = {!r} должно быть числом".format(f.name, v))
            elif kind == "prob" and not (0.0 <= v <= 1.0):
                errors.append("{} = {} вне диапазона 0..1".format(f.name, v))
            elif kind == "pos" and v < 1:
                errors.append("{} = {} должно быть >= 1".format(f.name, v))
            elif kind == "nonneg" and v < 0:
                errors.append("{} = {} должно быть >= 0".format(f.name, v))
        return errors

    def as_dict(self):
        d = asdict(self)
        d["generator_version"] = GENERATOR_VERSION
        return d


def _id_key(ident):
    """'12:34' -> (12, 34): порядок <файл>:<строка> (числовой, не строковый)."""
    a, b = ident.split(":", 1)
    return (int(a), int(b))


_LOOP_KINDS = frozenset(("foreach", "for", "while", "for-in", "for-of", "do", "do-while"))
_RARE_KINDS = frozenset(("catch",))


class _Tree(object):
    """Дерево fo_branch_rel.js, приведённое к виду, удобному генератору.

    kids[узел]   — ветви, вложенные в функцию или ветвь (по <файл>:<строка>);
    calls[ветвь] — функции из fo.js, вызываемые внутри ветви;
    body[функция]— вызовы в теле функции вне её ветвей: fo_rel.js минус то,
                   что сервер относит к ветвям этой функции (плюс редкие
                   связи функция -> функция в самом fo_branch_rel.js);
    children[ф]  — все вызовы функции (тело и ветви) — граф вызовов;
    owner[ветвь] — функция, в поддереве которой ветвь;
    kind[ветвь]  — вид из branch.js ('' — неизвестен).

    У ветви один родитель: повтор (ветвь у второго родителя) отбрасывается и
    считается в duplicate. Ветви, недостижимые ни от одной функции, — unbound
    (сервер их ни к чему не привязал). Связь на id, которого нет ни в fo.js,
    ни среди ветвей, — unknown.
    """

    def __init__(self, static):
        fn_ids = static.fn_ids
        fset = set(fn_ids)
        bset = static.branch_ids
        rel = static.branch_map
        kinds = static.branches
        self.kids = {}
        self.calls = {}
        self.owner = {}
        self.kind = {}
        self.duplicate = 0
        self.unknown = 0
        extra = {}
        for k, v in rel.items():
            for x in v:
                if x not in fset and x not in bset:
                    self.unknown += 1
        for fn in fn_ids:
            stack = [fn]
            while stack:
                node = stack.pop()
                kids = []
                for x in rel.get(node, ()):
                    if x in fset:
                        if node == fn:
                            extra.setdefault(fn, []).append(x)
                        else:
                            self.calls.setdefault(node, []).append(x)
                    elif x in bset:
                        if x in self.owner or x in fset:
                            self.duplicate += 1
                            continue
                        self.owner[x] = fn
                        self.kind[x] = kinds.get(x, "")
                        kids.append(x)
                if kids:
                    kids.sort(key=_id_key)
                    self.kids[node] = kids
                    stack.extend(kids)
        self.parent = {}
        for node, kids in self.kids.items():
            for k in kids:
                self.parent[k] = node
        self.unbound_ids = sorted((b for b in bset if b not in self.owner), key=_id_key)
        self.unbound = len(self.unbound_ids)
        self.server = len(bset)
        # вызовы из ветвей — по функции-владельцу
        in_branches = {}
        for br, callees in self.calls.items():
            in_branches.setdefault(self.owner[br], set()).update(callees)
        self.body = {}
        self.children = {}
        self.undefined_calls = 0
        for fn in fn_ids:
            body = []
            for c in static.fo_rel.get(fn, ()):
                if c not in fset:
                    self.undefined_calls += 1
                elif c not in body and c not in in_branches.get(fn, ()):
                    body.append(c)
            for c in extra.get(fn, ()):
                if c not in body:
                    body.append(c)
            allc = []
            for c in list(static.fo_rel.get(fn, ())) + extra.get(fn, []):
                if c in fset and c not in allc:
                    allc.append(c)
            for c in sorted(in_branches.get(fn, ()), key=_id_key):
                if c not in allc:
                    allc.append(c)
            if body:
                self.body[fn] = body
            if allc or fn in static.fo_rel:
                self.children[fn] = allc

    def unified(self):
        """Общий граф функций и ветвей: функция -> её ветви верхнего уровня и
        вызовы в теле, ветвь -> вложенные ветви и вызовы в ней."""
        g = {}
        for fn, body in self.body.items():
            g[fn] = list(body)
        for node, kids in self.kids.items():
            g.setdefault(node, []).extend(kids)
        for br, callees in self.calls.items():
            g.setdefault(br, []).extend(callees)
        return g

    def call_edges(self):
        """Связи вызовов: (функция, вызов в теле) и (ветвь, вызов в ней) —
        в порядке fo.js / <файл>:<строка> ветви."""
        out = []
        for fn, body in self.body.items():
            out.extend((fn, c) for c in body)
        for br in sorted(self.calls, key=_id_key):
            out.extend((br, c) for c in self.calls[br])
        return out

    def path_down(self, br):
        """Ветви от верхнего уровня функции-владельца до br включительно."""
        parent = self.parent
        chain = [br]
        fn = self.owner[br]
        while parent[chain[-1]] != fn:
            chain.append(parent[chain[-1]])
        chain.reverse()
        return chain


def _roots(fn_ids, children):
    """Точки входа: функции, которых никто не вызывает (тело или ветви)."""
    called = set()
    for lst in children.values():
        called.update(lst)
    roots = [f for f in fn_ids if f not in called]
    if not roots:
        # граф — один сплошной цикл: условно считаем входом первую функцию
        roots = [fn_ids[0]]
    return roots


# -----------------------------------------------------------------------------
# Графовый выбор покрытых функций
# -----------------------------------------------------------------------------
_VROOT = "*"   # виртуальный корень над точками входа (не похож на id N:M)


def _reach(roots, children, nodes):
    """Множество узлов из nodes, достижимых из roots по рёбрам внутри nodes."""
    seen = set()
    stack = [r for r in roots if r in nodes]
    seen.update(stack)
    while stack:
        n = stack.pop()
        for c in children.get(n, ()):
            if c in nodes and c not in seen:
                seen.add(c)
                stack.append(c)
    return seen


def _dominators(roots, children, nodes):
    """Непосредственные доминаторы подграфа nodes (Cooper–Harvey–Kennedy).

    Вход — виртуальный корень _VROOT над roots. Возвращает idom: {узел:
    его непосредственный доминатор} (у корней — _VROOT). Узел d доминирует
    над x, если любой путь от точек входа к x проходит через d: d —
    единственный путь (точка сочленения), в частности единственный
    вызывающий x.
    """
    succ = {_VROOT: [r for r in roots if r in nodes]}
    for n in nodes:
        succ[n] = [c for c in children.get(n, ()) if c in nodes]
    # постпорядок итеративным DFS
    post = []
    visited = set([_VROOT])
    stack = [(_VROOT, iter(succ[_VROOT]))]
    while stack:
        n, it = stack[-1]
        pushed = False
        for c in it:
            if c not in visited:
                visited.add(c)
                stack.append((c, iter(succ[c])))
                pushed = True
                break
        if not pushed:
            stack.pop()
            post.append(n)
    po = {}
    for i, n in enumerate(post):
        po[n] = i
    rpo = list(reversed(post))
    preds = {}
    for n in rpo:
        for c in succ[n]:
            preds.setdefault(c, []).append(n)
    idom = {_VROOT: _VROOT}

    def intersect(a, b):
        while a != b:
            while po[a] < po[b]:
                a = idom[a]
            while po[b] < po[a]:
                b = idom[b]
        return a

    changed = True
    while changed:
        changed = False
        for n in rpo:
            if n == _VROOT:
                continue
            new = None
            for p in preds.get(n, ()):
                if p in idom:
                    new = p if new is None else intersect(p, new)
            if new is not None and idom.get(n) != new:
                idom[n] = new
                changed = True
    del idom[_VROOT]
    return idom


def _graph_weights(fn_ids, roots, children, cfg):
    """Вес исключения функции из покрытия, 0..1 (больше — исключается чаще).

    Вероятность «остаться покрытой» keep — произведение множителей:
      - глубина d (кратчайшая от точек входа, D — максимальная):
        depth_decay ** (d * (1 + d/D)) — затухание ускоряется с глубиной;
      - редкость: 1 - rare_penalty / число_вызывающих (один вызывающий —
        максимальный штраф);
      - боковая ветка-обработчик (ошибки, логирование, очистка): лист графа,
        все вызывающие которого продолжают поток в другие нелистовые
        функции — множитель 1 - error_penalty.
    Имён у ФО нет (только <файл>:<строка>), поэтому обработчики ошибок
    распознаются по форме графа, а не по названию.
    Возвращает (weights, side): side — множество «боковых» функций.
    """
    indeg = {}
    for caller in fn_ids:
        for c in children.get(caller, ()):
            indeg[c] = indeg.get(c, 0) + 1
    depth = {}
    queue = []
    for r in roots:
        if r not in depth:
            depth[r] = 0
            queue.append(r)
    head = 0
    while head < len(queue):
        n = queue[head]
        head += 1
        for c in children.get(n, ()):
            if c not in depth:
                depth[c] = depth[n] + 1
                queue.append(c)
    max_d = max(depth.values()) if depth else 0
    max_d = max(1, max_d)
    has_kids = set(k for k, v in children.items() if v)
    callers_of = {}
    for caller in fn_ids:
        for c in children.get(caller, ()):
            callers_of.setdefault(c, []).append(caller)
    side = set()
    for f in fn_ids:
        if f in has_kids or f not in callers_of:
            continue
        if all(any(k in has_kids for k in children[c]) for c in callers_of[f]):
            side.add(f)
    weights = {}
    for f in fn_ids:
        d = depth.get(f, max_d)
        keep = cfg.depth_decay ** (d * (1.0 + float(d) / max_d))
        n_in = indeg.get(f, 0)
        if n_in:
            keep *= 1.0 - cfg.rare_penalty / n_in
        if f in side:
            keep *= 1.0 - cfg.error_penalty
        weights[f] = min(1.0, max(1e-3, 1.0 - keep))
    return weights, side


def _weighted_order(items, weights, rng):
    """Взвешенная случайная перестановка (Efraimidis–Spirakis, лог-ключи):
    элементы с большим весом с большей вероятностью оказываются впереди.
    Порядок items и потребление rng детерминированы."""
    keyed = []
    for x in items:
        u = rng.random()
        if u <= 0.0:
            u = 1e-300
        keyed.append((math.log(u) / weights[x], x))
    keyed.sort(key=lambda t: t[0], reverse=True)
    return [x for _k, x in keyed]


def _select_covered(fn_ids, roots, children, target, rng, weights,
                   root_p=1.0, cost=None):
    """Множество покрытых функций: графовое исключение до цели target.

    Точки входа покрываются с вероятностью root_p (хотя бы одна — всегда);
    покрытым становится всё достижимое из них. Затем, пока покрытых больше
    target, исключаются функции, которые не доминируют ни над одной
    покрытой (лист дерева доминаторов): исключение такой функции не
    отрезает от точек входа никакую другую покрытую — функция, являющаяся
    единственным путём / единственным вызывающим покрытой, не исключается.
    Кандидаты выбираются взвешенно (weights: глубокие, редкие, боковые —
    чаще); при заданном cost ({функция: число её ветвей}) — сначала с
    меньшим cost, взвешенно внутри одного cost. Исключение идёт пачками с пересчётом доминаторов; пачка, после
    которой что-то стало недостижимым, урезается до одной функции (одиночное
    исключение листа дерева доминаторов безопасно всегда).
    Возвращает (covered, covered_roots).
    """
    order = list(roots)
    rng.shuffle(order)
    croots = []
    for r in order:
        if croots and rng.random() >= root_p:
            continue
        croots.append(r)
    pos = {}
    for i, r in enumerate(roots):
        pos[r] = i
    croots.sort(key=pos.get)
    rootset = set(croots)
    covered = _reach(croots, children, set(fn_ids))
    need = len(covered) - target
    while need > 0:
        idom = _dominators(croots, children, covered)
        dominating = set(idom.values())
        cands = [f for f in fn_ids
                 if f in covered and f not in rootset and f not in dominating]
        if not cands:
            break
        ranked = _weighted_order(cands, weights, rng)
        if cost:
            ranked.sort(key=lambda f: cost.get(f, 0))
        batch = max(1, min(need, len(cands) // 8))
        picked = []
        touched = set()
        for x in ranked:
            if len(picked) >= batch:
                break
            if x in touched:
                continue
            kids = [c for c in children.get(x, ()) if c in covered]
            if any(c in touched for c in kids):
                continue
            picked.append(x)
            touched.add(x)
            touched.update(kids)
        for x in picked:
            covered.discard(x)
        if len(picked) > 1 and len(_reach(croots, children, covered)) != len(covered):
            for x in picked[1:]:
                covered.add(x)
            picked = picked[:1]
        need -= len(picked)
    return covered, croots


def _branch_weight(br, tree, weights, cfg):
    """Вес исключения ветви: вес функции-владельца; catch — как боковая
    ветка-обработчик (множитель 1 - error_penalty к «остаться покрытой»)."""
    w = weights.get(tree.owner[br], 1.0)
    if tree.kind.get(br) in _RARE_KINDS:
        w = 1.0 - (1.0 - w) * (1.0 - cfg.error_penalty)
    return min(1.0, max(1e-3, w))


def _choose_branches(covered, tree, target, rng, weights, cfg):
    """Начальный набор покрытых ветвей (только ветви покрытых функций).

    Если таких ветвей больше цели target, лишние исключаются взвешенно
    (_branch_weight: ветви глубоких, редких и боковых функций и catch —
    чаще). Исключается только ветвь без оставшихся вложенных: вложенная
    ветвь покрыта лишь вместе с родителем.
    """
    cands = [br for br in sorted(tree.owner, key=_id_key) if tree.owner[br] in covered]
    if len(cands) <= target:
        return set(cands)
    bw = {br: _branch_weight(br, tree, weights, cfg) for br in cands}
    ranked = _weighted_order(cands, bw, rng)
    chosen = set(cands)
    need = len(cands) - target
    while need > 0:
        progress = False
        for br in ranked:
            if need <= 0:
                break
            if br in chosen and not any(k in chosen for k in tree.kids.get(br, ())):
                chosen.discard(br)
                need -= 1
                progress = True
        if not progress:
            break
    return chosen


# -----------------------------------------------------------------------------
# Приёмник событий (потоковая запись) и эмиссия
# -----------------------------------------------------------------------------
class _TraceSink(object):
    """Приёмник событий трассы.

    stream=None — строки копятся в self.lines (библиотечный режим, малые
    трассы). Иначе пишутся в stream кусками по chunk_lines, в памяти
    держится только буфер: трасса в миллионы событий не накапливается.
    Попутно ведутся счётчик событий, множества покрытых id и (если задан
    validator) потоковая самопроверка.
    """

    def __init__(self, stream=None, validator=None, chunk_lines=65536):
        self.stream = stream
        self.validator = validator
        self.chunk_lines = chunk_lines
        self.lines = [] if stream is None else None
        self._buf = []
        self.count = 0
        self.hit_f = set()
        self.hit_b = set()
        # связи по вложенности: (родитель, вызванная функция) и
        # (ближайшая функция вверх по стеку, вызванная функция)
        self.hit_calls = set()
        self.hit_fo = set()
        self._stack = []
        self._fstack = []

    def emit(self, obj, kind, io):
        ln = obj + ":" + kind + ":" + io
        self.count += 1
        if io == "i":
            if kind == "f":
                self.hit_f.add(obj)
                if self._stack:
                    self.hit_calls.add((self._stack[-1], obj))
                    self.hit_fo.add((self._fstack[-1], obj))
                self._fstack.append(obj)
            else:
                self.hit_b.add(obj)
            self._stack.append(obj)
        else:
            self._stack.pop()
            if kind == "f":
                self._fstack.pop()
        if self.validator is not None:
            self.validator.feed_parts(obj, kind, io)
        if self.stream is None:
            self.lines.append(ln)
        else:
            self._buf.append(ln)
            if len(self._buf) >= self.chunk_lines:
                self.flush()

    def flush(self):
        if self.stream is not None and self._buf:
            self.stream.write("\n".join(self._buf))
            self.stream.write("\n")
            self._buf = []


def _sample_branches(node, is_fn, covered_branches, tree, cfg, rng):
    """Ветви одного прохода узла (функции или ветви): подмножество покрытых.

    Реальный проход идёт одним путём, а не по всем ветвям сразу, поэтому
    каждая ветвь берётся с вероятностью branch_take (catch — реже, с
    множителем 1 - error_penalty). У функции с покрытыми ветвями хотя бы
    одна берётся всегда (какой-то путь да берётся).
    """
    cands = [br for br in tree.kids.get(node, ()) if br in covered_branches]
    if not cands:
        return set()
    chosen = set()
    for br in cands:
        p = cfg.branch_take
        if tree.kind.get(br) in _RARE_KINDS:
            p *= 1.0 - cfg.error_penalty
        if rng.random() < p:
            chosen.add(br)
    if not chosen and is_fn:
        chosen.add(cands[rng.randrange(len(cands))])
    return chosen


def _repeats(br, tree, cfg, rng):
    """Число проходов ветви подряд: циклы повторяются, остальное — один раз.
    Вид неизвестен (нет branch.js) — повторы разрешены, как раньше."""
    kind = tree.kind.get(br, "")
    if kind and kind not in _LOOP_KINDS:
        return 1
    reps = 1
    while reps < cfg.max_repeats and rng.random() < cfg.loop_repeat:
        reps += 1
    return reps


def _emit_call(ch, depth, ctx):
    """Вызов функции с предохранителями.

    Без них трасса растёт экспоненциально: на рекурсии с ветвлением
    (a -> {b, c}, b -> a, c -> a) — в разы на каждый уровень max_depth,
    на «ромбах» DAG — так же. Поэтому:
      - глубина <= max_depth;
      - функция, уже стоящая в стеке, входится повторно не более
        max_recursion раз (рекурсия есть, но конечная);
      - общий предел событий сценарных прогонов: target_events (если задан)
        и бюджет max_events (его достижение — budget_hit).
    """
    cfg = ctx["cfg"]
    if depth + 1 > cfg.max_depth:
        return
    count = ctx["sink"].count
    if count >= ctx["limit"]:
        if count >= cfg.max_events:
            ctx["budget_hit"] = True
        return
    active = ctx["active"]
    n = active.get(ch, 0)
    if n > cfg.max_recursion:
        return
    active[ch] = n + 1
    try:
        _emit_node(ch, "f", depth + 1, ctx)
    finally:
        if n:
            active[ch] = n
        else:
            del active[ch]


def _emit_node(node, kind, depth, ctx):
    """Спан функции (kind 'f') или ветви ('b'): вход, вложенные ветви и
    вызовы по <файл>:<строка>, выход.

    В функции — её ветви верхнего уровня и вызовы тела; в ветви — вложенные
    ветви и вызовы, которые сервер относит к этой ветви. Вызовы берутся
    только покрытых функций и пропускаются с вероятностью child_skip.
    Цикл проходится повторно (_repeats), каждый раз своим путём.
    """
    sink = ctx["sink"]
    rng = ctx["rng"]
    cfg = ctx["cfg"]
    key = ctx["key"]
    tree = ctx["tree"]
    covered = ctx["covered"]
    sink.emit(node, kind, "i")
    events = []
    sampled = _sample_branches(node, kind == "f", ctx["covered_branches"], tree, cfg, rng)
    for br in sorted(sampled, key=_id_key):
        events.append((key[br], 0, br, _repeats(br, tree, cfg, rng)))
    callees = tree.body.get(node, ()) if kind == "f" else tree.calls.get(node, ())
    for ch in callees:
        if ch in covered and rng.random() >= cfg.child_skip:
            events.append((key[ch], 1, ch, 0))
    events.sort()
    for _k, order, obj, reps in events:
        if order == 0:
            for _ in range(reps):
                _emit_node(obj, "b", depth, ctx)
        else:
            _emit_call(obj, depth, ctx)
    sink.emit(node, kind, "o")


def _bfs_tree(roots, children):
    """Дерево кратчайших путей от корней по полному графу (один BFS).

    Возвращает prev: {функция: предок или None для корня}. Функции, которых
    в prev нет, недостижимы из точек входа. Раньше BFS запускался заново на
    каждую добираемую функцию/ветвь — O(доборов * (V+E)).
    """
    prev = {}
    queue = []
    for r in roots:
        if r not in prev:
            prev[r] = None
            queue.append(r)
    head = 0
    while head < len(queue):
        node = queue[head]
        head += 1
        for k in children.get(node, ()):
            if k not in prev:
                prev[k] = node
                queue.append(k)
    return prev


def _path_to(prev, target):
    """Цепочка корень -> target по дереву _bfs_tree, или None."""
    if target not in prev:
        return None
    chain = []
    node = target
    while node is not None:
        chain.append(node)
        node = prev[node]
    chain.reverse()
    return chain


def _subgraph(children, nodes):
    sub = {}
    for k, v in children.items():
        if k in nodes:
            sub[k] = [c for c in v if c in nodes]
    return sub


def _emit_plain(br, sink, tree, pool, cfg, rng):
    """Ветвь без вызовов: вход, вложенные ветви из pool (выборка), выход."""
    sink.emit(br, "b", "i")
    for k in sorted(_sample_branches(br, False, pool, tree, cfg, rng), key=_id_key):
        _emit_plain(k, sink, tree, pool, cfg, rng)
    sink.emit(br, "b", "o")


def _emit_force_run(chain, sink, tree, pool, cfg, rng, key):
    """Принудительный прогон по цепочке узлов общего графа (добор покрытия).

    chain — функции и ветви от точки входа: каждый следующий узел вложен в
    предыдущий (вызов в теле или в ветви, вложенная ветвь). Итеративно
    (цепочка может быть длинной). В каждом узле — ещё выборка его ветвей из
    pool без вызовов (как обычный проход); порядок по <файл>:<строка>:
    ветви выше следующего узла цепочки идут до него, ниже — после его выхода.
    """
    tails = []
    kinds = []
    for idx, node in enumerate(chain):
        kind = "b" if node in tree.owner else "f"
        kinds.append(kind)
        sink.emit(node, kind, "i")
        nxt = chain[idx + 1] if idx + 1 < len(chain) else None
        chosen = _sample_branches(node, kind == "f", pool, tree, cfg, rng)
        chosen.discard(nxt)
        post = []
        for br in sorted(chosen, key=_id_key):
            if nxt is not None and key[br] > key[nxt]:
                post.append(br)
            else:
                _emit_plain(br, sink, tree, pool, cfg, rng)
        tails.append(post)
    for idx in range(len(chain) - 1, -1, -1):
        for br in tails[idx]:
            _emit_plain(br, sink, tree, pool, cfg, rng)
        sink.emit(chain[idx], kinds[idx], "o")


def _target(p, total):
    if total <= 0:
        return 0
    t = int(math.ceil(p * total - 1e-9))
    return max(0, min(t, total))


def _generate(static, cfg, sink):
    """Генерация в sink. Возвращает stats (dict с фактическим покрытием и
    фактическим seed). Пустой fn_ids -> пустая трасса. Неверный cfg -> ValueError.
    """
    errs = cfg.validate()
    if errs:
        raise ValueError("неверные параметры генерации: " + "; ".join(errs))
    cfg.resolve_seed()
    rng = random.Random(cfg.seed)
    fn_ids = static.fn_ids
    tree = _Tree(static)
    children = tree.children
    graph = tree.unified()
    key = {}
    for f in fn_ids:
        key[f] = _id_key(f)
    for br in tree.owner:
        key[br] = _id_key(br)
    total_f = len(fn_ids)
    total_b = len(tree.owner)
    fn_target = _target(cfg.coverage_functions, total_f)
    br_target = _target(cfg.coverage_branches, total_b)
    roots = _roots(fn_ids, children) if total_f else []
    covered = set()
    covered_branches = set()
    side = set()
    runs_done = 0
    fix_runs = 0
    unreachable = 0
    budget_hit = False
    hit_f = sink.hit_f
    hit_b = sink.hit_b
    if cfg.target_events:
        stop_at = min(cfg.target_events, cfg.max_events)
    else:
        stop_at = cfg.max_events

    if total_f:
        weights, side = _graph_weights(fn_ids, roots, children, cfg)
        # Исключая функцию, теряем все её ветви и все связи вызовов к ней:
        # сначала исключаются функции с меньшей суммой ветвей и вызывающих
        # мест, иначе цели по ветвям и вызовам недостижимы (и функция,
        # вызываемая из десятков выполненных мест, «ни разу не вызвана»).
        owned = {}
        for br, fn in tree.owner.items():
            owned[fn] = owned.get(fn, 0) + 1
        for _p, fn in tree.call_edges():
            owned[fn] = owned.get(fn, 0) + 1
        covered, covered_roots = _select_covered(fn_ids, roots, children,
                                                fn_target, rng, weights,
                                                root_p=cfg.root_coverage,
                                                cost=owned)
        covered_branches = _choose_branches(covered, tree, br_target, rng, weights, cfg)
        ctx = {"sink": sink, "rng": rng, "cfg": cfg, "key": key,
               "tree": tree, "covered": covered,
               "covered_branches": covered_branches,
               "active": {}, "budget_hit": False, "limit": stop_at}
        # Сценарные прогоны: runs штук, а с target_events — пока объём
        # трассы не достигнет цели (но не меньше одного прогона).
        while True:
            if sink.count >= cfg.max_events:
                ctx["budget_hit"] = True
                break
            if cfg.target_events:
                if runs_done >= 1 and sink.count >= stop_at:
                    break
            elif runs_done >= cfg.runs:
                break
            root = covered_roots[rng.randrange(len(covered_roots))]
            ctx["active"][root] = 1
            _emit_node(root, "f", 0, ctx)
            del ctx["active"][root]
            runs_done += 1
        budget_hit = ctx["budget_hit"]

        def force(chain, pool):
            _emit_force_run(chain, sink, tree, pool, cfg, rng, key)

        # Точки входа покрываются всегда (root_coverage), независимо от цели:
        # реальный запуск выполняет все точки входа, даже если целевое
        # покрытие функций уже набрано без них.
        for r0 in covered_roots:
            if r0 not in hit_f:
                force([r0], covered_branches)
                fix_runs += 1

        # Добор покрытия функций. Цепочка идёт по общему графу: функция,
        # вызываемая только из ветви, достигается через эту ветвь. Сначала —
        # выбранные покрытыми, но не попавшие в сценарные прогоны (child_skip,
        # бюджет): путь по покрытым функциям и выбранным ветвям, иначе — по
        # покрытым функциям и любым их ветвям.
        if len(hit_f) < fn_target:
            prev_sel = _bfs_tree(covered_roots, _subgraph(graph, covered | covered_branches))
            prev_any = None
            missing = [f for f in fn_ids if f in covered and f not in hit_f]
            rng.shuffle(missing)
            for fn in missing:
                if len(hit_f) >= fn_target:
                    break
                if fn in hit_f:
                    continue
                chain = _path_to(prev_sel, fn)
                if chain is None:
                    if prev_any is None:
                        nodes = covered | {b for b in tree.owner if tree.owner[b] in covered}
                        prev_any = _bfs_tree(covered_roots, _subgraph(graph, nodes))
                    chain = _path_to(prev_any, fn)
                if chain is None:
                    continue
                force(chain, covered_branches)
                fix_runs += 1

        # Если и этого мало (root_coverage < 1, недостижимые) — по полному
        # графу. Сначала функции, чья цепочка не перескакивает цель; затем
        # остальные в порядке возрастания числа новых функций в цепочке
        # (минимальный перелёт).
        if len(hit_f) < fn_target:
            prev = _bfs_tree(roots, graph)
            missing = [f for f in fn_ids if f not in hit_f]
            rng.shuffle(missing)
            deferred = []
            for fn in missing:
                if len(hit_f) >= fn_target:
                    break
                if fn in hit_f:
                    continue
                chain = _path_to(prev, fn)
                if chain is None:
                    unreachable += 1  # недостижим из точек входа
                    continue
                new = sum(1 for x in chain if x not in hit_f and x not in tree.owner)
                if new > fn_target - len(hit_f):
                    deferred.append((new, fn, chain))
                    continue
                force(chain, covered_branches)
                fix_runs += 1
            deferred.sort(key=lambda t: t[0])
            for _new, fn, chain in deferred:
                if len(hit_f) >= fn_target:
                    break
                if fn in hit_f:
                    continue
                force(chain, covered_branches)
                fix_runs += 1

        # Добор покрытия ветвей: путь до функции-владельца — только по уже
        # пройденным узлам (покрытие функций не меняется), дальше — ветви от
        # верхнего уровня владельца до добираемой. Родители добираются раньше
        # вложенных, поэтому обычно это ровно +1 ветвь за прогон; в выборке
        # спанов — только уже пройденные ветви.
        if len(hit_b) < br_target:
            hit_roots = [r for r in roots if r in hit_f]
            prev_hit = _bfs_tree(hit_roots, _subgraph(graph, hit_f | hit_b))
            depth = {}
            cands = []
            for br in sorted(tree.owner, key=_id_key):
                if br not in hit_b and tree.owner[br] in hit_f:
                    cands.append(br)
            rng.shuffle(cands)
            for br in cands:
                depth[br] = len(tree.path_down(br))
            cands.sort(key=depth.get)
            for br in cands:
                if len(hit_b) >= br_target:
                    break
                if br in hit_b:
                    continue
                fn = tree.owner[br]
                chain = (_path_to(prev_hit, fn) or [fn]) + tree.path_down(br)
                force(chain, set(hit_b))
                covered_branches.add(br)
                fix_runs += 1

    # Добор связей вызовов: только между уже пройденными узлами (покрытие
    # функций и ветвей не меняется). Цепочка — путь до функции-владельца
    # по пройденным узлам, ветви до узла-вызывающего, вызываемая функция.
    call_edges = tree.call_edges()
    hit_calls = sink.hit_calls
    eligible = [(p, c) for p, c in call_edges
                if c in hit_f and (p in hit_f or p in hit_b)]
    elig_set = set(eligible)
    calls_target = _target(cfg.coverage_calls, len(eligible))
    n_calls = len(elig_set & hit_calls)
    if n_calls < calls_target:
        hit_roots = [r for r in roots if r in hit_f]
        prev_hit = _bfs_tree(hit_roots, _subgraph(graph, hit_f | hit_b))
        cands = [e for e in eligible if e not in hit_calls]
        rng.shuffle(cands)
        pool = set(hit_b)
        for p, c in cands:
            if n_calls >= calls_target:
                break
            if (p, c) in hit_calls:
                continue
            fn = tree.owner.get(p, p)
            chain = _path_to(prev_hit, fn) or [fn]
            if p in tree.owner:
                chain = chain + tree.path_down(p)
            _emit_force_run(chain + [c], sink, tree, pool, cfg, rng, key)
            fix_runs += 1
            n_calls = len(elig_set & hit_calls)

    # Ветви, не привязанные сервером ни к одной функции (эксперимент):
    # отдельные прогоны вне функций в конце трассы.
    unbound_hit = 0
    if cfg.unbound_branches and tree.unbound_ids:
        n = _target(cfg.coverage_branches, tree.unbound)
        picked = set(rng.sample(tree.unbound_ids, n))
        for br in tree.unbound_ids:
            if br in picked:
                sink.emit(br, "b", "i")
                sink.emit(br, "b", "o")
                unbound_hit += 1

    sink.flush()
    fset = set(fn_ids)
    fo_pairs = {(f, c) for f, v in static.fo_rel.items() if f in fset
                for c in v if c in fset}
    all_branches = static.branch_ids
    bb_hit = expected_blocks(static, hit_f, hit_b)
    bb_max = expected_blocks(static, fset, all_branches)
    stats = {
        "functions_total": total_f,
        "functions_target": fn_target,
        "functions_covered": len(hit_f),
        "functions_selected": len(covered),
        "branches_total": total_b,
        "branches_target": br_target,
        "branches_covered": len(hit_b) - unbound_hit,
        "branches_server": tree.server,
        "branches_unbound": tree.unbound,
        "branches_unbound_covered": unbound_hit,
        "calls_total": len(call_edges),
        "calls_eligible": len(eligible),
        "calls_target": calls_target,
        "calls_covered": sum(1 for e in call_edges if e in hit_calls),
        "fo_rel_total": len(fo_pairs),
        "fo_rel_covered": len(fo_pairs & sink.hit_fo),
        "bb_total": len(static.blocks),
        "bb_covered": len(bb_hit),
        "bb_ceiling": len(bb_max),
        "coverage_functions": (float(len(hit_f)) / total_f) if total_f else 0.0,
        "coverage_branches": (float(len(hit_b) - unbound_hit) / total_b) if total_b else 0.0,
        "coverage_calls": (float(n_calls) / len(eligible)) if eligible else 0.0,
        "coverage_branches_server": (float(len(hit_b)) / tree.server) if tree.server else 0.0,
        "coverage_bb": (float(len(bb_hit)) / len(static.blocks)) if static.blocks else 0.0,
        "events": sink.count,
        "target_events": cfg.target_events,
        "runs": runs_done,
        "fixup_runs": fix_runs,
        "unreachable_functions": unreachable,
        "side_functions": len(side),
        "budget_hit": budget_hit,
        "undefined_calls": tree.undefined_calls,
        "unknown_relations": tree.unknown,
        "duplicate_branches": tree.duplicate,
        "roots": len(roots),
        "seed": cfg.seed,
        "seed_source": cfg.seed_source,
    }
    return stats


def generate_trace(static, cfg):
    """Трасса в памяти: (lines, stats), lines — строки без перевода строки.

    Для малых трасс (тесты, эксперименты); в файл — write_trace.
    """
    sink = _TraceSink()
    stats = _generate(static, cfg, sink)
    return sink.lines, stats


class TraceSelfCheckError(RuntimeError):
    """Сгенерированная трасса не прошла самопроверку — баг генератора."""

    def __init__(self, errors, error_count):
        super().__init__("трасса не прошла самопроверку: {} ошибок".format(error_count))
        self.errors = errors
        self.error_count = error_count


def write_trace(static, cfg, path):
    """Потоковая генерация trace.log в path с самопроверкой на лету.

    Трасса в памяти не накапливается. Запись атомарная: path.tmp + os.replace,
    и только если трасса непуста и самопроверка (стек, формат, id по таблицам
    static) прошла; иначе прежний path не тронут, .tmp удалён.
    Возвращает stats. Ошибки: ValueError — неверный cfg; AkvsDataError —
    пустая трасса; TraceSelfCheckError — баг генератора; OSError — запись.
    """
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    tmp = path + ".tmp"
    validator = TraceValidator(set(static.fn_ids), static.branch_ids, max_errors=20,
                               allow_top_branches=cfg.unbound_branches)
    try:
        with open(tmp, "w", encoding="utf-8", newline="\n") as f:
            sink = _TraceSink(stream=f, validator=validator)
            stats = _generate(static, cfg, sink)
        errors = validator.finish()
        if not stats["events"]:
            raise AkvsDataError("трасса пуста (нет функций для трассировки)")
        if errors:
            raise TraceSelfCheckError(errors, validator.error_count)
        os.replace(tmp, path)
        return stats
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass


# =============================================================================
# ВАЛИДАЦИЯ
# =============================================================================
def _iter_trace(path):
    """Строки трассы по одной (без накопления файла в памяти)."""
    with open(path, "r", encoding="utf-8-sig") as f:
        for ln in f:
            yield ln.rstrip("\r\n")


class TraceValidator(object):
    """Потоковая стековая проверка трассы (feed по строке, затем finish).

    Проверяет: грамматику строк; баланс i/o (выход закрывает вершину стека
    с тем же id и типом); ветви только внутри спана функции; при переданных
    fn_ids/br_ids — принадлежность id статическим таблицам.
    allow_top_branches — ветвь вне функции допустима (GenConfig.unbound_branches).
    max_errors — сколько текстов ошибок хранить (error_count считает все).
    """

    def __init__(self, fn_ids=None, br_ids=None, max_errors=None, allow_top_branches=False):
        self.allow_top_branches = allow_top_branches
        self.fset = set(fn_ids) if fn_ids is not None else None
        self.bset = set(br_ids) if br_ids is not None else None
        self.max_errors = max_errors
        self.stack = []
        self.f_open = 0
        self.lineno = 0
        self.errors = []
        self.error_count = 0

    def _err(self, msg):
        self.error_count += 1
        if self.max_errors is None or len(self.errors) < self.max_errors:
            self.errors.append(msg)

    def feed(self, ln):
        m = LINE_RE.match(ln)
        if not m:
            self.lineno += 1
            self._err("строка {}: неверный формат: {!r}".format(self.lineno, ln))
            return
        self.feed_parts(m.group(1), m.group(2), m.group(3))

    def feed_parts(self, obj, kind, io):
        self.lineno += 1
        lineno = self.lineno
        if kind == "f" and self.fset is not None and obj not in self.fset:
            self._err("строка {}: функция {} отсутствует в fo.js".format(lineno, obj))
        if kind == "b" and self.bset is not None and obj not in self.bset:
            self._err("строка {}: ветвь {} отсутствует в fo_branch_rel.js".format(lineno, obj))
        stack = self.stack
        if io == "i":
            if kind == "b" and not self.f_open and not self.allow_top_branches:
                self._err("строка {}: ветвь {} вне спана функции".format(lineno, obj))
            stack.append((kind, obj))
            if kind == "f":
                self.f_open += 1
        else:
            if not stack:
                self._err("строка {}: выход {}:{} без входа".format(lineno, obj, kind))
            else:
                tk, to = stack.pop()
                if tk == "f":
                    self.f_open -= 1
                if tk != kind or to != obj:
                    self._err(
                        "строка {}: выход {}:{} закрывает {}:{} — "
                        "несбалансированная вложенность".format(lineno, obj, kind, to, tk))

    def finish(self):
        if self.stack:
            self._err("конец файла: {} незакрытых входов (стек не пуст)".format(
                len(self.stack)))
            self.stack = []
        return self.errors


def validate_trace(lines, fn_ids=None, br_ids=None, allow_top_branches=False):
    """Стековая проверка трассы (lines — любой итерируемый объект строк).
    Возвращает список ошибок (пустой = ок)."""
    v = TraceValidator(fn_ids, br_ids, allow_top_branches=allow_top_branches)
    for ln in lines:
        v.feed(ln)
    return v.finish()


def validate_file(path, static=None, max_errors=50, allow_top_branches=False):
    """Потоковая проверка файла трассы (со static — ещё и по таблицам id).

    Возвращает завершённый TraceValidator: errors (до max_errors текстов),
    error_count (все), lineno (число строк).
    """
    v = TraceValidator(static.fn_ids if static else None,
                       static.branch_ids if static else None, max_errors=max_errors,
                       allow_top_branches=allow_top_branches)
    for ln in _iter_trace(path):
        v.feed(ln)
    v.finish()
    return v


if __name__ == "__main__":
    print("Это библиотека. Используйте: python3 scripts/akvs-trace.py --help")
