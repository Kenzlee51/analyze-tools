#!/usr/bin/env python3
"""
trace_gen.py — детерминированный генератор трассы динамического этапа АК-ВС.

Замена lib/akvs/dyn.py. Отличия от dyn.py:

  - воспроизводимость: один seed -> побайтно одинаковая трасса; seed=None —
    случайный seed на запуск (фактический пишется в config/stats);
  - стековая дисциплина по построению: каждый вход f:i закрывается своим
    f:o, ветви вложены в спан функции-владельца (dyn.py писал «звёздочки»
    из статического списка связей);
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
  - за один вызов функция проходит лишь подмножество своих ветвей
    (branch_take), а не все сразу: взаимоисключающие ветви не встречаются
    в одном спане систематически, как у реального выполнения;
  - точки входа (корни графа вызовов) покрываются с вероятностью
    root_coverage (по умолчанию 1.0 — как при реальном запуске);
  - вызовы функций без определения (id есть в fo_rel.js, но нет в fo.js)
    в трассу не попадают: датчики ставятся только на определённые ФО;
  - потоковая генерация: события уходят в _TraceSink (файл кусками), трасса
    целиком в памяти не держится; целевой объём — target_events.

Формат строк трассы (как у dyn.py, сервер его принимает):

    <файл>:<строка>:<f|b>:<i|o>      например 12:34:f:i

Модуль — библиотека; CLI — scripts/akvs-trace.py. Интерфейс:

    load_static(dir) -> StaticData        чтение fo.js / fo_rel.js / fo_branch_rel.js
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


GENERATOR_VERSION = "3"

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
    s2 = re.sub(r",(\s*[}\]])", r"\1", s)
    try:
        return json.loads(s2)
    except ValueError as e:
        raise AkvsDataError("{}: не удалось разобрать данные как JSON: {}".format(source, e))


def _load_functions(path):
    """Список id функций из fo.js (порядок файла, без дубликатов).

    Сначала пробуем структурный разбор (список или объект с id в ключах),
    при неудаче — выборку id regex'ом, как делал dyn.py.
    """
    text = _read_text(path)
    try:
        data = _loads_jsonish(_strip_assignment(text), path)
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
        data = _loads_jsonish(_strip_assignment(text), path)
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


@dataclass
class StaticData:
    """Выгрузка статического этапа: всё, что генератору нужно знать о проекте.

    fn_ids     — id функций из fo.js (порядок файла, без дубликатов);
    fo_rel     — {caller: [callee, ...]} из fo_rel.js ({} — файла нет);
    branch_map — {функция: [ветвь, ...]} из fo_branch_rel.js ({} — файла нет);
    warnings   — что не нашлось при загрузке (для вывода пользователю).
    """
    fn_ids: list
    fo_rel: dict = field(default_factory=dict)
    branch_map: dict = field(default_factory=dict)
    warnings: list = field(default_factory=list)

    @property
    def branch_ids(self):
        return {b for v in self.branch_map.values() for b in v}


def load_static(static_dir):
    """Читает fo.js / fo_rel.js / fo_branch_rel.js из каталога статики.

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
    runs: int = _p(5, "сценарных прогонов (если не задан --target-events)", "pos")
    max_depth: int = _p(64, "предохранитель вложенности вызовов", "pos")
    max_repeats: int = _p(4, "макс. повторов ветви за вызов функции (циклы)", "pos")
    child_skip: float = _p(0.25, "вероятность пропуска вызова в конкретном прогоне")
    call_in_branch: float = _p(0.3, "вероятность вызова внутри предшествующей ветви")
    loop_repeat: float = _p(0.35, "вероятность повторного срабатывания ветви")
    branch_take: float = _p(0.5, "доля ветвей функции за один её вызов")
    root_coverage: float = _p(1.0, "покрытие точек входа 0..1")
    depth_decay: float = _p(0.97, "затухание покрытия с глубиной вызова")
    max_recursion: int = _p(1, "повторных входов функции, уже стоящей в стеке", "nonneg")
    max_events: int = _p(1000000, "бюджет (потолок) событий сценарных прогонов; "
                                  "добор покрытия в него не входит", "pos")
    target_events: int = _p(0, "целевой объём трассы в событиях; 0 — по --runs", "nonneg")
    rare_penalty: float = _p(0.3, "штраф покрытию редко вызываемых функций")
    error_penalty: float = _p(0.5, "штраф покрытию боковых веток-обработчиков")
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


def _normalize_branch_map(fn_ids, branch_map):
    """Ветви только известных функций, каждая ветвь — у одного владельца.

    Ветви ключей, которых нет в fo.js, в трассу попасть не могут (нет спана
    функции-владельца) и в знаменатель покрытия не идут. Ветвь, указанная у
    нескольких функций, остаётся у первой по порядку fo.js. Список ветвей
    функции упорядочен по <файл>:<строка> (порядок текста программы).
    Возвращает (map, orphan_branches, duplicate_branches).
    """
    known = set(fn_ids)
    out = {}
    seen = set()
    dup = 0
    for fn in fn_ids:
        lst = []
        for br in branch_map.get(fn, ()):
            if br in seen:
                dup += 1
                continue
            seen.add(br)
            lst.append(br)
        if lst:
            lst.sort(key=_id_key)
            out[fn] = lst
    orphan = 0
    for k, v in branch_map.items():
        if k not in known:
            orphan += len(v)
    return out, orphan, dup


def _build_graph(fn_ids, fo_rel):
    """Граф вызовов по известным функциям.

    Возвращает (children, roots, undefined_calls):
      children  — {caller: [callee, ...]} только по id из fo.js;
      roots     — функции, которых никто не вызывает (точки входа);
      undefined_calls — вызовы id, которых нет в fo.js (неопределённые ФО:
                        датчики на них не ставятся, в трассу не попадают).
    """
    known = set(fn_ids)
    children = {}
    undefined_calls = 0
    for caller in fn_ids:
        callees = fo_rel.get(caller)
        if not callees:
            continue
        lst = []
        for c in callees:
            if c in known:
                if c not in lst:
                    lst.append(c)
            else:
                undefined_calls += 1
        children[caller] = lst
    called = set()
    for lst in children.values():
        called.update(lst)
    roots = [f for f in fn_ids if f not in called]
    if not roots:
        # граф — один сплошной цикл: условно считаем входом первую функцию
        roots = [fn_ids[0]]
    return children, roots, undefined_calls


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
                   root_p=1.0):
    """Множество покрытых функций: графовое исключение до цели target.

    Точки входа покрываются с вероятностью root_p (хотя бы одна — всегда);
    покрытым становится всё достижимое из них. Затем, пока покрытых больше
    target, исключаются функции, которые не доминируют ни над одной
    покрытой (лист дерева доминаторов): исключение такой функции не
    отрезает от точек входа никакую другую покрытую — функция, являющаяся
    единственным путём / единственным вызывающим покрытой, не исключается.
    Кандидаты выбираются взвешенно (weights: глубокие, редкие, боковые —
    чаще). Исключение идёт пачками с пересчётом доминаторов; пачка, после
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


def _choose_branches(covered, branch_map, target, rng, weights):
    """Начальный набор покрытых ветвей (только покрытых функций).

    Если ветвей покрытых функций больше цели target, лишние исключаются
    взвешенно по весу функции-владельца: ветви глубоких, редких и боковых
    (обработка ошибок) функций — чаще, магистрального потока — реже.
    """
    cands = []
    bw = {}
    for fn in sorted(covered, key=_id_key):
        w = weights.get(fn, 1.0)
        for br in branch_map.get(fn, ()):
            cands.append(br)
            bw[br] = w
    if len(cands) <= target:
        return set(cands)
    ranked = _weighted_order(cands, bw, rng)
    return set(ranked[len(cands) - target:])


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

    def emit(self, obj, kind, io):
        ln = obj + ":" + kind + ":" + io
        self.count += 1
        if io == "i":
            if kind == "f":
                self.hit_f.add(obj)
            else:
                self.hit_b.add(obj)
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


def _next_call(events, start):
    for j in range(start, len(events)):
        if events[j][2] == "call":
            return j
    return None


def _sample_branches(fn, covered_branches, branch_map, cfg, rng):
    """Ветви одного вызова функции: случайное подмножество покрытых.

    Реальный вызов проходит один путь, а не все ветви сразу, поэтому за раз
    берётся каждая ветвь с вероятностью branch_take (взаимоисключающие ветви
    систематически не встречаются в одном спане). Если функция имеет
    покрытые ветви, хотя бы одна выбирается всегда (какой-то путь да берётся).
    Возвращает set; порядок эмиссии — по <файл>:<строка>.
    """
    cands = [br for br in branch_map.get(fn, ()) if br in covered_branches]
    if not cands:
        return set()
    chosen = set()
    for br in cands:
        if rng.random() < cfg.branch_take:
            chosen.add(br)
    if not chosen:
        chosen.add(cands[rng.randrange(len(cands))])
    return chosen


def _emit_call(ch, depth, ctx):
    """Вызов ребёнка с предохранителями.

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
        _emit_span(ch, depth + 1, ctx)
    finally:
        if n:
            active[ch] = n
        else:
            del active[ch]


def _emit_span(fn, depth, ctx):
    """Спан функции: f:i, ветви и вызовы детей по <файл>:<строка>, f:o.

    Часть вызовов уходит внутрь предшествующей ветви (call_in_branch) — как
    при реальном выполнении, когда вызов находится в теле if/цикла; порядок
    по строкам при этом сохраняется (вызов идёт сразу после b:i).
    """
    sink = ctx["sink"]
    rng = ctx["rng"]
    cfg = ctx["cfg"]
    key = ctx["key"]
    children = ctx["children"]
    covered = ctx["covered"]
    branch_map = ctx["branch_map"]
    covered_branches = ctx["covered_branches"]

    sink.emit(fn, "f", "i")
    events = []
    sampled = _sample_branches(fn, covered_branches, branch_map, cfg, rng)
    for br in branch_map.get(fn, ()):
        if br in sampled:
            reps = 1
            while reps < cfg.max_repeats and rng.random() < cfg.loop_repeat:
                reps += 1
            events.append((key[br], 0, "br", br, reps))
    for ch in children.get(fn, ()):
        if ch in covered and rng.random() >= cfg.child_skip:
            events.append((key[ch], 1, "call", ch, 1))
    events.sort()

    i = 0
    while i < len(events):
        _k, _o, kind, obj, reps = events[i]
        if kind == "br":
            for _ in range(reps):
                sink.emit(obj, "b", "i")
                j = _next_call(events, i + 1)
                if j == i + 1 and rng.random() < cfg.call_in_branch:
                    call_ev = events.pop(j)
                    _emit_call(call_ev[3], depth, ctx)
                sink.emit(obj, "b", "o")
        else:
            _emit_call(obj, depth, ctx)
        i += 1
    sink.emit(fn, "f", "o")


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


def _emit_force_run(chain, force_branches, sink, branch_map, covered_branches,
                    cfg, rng, key):
    """Принудительный прогон по цепочке вызовов (добор покрытия).

    Итеративно (цепочка может быть длинной): спаны вложены друг в друга.
    В каждом спане — случайное подмножество ветвей из covered_branches (как
    обычный вызов), плюс принудительно добираемые. Порядок по
    <файл>:<строка>: ветви выше следующего вызова цепочки идут до него,
    ниже — после его f:o.
    """
    fb = set(force_branches)
    tails = []
    for idx, fn in enumerate(chain):
        sink.emit(fn, "f", "i")
        chosen = _sample_branches(fn, covered_branches, branch_map, cfg, rng)
        chosen |= fb
        nxt = key[chain[idx + 1]] if idx + 1 < len(chain) else None
        post = []
        for br in branch_map.get(fn, ()):
            if br in chosen:
                if nxt is not None and key[br] > nxt:
                    post.append(br)
                else:
                    sink.emit(br, "b", "i")
                    sink.emit(br, "b", "o")
        tails.append(post)
    for idx in range(len(chain) - 1, -1, -1):
        for br in tails[idx]:
            sink.emit(br, "b", "i")
            sink.emit(br, "b", "o")
        sink.emit(chain[idx], "f", "o")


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
    fo_rel = static.fo_rel
    branch_map, orphan_b, dup_b = _normalize_branch_map(fn_ids, static.branch_map)
    key = {}
    for f in fn_ids:
        key[f] = _id_key(f)
    for lst in branch_map.values():
        for br in lst:
            key[br] = _id_key(br)
    total_f = len(fn_ids)
    total_b = sum(len(v) for v in branch_map.values())
    fn_target = _target(cfg.coverage_functions, total_f)
    br_target = _target(cfg.coverage_branches, total_b)
    children, roots, undefined_calls = _build_graph(fn_ids, fo_rel)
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
        covered, covered_roots = _select_covered(fn_ids, roots, children,
                                                fn_target, rng, weights,
                                                root_p=cfg.root_coverage)
        covered_branches = _choose_branches(covered, branch_map, br_target,
                                           rng, weights)
        ctx = {"sink": sink, "rng": rng, "cfg": cfg, "key": key,
               "children": children, "covered": covered,
               "branch_map": branch_map,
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
            _emit_span(root, 0, ctx)
            del ctx["active"][root]
            runs_done += 1
        budget_hit = ctx["budget_hit"]

        def force(chain, fbr, cov_br):
            _emit_force_run(chain, fbr, sink, branch_map, cov_br, cfg, rng, key)

        # Точки входа покрываются всегда (root_coverage), независимо от цели:
        # реальный запуск выполняет все точки входа, даже если целевое
        # покрытие функций уже набрано без них.
        for r0 in covered_roots:
            if r0 not in hit_f:
                force([r0], (), covered_branches)
                fix_runs += 1

        # Добор покрытия функций. Сначала — выбранные покрытыми, но не
        # попавшие в сценарные прогоны (child_skip, бюджет): путь только по
        # покрытым функциям, графовый выбор не нарушается.
        if len(hit_f) < fn_target:
            prev_cov = _bfs_tree(covered_roots, _subgraph(children, covered))
            missing = [f for f in fn_ids if f in covered and f not in hit_f]
            rng.shuffle(missing)
            for fn in missing:
                if len(hit_f) >= fn_target:
                    break
                if fn in hit_f:
                    continue
                chain = _path_to(prev_cov, fn)
                if chain is None:
                    continue
                force(chain, (), covered_branches)
                fix_runs += 1

        # Если и этого мало (root_coverage < 1, недостижимые) — по полному
        # графу. Сначала функции, чья цепочка не перескакивает цель; затем
        # остальные в порядке возрастания числа новых функций в цепочке
        # (минимальный перелёт).
        if len(hit_f) < fn_target:
            prev = _bfs_tree(roots, children)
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
                new = sum(1 for x in chain if x not in hit_f)
                if new > fn_target - len(hit_f):
                    deferred.append((new, fn, chain))
                    continue
                force(chain, (), covered_branches)
                fix_runs += 1
            deferred.sort(key=lambda t: t[0])
            for _new, fn, chain in deferred:
                if len(hit_f) >= fn_target:
                    break
                if fn in hit_f:
                    continue
                force(chain, (), covered_branches)
                fix_runs += 1

        # Добор покрытия ветвей: путь строится только по уже покрытым
        # функциям (покрытие функций не меняется), в спанах берутся только
        # уже покрытые ветви + добираемая — ровно +1 ветвь за прогон.
        if len(hit_b) < br_target:
            hit_roots = [r for r in roots if r in hit_f]
            prev_hit = _bfs_tree(hit_roots, _subgraph(children, hit_f))
            cands = []
            for fn in fn_ids:
                if fn not in hit_f:
                    continue
                for br in branch_map.get(fn, ()):
                    if br not in hit_b:
                        cands.append((fn, br))
            rng.shuffle(cands)
            for fn, br in cands:
                if len(hit_b) >= br_target:
                    break
                chain = _path_to(prev_hit, fn) or [fn]
                force(chain, (br,), set(hit_b))
                covered_branches.add(br)
                fix_runs += 1

    sink.flush()
    stats = {
        "functions_total": total_f,
        "functions_target": fn_target,
        "functions_covered": len(hit_f),
        "functions_selected": len(covered),
        "branches_total": total_b,
        "branches_target": br_target,
        "branches_covered": len(hit_b),
        "coverage_functions": (float(len(hit_f)) / total_f) if total_f else 0.0,
        "coverage_branches": (float(len(hit_b)) / total_b) if total_b else 0.0,
        "events": sink.count,
        "target_events": cfg.target_events,
        "runs": runs_done,
        "fixup_runs": fix_runs,
        "unreachable_functions": unreachable,
        "side_functions": len(side),
        "budget_hit": budget_hit,
        "undefined_calls": undefined_calls,
        "orphan_branches": orphan_b,
        "duplicate_branches": dup_b,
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
    validator = TraceValidator(set(static.fn_ids), static.branch_ids, max_errors=20)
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
    max_errors — сколько текстов ошибок хранить (error_count считает все).
    """

    def __init__(self, fn_ids=None, br_ids=None, max_errors=None):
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
            if kind == "b" and not self.f_open:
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


def validate_trace(lines, fn_ids=None, br_ids=None):
    """Стековая проверка трассы (lines — любой итерируемый объект строк).
    Возвращает список ошибок (пустой = ок)."""
    v = TraceValidator(fn_ids, br_ids)
    for ln in lines:
        v.feed(ln)
    return v.finish()


def validate_file(path, static=None, max_errors=50):
    """Потоковая проверка файла трассы (со static — ещё и по таблицам id).

    Возвращает завершённый TraceValidator: errors (до max_errors текстов),
    error_count (все), lineno (число строк).
    """
    v = TraceValidator(static.fn_ids if static else None,
                       static.branch_ids if static else None, max_errors=max_errors)
    for ln in _iter_trace(path):
        v.feed(ln)
    v.finish()
    return v


if __name__ == "__main__":
    print("Это библиотека. Используйте: python3 scripts/akvs-trace.py --help")
