#!/usr/bin/env python3
import os
import re
import sys
import json
import shutil
import fnmatch
import shlex
import subprocess
import argparse
from collections import Counter
from pathlib import Path

CONFIG_DIR = 'configs'
FAKE_DIR = 'fake_includes'
# Заглушки из skip_includes: этот каталог идёт первым в -I
# и перекрывает настоящие заголовки
FORCED_FAKE_DIR = 'fake_includes_forced'

# Каталог, где физически лежит adapt.py
# (при запуске через симлинк из work-tmp — lib/adapt-pvs)
SCRIPT_DIR = Path(__file__).resolve().parent

# Расширения сравниваются без учёта регистра
SOURCE_SUFFIXES = ('.c', '.cpp', '.cc', '.cxx')
HEADER_SUFFIXES = ('.h', '.hpp', '.hxx')
CPP_SUFFIXES = ('.cpp', '.cc', '.cxx')
# Расширения, по которым gcc сам правильно определяет язык.
# Для остальных (например, MAIN.C — для gcc это C++) язык задаётся явно.
GCC_KNOWN_SUFFIXES = ('.c', '.cpp', '.cc', '.cxx')

# Код возврата, когда в проекте нет исходников C/C++
EXIT_NO_SOURCES = 3

# Компиляторы встраиваемых систем: их заголовки не ставятся через apt,
# поэтому совет установить dev-пакеты для них бессмыслен
EMBEDDED_COMPILERS = {'keil', 'keil_c166', 'iar', 'armcc', 'watcom',
                      'borland'}

# Диалект Keil C166/C51 (16/8-битные МК): ключевые слова far, bit, sbit,
# sdata и т.п. заменяются обычным C через configs/keil_c166.json,
# а 'interrupt N' / 'using RB' после заголовка функции затираются
# пробелами в копии исходников (номера строк и колонок сохраняются).
KEIL_C166 = 'keil_c166'
KEIL_C166_HINT_RE = re.compile(
    r'^[ \t]*sbit[ \t]+\w+[ \t]*='
    r'|\)[ \t]*interrupt[ \t]+\w'
    r'|\b(?:sdata|bdata|xhuge)\b'
    r'|#[ \t]*include[ \t]*[<"]reg1[0-9]{2}',
    re.MULTILINE | re.IGNORECASE)
# Только сами 'interrupt X', 'interrupt X = N' и 'using RB' — без захвата
# комментариев между заголовком функции и '{'
KEIL_FUNC_EXT_RE = re.compile(
    r'(\)\s*)'
    r'((?:(?:interrupt|using)\s+\w+(?:\s*=\s*\w+)?[ \t]*)+)')
# Куда копируются исходники для правки, если --root не симлинк
# (обёртка pvs-adapt.py всегда передаёт симлинк src)
PATCHED_ROOT = 'src_keil_patched'

# Макросы, которые имеют смысл только для C++
# и не должны попадать в -D для .c файлов
CPP_ONLY_MACROS = {'__cplusplus'}

# #ifndef X / #if !defined(X), за которым (через пустые строки
# или //-комментарии) идёт #define X: include guard или значение
# по умолчанию. Задавать такой макрос через -D нельзя — это выключает
# тело заголовка или подменяет значение, которое задаёт сам проект.
_SKIP_LINES = r'(?:[ \t]*(?://[^\n]*)?\r?\n)*'
GUARD_RE = re.compile(
    r'^[ \t]*#[ \t]*'
    r'(?:ifndef[ \t]+(\w+)'
    r'|if[ \t]*![ \t]*defined[ \t]*\(?[ \t]*(\w+)[ \t]*\)?)'
    r'[^\n]*\n'
    + _SKIP_LINES
    + r'[ \t]*#[ \t]*define[ \t]+(\w+)\b',
    re.MULTILINE)
IFDEF_RE = re.compile(r'^[ \t]*#[ \t]*if(?:n)?def[ \t]+(\w+)', re.MULTILINE)


def config_path(name):
    """configs/<name> из текущего каталога, иначе — рядом со скриптом."""
    p = Path(CONFIG_DIR) / name
    if p.exists():
        return p
    p = SCRIPT_DIR / CONFIG_DIR / name
    if p.exists():
        return p
    return None


def load_config(compiler_name):
    path = config_path(f'{compiler_name}.json')
    if path:
        with open(path) as f:
            return json.load(f)
    return {"defines": [], "include_fake_paths": [], "skip_includes": []}


def load_package_map():
    path = config_path('package_map.json')
    if path:
        with open(path) as f:
            return json.load(f)
    return {}


def get_system_include_paths():
    cmd = ['gcc', '-v', '-E', '-x', 'c++', os.devnull]
    try:
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                                stderr=subprocess.PIPE,
                                universal_newlines=True)
    except OSError as e:
        print("WARNING: не удалось запустить gcc ({}); "
              "системные include-пути неизвестны.".format(e))
        return []
    output = proc.communicate()[1]
    paths = []
    in_include = False
    for line in output.splitlines():
        if line.startswith('#include <...>'):
            in_include = True
        elif in_include and line.startswith(' '):
            paths.append(line.strip())
        elif in_include and not line.startswith(' '):
            in_include = False
    return paths


def iter_files(root, suffixes):
    """Файлы с указанными расширениями без учёта регистра:
    код под Windows (Keil и т.п.) часто содержит MAIN.C, MAIN.H."""
    for f in sorted(Path(root).rglob('*')):
        if f.suffix.lower() in suffixes and f.is_file():
            yield f


def extension_stats(root, limit=10):
    """Самые частые расширения файлов — для диагностики пустых проектов."""
    counter = Counter(f.suffix.lower() or '<без расширения>'
                      for f in Path(root).rglob('*') if f.is_file())
    return counter.most_common(limit)


def read_text(path):
    with open(path, 'r', errors='ignore') as fp:
        return fp.read()


def collect_all_includes(root):
    includes = []
    for f in iter_files(root, SOURCE_SUFFIXES + HEADER_SUFFIXES):
        with open(f, 'r', errors='ignore') as fp:
            for line in fp:
                m = re.search(r'#include\s*[<"]([^>"]+)[>"]', line)
                if m:
                    name = m.group(1)
                    if '<' in line and '>' in line:
                        typ = 'system'
                    else:
                        typ = 'local'
                    includes.append((name, typ, str(f)))
    return includes


def matches_any(name, patterns):
    base = os.path.basename(name)
    return any(fnmatch.fnmatch(name, p) or fnmatch.fnmatch(base, p)
               for p in patterns)


_LISTDIR_CACHE = {}


def _entries_ci(directory):
    """Содержимое каталога: имя в нижнем регистре -> настоящее имя."""
    if directory not in _LISTDIR_CACHE:
        try:
            entries = sorted(os.listdir(directory))
        except OSError:
            entries = []
        mapping = {}
        for e in entries:
            mapping.setdefault(e.lower(), e)
        _LISTDIR_CACHE[directory] = mapping
    return _LISTDIR_CACHE[directory]


def normalize_include(name):
    """'.\\dir\\File.h' -> 'dir/File.h' (пути в стиле Windows)."""
    norm = name.replace('\\', '/')
    while norm.startswith('./'):
        norm = norm[2:]
    return norm


def resolve_ci(base, rel):
    """Ищет base/rel без учёта регистра. Возвращает путь или None."""
    cur = base
    for part in rel.split('/'):
        if part in ('', '.'):
            continue
        if part == '..':
            cur = os.path.join(cur, part)
            continue
        exact = os.path.join(cur, part)
        if os.path.exists(exact):
            cur = exact
            continue
        real = _entries_ci(cur).get(part.lower())
        if real is None:
            return None
        cur = os.path.join(cur, real)
    return cur if os.path.isfile(cur) else None


def find_alias_target(name, src_file, include_dirs):
    """Настоящий файл для include, который на Linux не находится только
    из-за регистра букв или обратных слэшей. Иначе None."""
    norm = normalize_include(name)
    for base in [os.path.dirname(src_file)] + list(include_dirs):
        target = resolve_ci(base, norm)
        if target:
            return target
    return None


def is_found_exactly(name, typ, src_file, include_dirs, system_paths):
    dirs = list(include_dirs)
    if typ == 'system':
        dirs = list(system_paths) + dirs
    else:
        dirs = [os.path.dirname(src_file)] + dirs
    return any(os.path.exists(os.path.join(d, name)) for d in dirs)


def find_missing_includes(includes, include_dirs, system_paths,
                          skip_patterns=()):
    """Возвращает (missing, aliases): missing — {имя: тип} заголовков,
    которых нет; aliases — {имя: настоящий путь} для заголовков,
    найденных только без учёта регистра / с заменой '\\' на '/'."""
    missing = {}
    aliases = {}
    for name, typ, src_file in includes:
        if name in missing or name in aliases:
            continue
        if skip_patterns and matches_any(name, skip_patterns):
            # для них создаётся принудительная заглушка, искать не нужно
            continue
        if is_found_exactly(name, typ, src_file, include_dirs,
                            system_paths):
            continue
        target = find_alias_target(name, src_file, include_dirs)
        if target:
            aliases[name] = target
        else:
            missing[name] = typ
    return missing, aliases


def is_safe_fake_name(name):
    """Имя можно создать внутри каталога заглушек, не выходя за его
    пределы. Обратные слэши на Linux — часть имени файла, не путь."""
    return not name.startswith('/') and '..' not in name.split('/')


def create_fake_headers(names, fake_dir, label="fake"):
    Path(fake_dir).mkdir(exist_ok=True)
    created = set()
    for name in names:
        if name in created:
            continue
        if not is_safe_fake_name(name):
            continue
        fake_path = Path(fake_dir) / name
        fake_path.parent.mkdir(parents=True, exist_ok=True)
        fake_path.touch()
        created.add(name)
        print("Created {}: {}".format(label, fake_path))
    return created


def create_aliases(aliases, fake_dir):
    """Симлинки с именем из #include на настоящие файлы: так gcc
    находит MAIN.H по '#include "main.h"' и
    mkcp_by_rs485/x.h по '#include ".\\mkcp_by_rs485\\x.h"'."""
    Path(fake_dir).mkdir(exist_ok=True)
    for name, target in sorted(aliases.items()):
        if not is_safe_fake_name(name):
            continue
        link = Path(fake_dir) / name
        link.parent.mkdir(parents=True, exist_ok=True)
        if link.is_symlink() or link.exists():
            link.unlink()
        try:
            os.symlink(os.path.abspath(target), str(link))
        except OSError:
            # ФС или права не позволяют симлинки — копируем содержимое
            shutil.copyfile(target, str(link))
        print("Created alias: {} -> {}".format(link, target))


def detect_required_defines_legacy(root):
    """Старый алгоритм (--legacy-defines): все макросы из #ifdef/#ifndef
    и слова из #error."""
    stop_words = ['error', 'You', 'must', 'use', 'compatible', 'processor']
    macros = set()
    for f in iter_files(root, SOURCE_SUFFIXES + HEADER_SUFFIXES):
        with open(f, 'r', errors='ignore') as fp:
            for line in fp:
                m = re.search(r'#ifdef\s+(\w+)', line)
                if m:
                    macros.add(m.group(1))
                m = re.search(r'#ifndef\s+(\w+)', line)
                if m:
                    macros.add(m.group(1))
                if '#error' in line:
                    words = re.findall(r'\b[A-Z_][A-Z0-9_]*\b', line)
                    for w in words:
                        if w not in stop_words:
                            macros.add(w)
    return macros


def detect_required_defines(root):
    """Макросы из #ifdef/#ifndef, кроме include guards / значений
    по умолчанию и зарезервированных имён с '__' (их задаёт компилятор
    или конфиг)."""
    macros = set()
    guards = set()
    for f in iter_files(root, SOURCE_SUFFIXES + HEADER_SUFFIXES):
        text = read_text(f)
        macros.update(IFDEF_RE.findall(text))
        for m in GUARD_RE.finditer(text):
            tested = m.group(1) or m.group(2)
            if tested == m.group(3):
                guards.add(tested)
    reserved = {m for m in macros if m.startswith('__')}
    result = macros - guards - reserved
    print("Macros: {} found in #ifdef/#ifndef, skipped {} include "
          "guards/defaults, {} reserved (__*).".format(
              len(macros), len(guards & macros), len(reserved - guards)))
    return result


def define_name(d):
    return d.split('=', 1)[0].strip()


def generate_compile_commands(sources, include_dirs, fake_dir, defines,
                              cwd, forced_dir=None, legacy=False,
                              c_flags=()):
    """c_flags — дополнительные флаги только для C-файлов
    (ключ "c_flags" в configs/<компилятор>.json)."""
    commands = []
    all_include_dirs = (([forced_dir] if forced_dir else [])
                        + include_dirs + [fake_dir])
    for src in sources:
        suffix = os.path.splitext(src)[1]
        is_cpp = suffix.lower() in CPP_SUFFIXES
        compiler = 'g++' if is_cpp else 'gcc'
        args = [compiler]
        if suffix not in GCC_KNOWN_SUFFIXES:
            args.extend(['-x', 'c++' if is_cpp else 'c'])
        if not is_cpp:
            args.extend(c_flags)
        for inc in all_include_dirs:
            if inc:
                args.append('-I{}'.format(inc))
        for d in defines:
            if not d:
                continue
            cpp_only = define_name(d) in CPP_ONLY_MACROS
            if not legacy and not is_cpp and cpp_only:
                continue
            args.append('-D{}'.format(d))
        args.append('-c')
        args.append(src)
        obj = os.path.basename(src) + '.o'
        args.extend(['-o', obj])
        commands.append({
            'directory': cwd,
            'file': src,
            'arguments': args,
            # кавычки нужны для -D с пробелами (-Dbit=unsigned char)
            'command': ' '.join(shlex.quote(a) for a in args)
        })
    return commands


def usable_entries(entries):
    """Записи базы компиляции, у которых существуют каталог и файл."""
    usable = []
    for e in entries:
        if not isinstance(e, dict):
            continue
        d = e.get('directory', '')
        fpath = e.get('file', '')
        if not d or not fpath or not os.path.isdir(d):
            continue
        full = fpath if os.path.isabs(fpath) else os.path.join(d, fpath)
        if os.path.isfile(full):
            usable.append(e)
    return usable


def load_existing_compile_db(root, explicit=None):
    """Ищет готовый compile_commands.json (CMake, bear и т.п.)
    и возвращает его записи, если они применимы на этой машине
    (файлы и каталоги существуют). Иначе None."""
    if explicit:
        candidates = [Path(explicit)]
    else:
        candidates = [
            Path(root) / 'compile_commands.json',
            Path(root) / 'build' / 'compile_commands.json',
        ]
    for cand in candidates:
        if not cand.is_file():
            if explicit:
                print("WARNING: {} не найден.".format(cand))
            continue
        try:
            with open(cand) as f:
                entries = json.load(f)
        except (OSError, ValueError) as e:
            print("WARNING: не удалось прочитать {}: {}".format(cand, e))
            continue
        if not isinstance(entries, list) or not entries:
            print("WARNING: {} пуст или имеет неверный формат.".format(cand))
            continue
        usable = usable_entries(entries)
        if len(usable) * 2 >= len(entries):
            print("Using existing compilation database: {} "
                  "({} of {} entries usable).".format(
                      cand, len(usable), len(entries)))
            return usable
        print("WARNING: {}: применимо только {} из {} записей "
              "(пути с другой машины?), генерируем compile_commands.json "
              "сами.".format(cand, len(usable), len(entries)))
    return None


def detect_compiler(root):
    signs = [
        ('watcom', ['_make7', '_make_all']),
        ('keil', ['*.uvprojx', '*.uvproj']),
        ('iar', ['*.ewp']),
        ('msvc', ['*.sln', '*.vcxproj']),
        ('cmake', ['CMakeLists.txt']),
        ('gcc', ['Makefile', 'configure']),
        ('clang', ['.clang-format'])
    ]
    root_path = Path(root)
    for compiler, patterns in signs:
        for pat in patterns:
            if list(root_path.rglob(pat)):
                print("Detected compiler: {} (found {})".format(
                    compiler, pat))
                return compiler
    print("No specific compiler detected, using 'gcc' as default.")
    return 'gcc'


def uses_keil_c166_dialect(root):
    """Есть ли в коде признаки Keil C166/C51: sbit, 'interrupt N'
    после заголовка функции, sdata/bdata, #include <reg1xx.h>."""
    for f in iter_files(root, SOURCE_SUFFIXES + HEADER_SUFFIXES):
        if KEIL_C166_HINT_RE.search(read_text(f)):
            return True
    return False


def writable_root(root):
    """Каталог с копией исходников, которую можно править.
    Симлинк (рабочая папка обёртки) заменяется копией на том же месте,
    чтобы пути в отчёте не менялись; иначе копия кладётся в
    PATCHED_ROOT — исходники пользователя не изменяются никогда."""
    if os.path.islink(root):
        real = os.path.realpath(root)
        os.unlink(root)
        shutil.copytree(real, root, symlinks=True)
        return root
    if os.path.exists(PATCHED_ROOT):
        shutil.rmtree(PATCHED_ROOT)
    shutil.copytree(root, PATCHED_ROOT, symlinks=True)
    print("NOTE: исходники скопированы в {} для правки, "
          "пути в отчёте будут указывать туда.".format(PATCHED_ROOT))
    return PATCHED_ROOT


def _blank_keil_ext(match):
    tail = re.sub(r'[^\n]', ' ', match.group(2))
    return match.group(1) + tail


def patch_keil_function_headers(root):
    """Затирает пробелами 'interrupt N' и 'using RB' после ')' в
    заголовках функций. Байты читаются как latin-1, чтобы не испортить
    кодировку (cp1251 и т.п.). Возвращает (файлов, замен)."""
    files = 0
    total = 0
    for f in iter_files(root, SOURCE_SUFFIXES + HEADER_SUFFIXES):
        with open(f, 'rb') as fp:
            text = fp.read().decode('latin-1')
        new_text, count = KEIL_FUNC_EXT_RE.subn(_blank_keil_ext, text)
        if count:
            with open(f, 'wb') as fp:
                fp.write(new_text.encode('latin-1'))
            files += 1
            total += count
    return files, total


def apply_keil_c166(project_root):
    """Готовит исходники Keil C166/C51 к разбору. Возвращает корень,
    из которого нужно брать исходники дальше."""
    project_root = writable_root(project_root)
    files, total = patch_keil_function_headers(project_root)
    print("Keil C166: removed 'interrupt'/'using' from {} function "
          "headers in {} files.".format(total, files))
    return project_root


def detect_keil_paths():
    possible_roots = [
        '/usr/Keil',
        '/opt/Keil',
        '/mnt/c/Keil',
        '/mnt/d/Keil',
        '/mnt/e/Keil',
        '/mnt/f/Keil'
    ]
    include_subdirs = [
        'ARM/ARMCC/include',
        'ARM/Pack/ARM/CMSIS/4.2.0/CMSIS/Include',
        'ARM/Pack/ARM/CMSIS/4.2.0/Device/ARM/ARMCM3/Include'
    ]
    found_paths = []
    for root in possible_roots:
        if os.path.isdir(root):
            for sub in include_subdirs:
                p = os.path.join(root, sub)
                if os.path.isdir(p):
                    found_paths.append(p)
            if found_paths:
                print("Keil found at: {}".format(root))
                break
    if not found_paths:
        # Сначала fake_includes/keil_copied в текущем каталоге (как раньше),
        # затем рядом со скриптом — при запуске из work-tmp текущий каталог
        # его не содержит.
        copied_dirs = (Path(FAKE_DIR) / 'keil_copied',
                       SCRIPT_DIR / FAKE_DIR / 'keil_copied')
        for copied in copied_dirs:
            if not copied.exists():
                continue
            found_paths = [str((copied / sub).resolve())
                           for sub in include_subdirs
                           if (copied / sub).is_dir()]
            if found_paths:
                print("Using copied Keil headers from {} "
                      "(fallback).".format(copied))
                break
        if not found_paths:
            print("Keil headers not found. "
                  "Will use empty stubs for missing includes.")
    return found_paths


def recommend_packages(missing_headers, package_map):
    packages = set()
    has_system_include = any(typ == 'system'
                             for typ in missing_headers.values())
    if has_system_include:
        packages.add('build-essential')
        packages.add('libc6-dev')
        packages.add('linux-libc-dev')
        packages.add('libstdc++-dev')
    for header, typ in missing_headers.items():
        if typ == 'system':
            pkg = package_map.get(header)
            if pkg:
                packages.add(pkg)
    return packages


def safe_rmtree(path):
    p = Path(path)
    if not p.exists():
        return
    # Не удаляем общий каталог заглушек из lib/adapt-pvs,
    # даже если запущены прямо там
    if p.resolve() == (SCRIPT_DIR / FAKE_DIR).resolve():
        print("Skip removing shared {} "
              "(it is part of lib/adapt-pvs)".format(p))
        return
    shutil.rmtree(str(p))
    print("Removed old {}".format(p))


def print_next_steps():
    print("\n" + "=" * 60)
    print("Next steps for PVS-Studio analysis:")
    print("  # Установка лицензии (один из вариантов):")
    print("  cp ./pvs.lic ~/.config/PVS-Studio/")
    print("  # или")
    print('  pvs-studio-analyzer credentials '
          '"Имя_Пользователя" "Лицензионный_Ключ"')
    print()
    print("  # Запуск анализа:")
    print("  pvs-studio-analyzer analyze -f compile_commands.json "
          "-o PVS-Studio.log")
    print()
    print("  # Формирование отчётов:")
    print("  plog-converter -t csv --filterSecurityRelatedIssues "
          "-o res_filtered.csv PVS-Studio.log")
    print("  plog-converter -t html --filterSecurityRelatedIssues "
          "-o res_filtered.html PVS-Studio.log")
    print("  plog-converter -t csv -o res_all.csv PVS-Studio.log")
    print("=" * 60)


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument('compiler', nargs='?', default=None)
    parser.add_argument('--clean', '-c', action='store_true')
    parser.add_argument('--root', '-r', default='./src')
    parser.add_argument(
        '--legacy-defines', action='store_true',
        help='Старый способ сбора макросов: все #ifdef/#ifndef '
             '(включая include guards), слова из #error, '
             '__cplusplus и для C-файлов')
    parser.add_argument(
        '--compile-commands', default=None,
        help='Путь к готовому compile_commands.json '
             '(по умолчанию ищется в <root> и <root>/build)')
    parser.add_argument(
        '--no-existing-cc', action='store_true',
        help='Не использовать готовый compile_commands.json, '
             'всегда генерировать')
    parser.add_argument(
        '--no-hints', action='store_true',
        help='Не печатать подсказки по ручному запуску PVS-Studio '
             '(используется обёрткой pvs-adapt.py)')
    return parser.parse_args()


def report_no_sources(project_root):
    print("ERROR: в {} нет исходников C/C++ ({}).".format(
        project_root, ', '.join(SOURCE_SUFFIXES)))
    stats = extension_stats(project_root)
    if stats:
        print("Самые частые расширения файлов: {}".format(
            ', '.join('{} — {}'.format(ext, n) for ext, n in stats)))
    else:
        print("Каталог пуст.")
    archives = [ext for ext, _ in stats
                if ext in ('.zip', '.rar', '.7z', '.tar', '.gz', '.tgz')]
    if archives:
        print("Есть нераспакованные архивы ({}): распакуйте их "
              "в src.".format(', '.join(archives)))


def collect_include_dirs(compiler, project_root, extra_include_paths):
    include_dirs = list(extra_include_paths)

    if compiler == 'keil':
        keil_paths = detect_keil_paths()
        include_dirs = keil_paths + include_dirs

    local_includes = [str(p) for p in Path(project_root).rglob('*')
                      if p.is_dir()]
    local_includes.append(project_root)
    include_dirs.extend(local_includes)

    seen = set()
    unique_include_dirs = []
    for p in include_dirs:
        if p and p not in seen:
            seen.add(p)
            unique_include_dirs.append(p)
    return unique_include_dirs


def main():
    args = parse_args()

    if args.clean:
        safe_rmtree(FAKE_DIR)
        safe_rmtree(FORCED_FAKE_DIR)
        safe_rmtree(PATCHED_ROOT)
        if os.path.exists('compile_commands.json'):
            os.remove('compile_commands.json')
            print("Removed old compile_commands.json")

    project_root = args.root

    if not args.no_existing_cc:
        existing = load_existing_compile_db(project_root,
                                            args.compile_commands)
        if existing is not None:
            with open('compile_commands.json', 'w') as f:
                json.dump(existing, f, indent=2)
            print("Wrote compile_commands.json with {} entries "
                  "from existing database.".format(len(existing)))
            if not args.no_hints:
                print_next_steps()
            return

    sources = [str(p) for p in iter_files(project_root, SOURCE_SUFFIXES)]
    if not sources:
        report_no_sources(project_root)
        sys.exit(EXIT_NO_SOURCES)

    if args.compiler is None:
        compiler = detect_compiler(project_root)
        if compiler == 'keil' and uses_keil_c166_dialect(project_root):
            compiler = KEIL_C166
            print("Detected Keil C166/C51 dialect (sbit, interrupt N, "
                  "sdata...), using configs/{}.json".format(KEIL_C166))
    else:
        compiler = args.compiler
        print("Using manually specified compiler: {}".format(compiler))

    if compiler == KEIL_C166:
        project_root = apply_keil_c166(project_root)
        sources = [str(p)
                   for p in iter_files(project_root, SOURCE_SUFFIXES)]

    config = load_config(compiler)
    defines_config = config.get('defines', [])
    skip_includes = config.get('skip_includes', [])
    extra_include_paths = config.get('include_fake_paths', [])

    include_dirs = collect_include_dirs(compiler, project_root,
                                        extra_include_paths)

    includes = collect_all_includes(project_root)
    print("Found {} include directives.".format(len(includes)))

    # skip_includes: заголовки, которые всегда заменяются пустой заглушкой
    # (даже если настоящий найден)
    forced_dir = None
    if skip_includes:
        forced = sorted({name for name, _, _ in includes
                         if matches_any(name, skip_includes)})
        if forced:
            create_fake_headers(forced, FORCED_FAKE_DIR,
                                label="forced stub (skip_includes)")
            forced_dir = FORCED_FAKE_DIR
        print("skip_includes: {} pattern(s), {} header(s) stubbed.".format(
            len(skip_includes), len(forced)))

    sys_paths = get_system_include_paths()
    missing, aliases = find_missing_includes(includes, include_dirs,
                                             sys_paths, skip_includes)
    print("Found {} missing includes, {} found only ignoring case "
          "or '\\' separators.".format(len(missing), len(aliases)))
    create_aliases(aliases, FAKE_DIR)
    create_fake_headers(missing.keys(), FAKE_DIR)

    if args.legacy_defines:
        print("Using legacy define detection (--legacy-defines).")
        detected = detect_required_defines_legacy(project_root)
    else:
        detected = detect_required_defines(project_root)
        # Макрос уже задан конфигом (возможно, со значением) —
        # автоопределённый дубль не нужен
        configured = {define_name(d) for d in defines_config}
        detected = {m for m in detected if m not in configured}
    all_defines = sorted(set(defines_config) | set(detected))

    print("Found {} source files.".format(len(sources)))

    cwd = os.getcwd()
    commands = generate_compile_commands(sources, include_dirs, FAKE_DIR,
                                         all_defines, cwd,
                                         forced_dir=forced_dir,
                                         legacy=args.legacy_defines,
                                         c_flags=config.get('c_flags', []))
    with open('compile_commands.json', 'w') as f:
        json.dump(commands, f, indent=2)
    print("Generated compile_commands.json with {} macros.".format(
        len(all_defines)))

    recommended = set()
    if compiler not in EMBEDDED_COMPILERS:
        recommended = recommend_packages(missing, load_package_map())
    if recommended:
        print("\n" + "=" * 60)
        print("Recommended dev packages to install "
              "for better analysis quality:")
        print("  sudo apt install {}".format(' '.join(sorted(recommended))))
        print("  (Run this command to install real headers "
              "instead of empty stubs.)")
        print("=" * 60)

    if not args.no_hints:
        print_next_steps()


if __name__ == '__main__':
    main()
