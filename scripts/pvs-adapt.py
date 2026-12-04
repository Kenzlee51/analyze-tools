#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import sys
import json
import shlex
import shutil
import signal
import subprocess
import threading
import argparse
from pathlib import Path
from datetime import datetime

# ----------------------------------------------------------------------------
# Устаревший способ хранения путей (раньше скрипт переписывал сам себя).
# Сейчас пути сохраняются в lib/adapt-pvs/tools.json; эти значения читаются
# только как запасной вариант, чтобы не терять уже настроенные установки.
PVS_BIN_PATH = ""
PVS_ANALYZER = ""
PLOG_CONVERTER = ""
# ----------------------------------------------------------------------------

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT_DIR = SCRIPT_DIR.parent

LIB_ADAPT_PVS = ROOT_DIR / "lib" / "adapt-pvs"
UNPACKED_DIR = ROOT_DIR / "unpacked"
RESULTS_DIR = ROOT_DIR / "results"
LOGS_DIR = ROOT_DIR / "logs"
WORK_TMP = LIB_ADAPT_PVS / "work-tmp"

PVS_LIC = LIB_ADAPT_PVS / "pvs.lic"
TOOLS_CONFIG = LIB_ADAPT_PVS / "tools.json"
DEFAULT_FORMAT = "csv"
DEFAULT_JOBS = 4
DEFAULT_ANALYZER_FILTER = "GA:1,2"
PVS_BIN_ENV = "PVS_STUDIO_BIN"

PVS_NAME = "pvs-studio-analyzer"
PLOG_NAME = "plog-converter"

LOG_SEPARATOR = "-" * 60 + "\n"

# Код возврата adapt.py, когда в проекте нет исходников C/C++
ADAPT_EXIT_NO_SOURCES = 3


def is_executable(path):
    return bool(path) and os.path.isfile(path) and os.access(path, os.X_OK)


def tools_from_bin_dir(bin_dir):
    """Возвращает (pvs, plog, None) или (None, None, текст ошибки)."""
    bin_path = Path(bin_dir).expanduser()
    if not bin_path.is_dir():
        return None, None, "Папка '{}' не существует.".format(bin_dir)
    pvs = bin_path / PVS_NAME
    plog = bin_path / PLOG_NAME
    for f in (pvs, plog):
        if not f.is_file():
            return None, None, "Файл '{}' не найден.".format(f)
        if not os.access(str(f), os.X_OK):
            return None, None, \
                "Файл '{}' не является исполняемым.".format(f)
    return str(pvs), str(plog), None


def load_tools_config():
    if not TOOLS_CONFIG.is_file():
        return None, None
    try:
        with open(str(TOOLS_CONFIG), 'r', encoding='utf-8') as f:
            data = json.load(f)
        return data.get("pvs_analyzer"), data.get("plog_converter")
    except (OSError, ValueError) as e:
        print("[WARNING] Не удалось прочитать {}: {}".format(TOOLS_CONFIG, e))
        return None, None


def save_tools_config(pvs_path, plog_path):
    data = {
        "pvs_analyzer": pvs_path,
        "plog_converter": plog_path,
        "saved_at": datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
    }
    try:
        TOOLS_CONFIG.parent.mkdir(parents=True, exist_ok=True)
        with open(str(TOOLS_CONFIG), 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        print("[INFO] Пути к инструментам сохранены в {}".format(
            TOOLS_CONFIG))
    except OSError as e:
        print("[WARNING] Не удалось сохранить {}: {}".format(TOOLS_CONFIG, e))


def print_tools(source, pvs, plog):
    print("[INFO] Инструменты {}:\n  PVS-Studio: {}\n"
          "  plog-converter: {}".format(source, pvs, plog))


def ask_bin_dir():
    """Интерактивно запрашивает папку bin, пока не будет указана верная."""
    prompt = "Укажите полный путь к папке bin, содержащей {} и {}: ".format(
        PVS_NAME, PLOG_NAME)
    while True:
        try:
            bin_dir = input(prompt).strip()
        except EOFError:
            print("\n[ERROR] Ввод прерван.")
            sys.exit(1)
        if not bin_dir:
            print("Путь не может быть пустым. Попробуйте снова.")
            continue
        pvs, plog, err = tools_from_bin_dir(bin_dir)
        if err:
            print("{} Попробуйте снова.".format(err))
            continue
        return pvs, plog


def check_and_setup_tools(cli_bin_dir=None):
    """Порядок поиска: --pvs-bin, $PVS_STUDIO_BIN, tools.json,
    старые переменные в скрипте, PATH, интерактивный ввод
    (только если есть терминал)."""
    explicit = cli_bin_dir or os.environ.get(PVS_BIN_ENV)
    if explicit:
        source = "--pvs-bin" if cli_bin_dir else "${}".format(PVS_BIN_ENV)
        pvs, plog, err = tools_from_bin_dir(explicit)
        if err:
            print("[ERROR] {} = {}: {}".format(source, explicit, err))
            sys.exit(1)
        print_tools("из " + source, pvs, plog)
        save_tools_config(pvs, plog)
        return pvs, plog

    saved = (
        ("tools.json", load_tools_config()),
        ("сохранённых в скрипте путей", (PVS_ANALYZER, PLOG_CONVERTER)),
    )
    for source, (pvs, plog) in saved:
        if not (pvs or plog):
            continue
        if is_executable(pvs) and is_executable(plog):
            print_tools("из " + source, pvs, plog)
            if source != "tools.json":
                save_tools_config(pvs, plog)
            return pvs, plog
        print("[WARNING] Пути из {} недействительны, ищем заново.".format(
            source))

    pvs = shutil.which(PVS_NAME)
    plog = shutil.which(PLOG_NAME)
    if pvs and plog:
        print_tools("найдены в системе", pvs, plog)
        save_tools_config(pvs, plog)
        return pvs, plog

    print("[INFO] Утилиты {} и {} не найдены в системе.".format(
        PVS_NAME, PLOG_NAME))
    if not sys.stdin.isatty():
        print("[ERROR] Нет интерактивного терминала. Укажите папку bin "
              "через --pvs-bin или переменную окружения {}.".format(
                  PVS_BIN_ENV))
        sys.exit(1)

    pvs, plog = ask_bin_dir()
    print_tools("найдены", pvs, plog)
    save_tools_config(pvs, plog)
    return pvs, plog


def run_logged(cmd, cwd, log_file, description, timeout):
    """Запуск с записью вывода в лог и дублированием в консоль."""
    log_path = Path(log_file)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with open(str(log_path), 'a', encoding='utf-8') as f:
        f.write("\n=== {} ===\n".format(
            datetime.now().strftime('%Y-%m-%d %H:%M:%S')))
        f.write("Команда: {}\n".format(
            ' '.join(shlex.quote(c) for c in cmd)))
        f.write(LOG_SEPARATOR)
        proc = subprocess.Popen(cmd, cwd=cwd, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT,
                                universal_newlines=True, errors='replace',
                                start_new_session=bool(timeout))
        timed_out = threading.Event()

        def on_timeout():
            # pvs-studio-analyzer порождает дочерние процессы, которые
            # держат stdout открытым: убиваем всю группу, иначе чтение
            # вывода не завершится
            timed_out.set()
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except (AttributeError, OSError):
                proc.kill()

        timer = threading.Timer(timeout, on_timeout) if timeout else None
        if timer:
            timer.start()
        try:
            for line in proc.stdout:
                f.write(line)
                sys.stdout.write("[LOG] " + line)
            proc.wait()
        finally:
            if timer:
                timer.cancel()
        code = proc.returncode
        if timed_out.is_set():
            msg = "Превышен таймаут {} с, процесс остановлен.".format(
                timeout)
            f.write(msg + "\n")
            print("[ERROR] {}: {}".format(description, msg))
            code = -1
        f.write(LOG_SEPARATOR)
        f.write("Код возврата: {}\n\n".format(code))
        return code, "", ""


def run_command(cmd, cwd=None, log_file=None, description="",
                timeout=None):
    """Возвращает (код, stdout, stderr). При превышении таймаута процесс
    убивается, код -1."""
    print("[EXEC] {} ...".format(description))
    if log_file:
        return run_logged(cmd, cwd, log_file, description, timeout)
    try:
        result = subprocess.run(cmd, cwd=cwd, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE,
                                universal_newlines=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        print("[ERROR] {}: превышен таймаут {} с.".format(
            description, timeout))
        return -1, "", ""
    print(result.stdout)
    if result.stderr:
        print(result.stderr, file=sys.stderr)
    return result.returncode, result.stdout, result.stderr


def find_projects(unpacked_dir):
    projects = []
    if not unpacked_dir.exists():
        return projects
    for item in sorted(unpacked_dir.iterdir()):
        if item.is_dir() and (item / "src").exists():
            projects.append(item.name)
    return projects


def project_workdir(proj_name):
    """Своя рабочая папка на каждый проект: work-tmp/<project>."""
    return WORK_TMP / proj_name


def prepare_workdir(project_src_path, proj_name):
    work_dir = project_workdir(proj_name)
    cleanup_workdir(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)

    adapt_src = LIB_ADAPT_PVS / "adapt.py"
    configs_src = LIB_ADAPT_PVS / "configs"
    if not adapt_src.exists():
        raise FileNotFoundError("Не найден {}".format(adapt_src))
    if not configs_src.exists():
        raise FileNotFoundError("Не найден {}".format(configs_src))

    (work_dir / "adapt.py").symlink_to(adapt_src)
    (work_dir / "configs").symlink_to(configs_src)
    (work_dir / "src").symlink_to(project_src_path)

    return work_dir


def cleanup_workdir(work_dir):
    if work_dir.is_symlink() or work_dir.is_file():
        work_dir.unlink()
    elif work_dir.is_dir():
        shutil.rmtree(str(work_dir))


def finish_workdir(work_dir, no_clean):
    if no_clean:
        print("[INFO] Временная папка оставлена: {} "
              "(ключ --no-clean)".format(work_dir))
    else:
        cleanup_workdir(work_dir)


def has_analyzer_filter(extra_args):
    """Есть ли среди аргументов plog-converter свой фильтр -a/--analyzer."""
    for a in extra_args:
        if a == "-a" or a.startswith("--analyzer"):
            return True
        if a.startswith("-a") and not a.startswith("--"):
            return True
    return False


def build_plog_cmd(plog_converter, fmt, report_path, log_filename,
                   plog_args):
    extra = shlex.split(plog_args) if plog_args else []
    cmd = [plog_converter]
    if not has_analyzer_filter(extra):
        cmd += ["-a", DEFAULT_ANALYZER_FILTER]
    cmd += ["-t", fmt, "-o", str(report_path)]
    cmd += extra
    cmd.append(log_filename)
    return cmd


def parse_args():
    parser = argparse.ArgumentParser(
        description="Обёртка для анализа проектов с помощью PVS-Studio.")
    parser.add_argument(
        "--format", default=DEFAULT_FORMAT,
        help="Формат отчёта для plog-converter "
             "(html, xml, csv, tasklist и т.д.)")
    parser.add_argument(
        "--plog-args", default="",
        help="Дополнительные аргументы для plog-converter "
             "(например, '-a GA:1,2;OP:1'). Если указан свой -a, "
             "фильтр по умолчанию ({}) не добавляется".format(
                 DEFAULT_ANALYZER_FILTER))
    parser.add_argument(
        "--only", nargs="+",
        help="Анализировать только указанные проекты (имена папок)")
    parser.add_argument(
        "--no-clean", action="store_true",
        help="Не удалять временные папки проектов work-tmp/<project> "
             "(для отладки; сохраняются и успешные, и упавшие проекты)")
    parser.add_argument(
        "--pvs-bin", default=None,
        help="Папка bin с {} и {} (также переменная окружения {})".format(
            PVS_NAME, PLOG_NAME, PVS_BIN_ENV))
    parser.add_argument(
        "-j", "--jobs", type=int, default=DEFAULT_JOBS,
        help="Число потоков pvs-studio-analyzer "
             "(по умолчанию {})".format(DEFAULT_JOBS))
    parser.add_argument(
        "--timeout", type=int, default=None,
        help="Таймаут на анализ одного проекта pvs-studio-analyzer, "
             "в секундах (по умолчанию нет)")
    parser.add_argument(
        "--legacy-defines", action="store_true",
        help="Передать adapt.py старый способ сбора макросов "
             "(все #ifdef/#ifndef, включая include guards)")
    args = parser.parse_args()

    if args.jobs < 1:
        parser.error("--jobs должен быть >= 1")
    if args.timeout is not None and args.timeout < 1:
        parser.error("--timeout должен быть >= 1")
    return args


def select_projects(only):
    all_projects = find_projects(UNPACKED_DIR)
    if not all_projects:
        print("[ERROR] В папке unpacked нет проектов с подпапкой src.")
        sys.exit(1)

    if not only:
        return all_projects

    projects = [p for p in all_projects if p in only]
    not_found = [p for p in only if p not in all_projects]
    if not_found:
        print("[WARNING] Не найдены или не содержат src: {}".format(
            ", ".join(not_found)))
    if not projects:
        print("[ERROR] Указанные проекты {} не найдены "
              "или не содержат src.".format(only))
        sys.exit(1)
    return projects


def analyze_project(proj_name, args, pvs_analyzer, plog_converter):
    """Полный цикл для одного проекта. Возвращает 'success', 'failed'
    или 'skipped'."""
    print("\n=== Обработка проекта: {} ===".format(proj_name))
    proj_src = UNPACKED_DIR / proj_name / "src"
    if not proj_src.exists():
        return "skipped"

    log_dir = LOGS_DIR / "adapt-pvs" / proj_name
    result_dir = RESULTS_DIR / proj_name / "adapt-pvs"
    result_dir.mkdir(parents=True, exist_ok=True)
    log_dir.mkdir(parents=True, exist_ok=True)

    log_file = str(log_dir / "{}.log".format(proj_name))

    try:
        work_dir = prepare_workdir(proj_src, proj_name)
    except Exception as e:
        print("[ERROR] Не удалось подготовить рабочую директорию: "
              "{}".format(e))
        return "failed"

    # Шаг 1: adapt.py — генерация compile_commands.json и заглушек
    adapt_cmd = [sys.executable, "adapt.py", "--root", "src", "--no-hints"]
    if args.legacy_defines:
        adapt_cmd.append("--legacy-defines")

    # Шаг 2: pvs-studio-analyzer — анализ по compile_commands.json
    log_filename = "{}.log".format(proj_name)
    pvs_cmd = [
        pvs_analyzer,
        "analyze",
        "-f", "compile_commands.json",
        "-j", str(args.jobs),
        "-l", str(PVS_LIC),
        "-o", log_filename
    ]

    # Шаг 3: plog-converter — преобразование лога в отчёт
    report_path = result_dir / "{}.{}".format(proj_name, args.format)
    plog_cmd = build_plog_cmd(plog_converter, args.format, report_path,
                              log_filename, args.plog_args)

    steps = (
        ("adapt.py", adapt_cmd, None),
        ("pvs-studio-analyzer", pvs_cmd, args.timeout),
        ("plog-converter", plog_cmd, None),
    )
    for name, cmd, timeout in steps:
        print("[INFO] Запуск {} для {}".format(name, proj_name))
        code = run_command(cmd, cwd=str(work_dir), log_file=log_file,
                           description=name, timeout=timeout)[0]
        if name == "adapt.py" and code == ADAPT_EXIT_NO_SOURCES:
            print("[WARNING] В {} нет исходников C/C++, проект пропущен "
                  "(подробности в логе {})".format(proj_name, log_file))
            finish_workdir(work_dir, args.no_clean)
            return "skipped"
        if code != 0:
            print("[ERROR] {} завершился с ошибкой (код {}) "
                  "для {}".format(name, code, proj_name))
            finish_workdir(work_dir, args.no_clean)
            return "failed"

    print("[SUCCESS] Проект {} обработан успешно. "
          "Отчёт сохранён в {}".format(proj_name, report_path))
    finish_workdir(work_dir, args.no_clean)
    return "success"


def print_summary(results):
    print("\n" + "=" * 60)
    print("СВОДКА:")
    titles = (
        ("success", "Успешно"),
        ("failed", "С ошибками"),
        ("skipped", "Пропущено (нет src или исходников C/C++)"),
    )
    for key, title in titles:
        print("  {}: {}".format(title, len(results[key])))
        for p in results[key]:
            print("    {}".format(p))
    print("=" * 60)


def main():
    args = parse_args()

    if not PVS_LIC.exists():
        print("[ERROR] Файл лицензии не найден: {}".format(PVS_LIC))
        sys.exit(1)

    pvs_analyzer, plog_converter = check_and_setup_tools(args.pvs_bin)

    projects_to_analyze = select_projects(args.only)

    print("[INFO] Найдено проектов: {}".format(len(projects_to_analyze)))
    print("[INFO] Начинаем анализ...")

    results = {"success": [], "failed": [], "skipped": []}
    for proj_name in projects_to_analyze:
        status = analyze_project(proj_name, args, pvs_analyzer,
                                 plog_converter)
        results[status].append(proj_name)

    print_summary(results)

    if results["failed"]:
        print("[WARNING] Некоторые проекты завершились с ошибками. "
              "Проверьте логи.")
        sys.exit(1)
    else:
        print("[SUCCESS] Все проекты обработаны.")


if __name__ == "__main__":
    main()
