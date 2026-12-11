#!/usr/bin/env python3
"""
checksums.py — КС дистрибутива по origin_bin и исходных текстов по src.

Особенности:
  - Отдельные файлы для bin и src в checksums/bin/ и checksums/src/.
  - Для rhash -G и gostsum имя файла содержит gostsum.
  - Выбор системной утилиты параметром (--tool) или в интерактивном диалоге.
  - --builtin: встроенные POSIX cksum, MD5, Стрибог-256 и Стрибог-512.
  - Пропуск архивов, которые были распакованы (рядом есть <file>_dir / <file>_unpack).
  - Суффиксы _unpack и _dir удаляются из путей в отчёте.

Примеры:
    python3 scripts/checksums.py
    python3 scripts/checksums.py --tool "rhash -G"
    python3 scripts/checksums.py --tool gostsum --project PROJ1
    python3 scripts/checksums.py --tool gost12-256 --builtin --project PROJ1
    python3 scripts/checksums.py --tool md5sum --builtin --project PROJ1
"""

import argparse
import binascii
import hashlib
import io
import os
import shlex
import shutil
import struct
import subprocess
import sys
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import timedelta
from math import ceil

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
UNPACKED_DIR = os.path.join(BASE_DIR, "unpacked")
RESULTS_DIR = os.path.join(BASE_DIR, "results")

# Настройки производительности (можно переопределить флагами).
DEFAULT_BATCH_SIZE = 1000
DEFAULT_THREADS = 4
MAX_BATCH_ARG_BYTES = 128 * 1024
PROGRESS_INTERVAL = 2.0

# POSIX CRC-32/CKSUM: отражение битов для использования быстрого binascii.crc32.
CRC32_BIT_REVERSE = bytes(int('{:08b}'.format(i)[::-1], 2) for i in range(256))
CRC32_CHUNK_SIZE = 1024 * 1024

MIB = 1024 * 1024
STREEBOG_CHUNK_SIZE = MIB
STREEBOG_CALIBRATION_SIZE = 128 * 1024
STREEBOG_BLOCK_SIZE = 64
STREEBOG_MASK_512 = (1 << 512) - 1
STREEBOG_INITIAL_256 = int.from_bytes(b"\x01" * STREEBOG_BLOCK_SIZE, "little")
STREEBOG_PACK_WORDS = struct.Struct("<8Q").pack

# Константы Стрибога (RFC 6986, разделы 6.2, 6.4 и 6.5).
STREEBOG_SUBSTITUTION = bytes.fromhex(
    "fceedd11cf6e3116fbc4fada23c5044de977f0db932e99ba1736f1bb14cd5fc1"
    "f918655ae25cef21811c3c428b018e4f058402aee36a8fa0060bed987fd4d31f"
    "eb342c51eac848abf22a68a2fd3aceccb5700e56080c7612bf7213479cb75d87"
    "15a19629107b9ac7f391786f9d9eb2b13275193dff358a7e6d54c680c3bd0d57"
    "dff524a93ea843c9d779d6f67c22b903e00fecde7a94b0bcdce828504e330a4a"
    "a79760731e0062441ab83882649f2641ad454692275e552f8ca3a57d69d5953b"
    "0758b34086ac1df730376be488d9e789e11b83494c3ff8fe8d53aa90cad88561"
    "207167a42d2b095bcb9b25d0bee56c5259a674d2e6f4b4c0d166afc2394b63b6"
)
STREEBOG_LINEAR_MATRIX = tuple(int(word, 16) for word in (
    "8e20faa72ba0b470 47107ddd9b505a38 ad08b0e0c3282d1c d8045870ef14980e "
    "6c022c38f90a4c07 3601161cf205268d 1b8e0b0e798c13c8 83478b07b2468764 "
    "a011d380818e8f40 5086e740ce47c920 2843fd2067adea10 14aff010bdd87508 "
    "0ad97808d06cb404 05e23c0468365a02 8c711e02341b2d01 46b60f011a83988e "
    "90dab52a387ae76f 486dd4151c3dfdb9 24b86a840e90f0d2 125c354207487869 "
    "092e94218d243cba 8a174a9ec8121e5d 4585254f64090fa0 accc9ca9328a8950 "
    "9d4df05d5f661451 c0a878a0a1330aa6 60543c50de970553 302a1e286fc58ca7 "
    "18150f14b9ec46dd 0c84890ad27623e0 0642ca05693b9f70 0321658cba93c138 "
    "86275df09ce8aaa8 439da0784e745554 afc0503c273aa42a d960281e9d1d5215 "
    "e230140fc0802984 71180a8960409a42 b60c05ca30204d21 5b068c651810a89e "
    "456c34887a3805b9 ac361a443d1c8cd2 561b0d22900e4669 2b838811480723ba "
    "9bcf4486248d9f5d c3e9224312c8c1a0 effa11af0964ee50 f97d86d98a327728 "
    "e4fa2054a80b329c 727d102a548b194e 39b008152acb8227 9258048415eb419d "
    "492c024284fbaec0 aa16012142f35760 550b8e9e21f7a530 a48b474f9ef5dc18 "
    "70a6a56e2440598e 3853dc371220a247 1ca76e95091051ad 0edd37c48a08a6d8 "
    "07e095624504536c 8d70c431ac02a736 c83862965601dd1b 641c314b2b8ee083 "
).split())
STREEBOG_ROUND_CONSTANTS = tuple(int(word, 16) for word in (
    "b1085bda1ecadae9ebcb2f81c0657c1f2f6a76432e45d016714eb88d7585c4fc"
    "4b7ce09192676901a2422a08a460d31505767436cc744d23dd806559f2a64507 "
    "6fa3b58aa99d2f1a4fe39d460f70b5d7f3feea720a232b9861d55e0f16b50131"
    "9ab5176b12d699585cb561c2db0aa7ca55dda21bd7cbcd56e679047021b19bb7 "
    "f574dcac2bce2fc70a39fc286a3d843506f15e5f529c1f8bf2ea7514b1297b7b"
    "d3e20fe490359eb1c1c93a376062db09c2b6f443867adb31991e96f50aba0ab2 "
    "ef1fdfb3e81566d2f948e1a05d71e4dd488e857e335c3c7d9d721cad685e353f"
    "a9d72c82ed03d675d8b71333935203be3453eaa193e837f1220cbebc84e3d12e "
    "4bea6bacad4747999a3f410c6ca923637f151c1f1686104a359e35d7800fffbd"
    "bfcd1747253af5a3dfff00b723271a167a56a27ea9ea63f5601758fd7c6cfe57 "
    "ae4faeae1d3ad3d96fa4c33b7a3039c02d66c4f95142a46c187f9ab49af08ec6"
    "cffaa6b71c9ab7b40af21f66c2bec6b6bf71c57236904f35fa68407a46647d6e "
    "f4c70e16eeaac5ec51ac86febf240954399ec6c7e6bf87c9d3473e33197a93c9"
    "0992abc52d822c3706476983284a05043517454ca23c4af38886564d3a14d493 "
    "9b1f5b424d93c9a703e7aa020c6e41414eb7f8719c36de1e89b4443b4ddbc49a"
    "f4892bcb929b069069d18d2bd1a5c42f36acc2355951a8d9a47f0dd4bf02e71e "
    "378f5a541631229b944c9ad8ec165fde3a7d3a1b258942243cd955b7e00d0984"
    "800a440bdbb2ceb17b2b8a9aa6079c540e38dc92cb1f2a607261445183235adb "
    "abbedea680056f52382ae548b2e4f3f38941e71cff8a78db1fffe18a1b336103"
    "9fe76702af69334b7a1e6c303b7652f43698fad1153bb6c374b4c7fb98459ced "
    "7bcd9ed0efc889fb3002c6cd635afe94d8fa6bbbebab07612001802114846679"
    "8a1d71efea48b9caefbacd1d7d476e98dea2594ac06fd85d6bcaa4cd81f32d1b "
    "378ee767f11631bad21380b00449b17acda43c32bcdf1d77f82012d430219f9b"
    "5d80ef9d1891cc86e71da4aa88e12852faf417d5d9b21b9948bc924af11bd720 "
).split())


PRESET_TOOLS = [
    ("md5sum",   "md5sum"),
    ("gostsum",  "gostsum 12 256"),
    ("cksum",    "cksum"),
    ("rhash -G", "rhash -G (ГОСТ-12 256)"),
    ("sha256sum", "sha256sum"),
]
BUILTIN_TOOLS = {"cksum": None, "md5sum": None, "gost12-256": 256, "gost12-512": 512}
CHECKSUM_SECTIONS = ("bin", "src")


def builtin_label(tool):
    if tool == "md5sum":
        return "MD5"
    bits = BUILTIN_TOOLS[tool]
    return "Стрибог-{}".format(bits) if bits else "POSIX cksum"


def choose_tool_interactive(builtin=False):
    print("\nВыберите утилиту для расчёта контрольных сумм:")
    presets = PRESET_TOOLS
    if builtin:
        presets = PRESET_TOOLS + [
            (cmd, builtin_label(cmd)) for cmd in sorted(BUILTIN_TOOLS) if BUILTIN_TOOLS[cmd]
        ]
    for idx, (cmd, label) in enumerate(presets, 1):
        exe = shlex.split(cmd)[0]
        if builtin:
            avail = "встроенный алгоритм" if cmd in BUILTIN_TOOLS else "не поддерживает --builtin"
        else:
            avail = "доступна" if shutil.which(exe) else "НЕ найдена"
        print("  {}. {:<20} [{}]".format(idx, label, avail))
    print("  0. Ввести свою команду")

    while True:
        choice = input("\nВаш выбор [1-{} / 0]: ".format(len(presets))).strip()
        if choice == "0":
            custom = input("Введите команду (например, 'rhash --gost12-256'): ").strip()
            if custom:
                return custom
        elif choice.isdigit() and 1 <= int(choice) <= len(presets):
            return presets[int(choice) - 1][0]
        print("Некорректный ввод, повторите.")


def is_unpacked_archive(file_path):
    return (
        os.path.isdir(file_path + "_dir")
        or os.path.isdir(file_path + "_unpack")
    )


def clean_rel_path(rel_path):
    parts = rel_path.replace("\\", "/").split("/")
    cleaned = []
    for idx, part in enumerate(parts):
        if idx < len(parts) - 1:
            if part.endswith("_unpack"):
                part = part[:-len("_unpack")]
            elif part.endswith("_dir"):
                part = part[:-len("_dir")]
        cleaned.append(part)
    return "/".join(cleaned)


def collect_files(target_dir):
    files = []
    for dirpath, dirnames, filenames in os.walk(target_dir):
        dirnames[:] = sorted(
            d for d in dirnames if not os.path.islink(os.path.join(dirpath, d))
        )
        for name in sorted(filenames):
            full = os.path.join(dirpath, name)
            if os.path.islink(full) or not os.path.isfile(full):
                continue
            if is_unpacked_archive(full):
                continue
            files.append(full)
    return files


def format_checksum(checksum, file_path, root_dir):
    rel_clean = clean_rel_path(os.path.relpath(file_path, root_dir))
    # Linux может хранить имена с байтами, не являющимися UTF-8.
    # В отчёте представляем такие байты как \\xNN; путь для расчёта КС
    # остаётся исходным, корректные UTF-8 имена не изменяются.
    rel_clean = rel_clean.encode("utf-8", errors="surrogateescape").decode(
        "utf-8", errors="backslashreplace")
    return "{}  {}".format(checksum, rel_clean)


def calc_builtin_cksum(file_path):
    """CRC-32/CKSUM: CRC по байтам файла и его длине, как POSIX cksum."""
    crc = 0xFFFFFFFF
    size = 0
    with open(file_path, "rb") as f:
        while True:
            chunk = f.read(CRC32_CHUNK_SIZE)
            if not chunk:
                break
            size += len(chunk)
            crc = binascii.crc32(chunk.translate(CRC32_BIT_REVERSE), crc)
    length_bytes = size.to_bytes((size.bit_length() + 7) // 8, "little")
    crc = binascii.crc32(length_bytes.translate(CRC32_BIT_REVERSE), crc)
    crc = int.from_bytes(crc.to_bytes(4, "little").translate(CRC32_BIT_REVERSE), "big")
    return "{} {}".format(crc, size)


def calc_builtin_md5(file_path):
    """Потоковый MD5 через стандартную библиотеку Python."""
    try:
        digest = hashlib.md5(usedforsecurity=False)
    except TypeError:
        # Python 3.5–3.8 поддерживают MD5 без этого параметра.
        digest = hashlib.md5()
    with open(file_path, "rb") as source:
        for chunk in iter(lambda: source.read(MIB), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _make_streebog_lps_table(matrix_rows):
    """Таблица подстановки байтов и линейного преобразования для одной позиции."""
    values = []
    for byte in STREEBOG_SUBSTITUTION:
        word = 0
        for bit, row in enumerate(matrix_rows):
            if byte & (0x80 >> bit):
                word ^= row
        values.append(word)
    return tuple(values)


STREEBOG_LPS_TABLES = tuple(
    _make_streebog_lps_table(STREEBOG_LINEAR_MATRIX[offset:offset + 8])
    for offset in range(56, -1, -8)
)


def _streebog_lps(value):
    """Подстановка, перестановка байтов и линейное преобразование."""
    block = value.to_bytes(STREEBOG_BLOCK_SIZE, "little")
    t0, t1, t2, t3, t4, t5, t6, t7 = STREEBOG_LPS_TABLES
    # Восемь столбцов вычисляются напрямую для ускорения внутреннего цикла.
    words = STREEBOG_PACK_WORDS(
        t0[block[0]] ^ t1[block[8]] ^ t2[block[16]] ^ t3[block[24]]
        ^ t4[block[32]] ^ t5[block[40]] ^ t6[block[48]] ^ t7[block[56]],
        t0[block[1]] ^ t1[block[9]] ^ t2[block[17]] ^ t3[block[25]]
        ^ t4[block[33]] ^ t5[block[41]] ^ t6[block[49]] ^ t7[block[57]],
        t0[block[2]] ^ t1[block[10]] ^ t2[block[18]] ^ t3[block[26]]
        ^ t4[block[34]] ^ t5[block[42]] ^ t6[block[50]] ^ t7[block[58]],
        t0[block[3]] ^ t1[block[11]] ^ t2[block[19]] ^ t3[block[27]]
        ^ t4[block[35]] ^ t5[block[43]] ^ t6[block[51]] ^ t7[block[59]],
        t0[block[4]] ^ t1[block[12]] ^ t2[block[20]] ^ t3[block[28]]
        ^ t4[block[36]] ^ t5[block[44]] ^ t6[block[52]] ^ t7[block[60]],
        t0[block[5]] ^ t1[block[13]] ^ t2[block[21]] ^ t3[block[29]]
        ^ t4[block[37]] ^ t5[block[45]] ^ t6[block[53]] ^ t7[block[61]],
        t0[block[6]] ^ t1[block[14]] ^ t2[block[22]] ^ t3[block[30]]
        ^ t4[block[38]] ^ t5[block[46]] ^ t6[block[54]] ^ t7[block[62]],
        t0[block[7]] ^ t1[block[15]] ^ t2[block[23]] ^ t3[block[31]]
        ^ t4[block[39]] ^ t5[block[47]] ^ t6[block[55]] ^ t7[block[63]],
    )
    return int.from_bytes(words, "little")


def _streebog_compress(hash_state, length, message):
    key = _streebog_lps(hash_state ^ length)
    state = key ^ message
    for constant in STREEBOG_ROUND_CONSTANTS:
        key = _streebog_lps(key ^ constant)
        state = _streebog_lps(state) ^ key
    return state ^ hash_state ^ message


def _streebog_hash_stream(source, bits):
    hash_state = STREEBOG_INITIAL_256 if bits == 256 else 0
    length = checksum = 0
    tail = b""
    for chunk in iter(lambda: source.read(STREEBOG_CHUNK_SIZE), b""):
        if tail:
            chunk = tail + chunk
        stop = len(chunk) - len(chunk) % STREEBOG_BLOCK_SIZE
        for offset in range(0, stop, STREEBOG_BLOCK_SIZE):
            message = int.from_bytes(chunk[offset:offset + STREEBOG_BLOCK_SIZE], "little")
            hash_state = _streebog_compress(hash_state, length, message)
            length = (length + 8 * STREEBOG_BLOCK_SIZE) & STREEBOG_MASK_512
            checksum = (checksum + message) & STREEBOG_MASK_512
        tail = chunk[stop:]

    message = int.from_bytes(tail + b"\x01", "little")
    hash_state = _streebog_compress(hash_state, length, message)
    length = (length + 8 * len(tail)) & STREEBOG_MASK_512
    checksum = (checksum + message) & STREEBOG_MASK_512
    hash_state = _streebog_compress(hash_state, 0, length)
    hash_state = _streebog_compress(hash_state, 0, checksum)
    return hash_state.to_bytes(STREEBOG_BLOCK_SIZE, "little")[-(bits // 8):].hex()


def calc_builtin_streebog(file_path, bits):
    with open(file_path, "rb") as source:
        return _streebog_hash_stream(source, bits)


def calc_checksum(cmd_parts, file_path, root_dir):
    """Совместимый пофайловый режим для произвольных команд и ошибок пакета."""
    res = subprocess.run(
        cmd_parts + [file_path],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if res.returncode != 0:
        err = res.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError("Ошибка {}: {}".format(" ".join(cmd_parts), err))
    line = res.stdout.decode("utf-8", errors="replace").strip().splitlines()[0]
    exe_name = os.path.basename(cmd_parts[0]).lower()
    tokens = line.split()
    if exe_name == "cksum" and len(tokens) >= 2:
        checksum = "{} {}".format(tokens[0], tokens[1])
    else:
        checksum = tokens[0] if tokens else line
        # GNU coreutils помечает экранированное имя обратной косой чертой
        # перед хешем. Это не часть контрольной суммы.
        if exe_name in ("md5sum", "sha256sum") and re.fullmatch(
                r"\\[0-9a-fA-F]{32}|\\[0-9a-fA-F]{64}", checksum):
            checksum = checksum[1:]
    return format_checksum(checksum, file_path, root_dir)


def batch_kind(cmd_parts):
    """Пакетный режим только для известных форматов вывода."""
    exe = os.path.basename(cmd_parts[0]).lower()
    flags = cmd_parts[1:]
    if not flags and exe in ("md5sum", "sha256sum", "cksum", "gostsum"):
        return exe
    if exe == "rhash" and flags in (["-G"], ["--gost12-256"]):
        return "rhash"
    return None


def iter_batches(files, batch_size, cmd_parts):
    """Ограничиваем и число файлов, и размер argv, включая длинные пути."""
    command_bytes = sum(len(os.fsencode(arg)) + 9 for arg in cmd_parts)
    budget = MAX_BATCH_ARG_BYTES
    try:
        env_bytes = sum(len(os.fsencode(k)) + len(os.fsencode(v)) + 10
                        for k, v in os.environ.items())
        budget = min(budget, max(4096, os.sysconf("SC_ARG_MAX") - env_bytes - 32768))
    except (AttributeError, OSError, ValueError):
        pass
    batch, used = [], command_bytes
    for path in files:
        cost = len(os.fsencode(path)) + 9
        if batch and (len(batch) >= batch_size or used + cost > budget):
            yield batch
            batch, used = [], command_bytes
        batch.append(path)
        used += cost
    if batch:
        yield batch


def parse_batch_output(stdout, files, kind, separator):
    """Проверяем соответствие каждого хеша точному исходному пути (в байтах)."""
    expected = {os.fsencode(path): path for path in files}
    found = {}
    if kind == "cksum":
        pattern = rb"([0-9]+)[ \t]+([0-9]+)[ \t]+(/.+)"
    else:
        digits = 32 if kind == "md5sum" else 64
        pattern = rb"([0-9a-fA-F]{" + str(digits).encode("ascii") + rb"})[ \t]+\*?(/.+)"
    for record in stdout.split(separator):
        if not record:
            continue
        match = re.fullmatch(pattern, record, flags=re.DOTALL)
        if not match:
            raise ValueError("Неожиданный формат пакетного вывода")
        raw_path = match.group(3 if kind == "cksum" else 2)
        if raw_path not in expected or raw_path in found:
            raise ValueError("Путь в пакетном выводе не совпадает или повторяется")
        digest = match.group(1).decode("ascii")
        if kind == "cksum":
            digest += " " + match.group(2).decode("ascii")
        found[raw_path] = digest
    if len(found) != len(expected):
        raise ValueError("Получены КС не для всех файлов пакета")
    return [found[os.fsencode(path)] for path in files]


def calc_batch(cmd_parts, files, root_dir, kind, builtin=False):
    """Возвращаем результаты в исходном порядке; при сбое считаем по одному."""
    fallback = False
    if kind and not builtin:
        try:
            # GNU -z сохраняет исходные байты имён, включая пробелы и переводы строк.
            # Для старых cksum и ГОСТ принимаем обычный вывод только после
            # строгой проверки соответствия имён.
            variants = [([], b"\n")]
            if kind in ("md5sum", "sha256sum", "cksum"):
                variants.insert(0, (["-z"], b"\0"))
            for extra, separator in variants:
                if separator == b"\n" and any(b"\n" in os.fsencode(p) or b"\r" in os.fsencode(p) for p in files):
                    continue
                try:
                    res = subprocess.run(cmd_parts + extra + files,
                                         stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                    if res.returncode != 0:
                        continue
                    digests = parse_batch_output(res.stdout, files, kind, separator)
                    return ([format_checksum(digest, path, root_dir)
                             for path, digest in zip(files, digests)], [], False)
                except (OSError, ValueError):
                    continue
        except Exception:
            # Ошибка конкретной утилиты не должна потерять результаты пакета.
            pass
        fallback = True

    streebog_bits = BUILTIN_TOOLS[cmd_parts[0]] if builtin else None
    lines, errors = [], []
    for path in files:
        try:
            if streebog_bits:
                lines.append(format_checksum(calc_builtin_streebog(path, streebog_bits), path, root_dir))
            elif builtin and cmd_parts[0] == "md5sum":
                lines.append(format_checksum(calc_builtin_md5(path), path, root_dir))
            elif builtin:
                lines.append(format_checksum(calc_builtin_cksum(path), path, root_dir))
            else:
                lines.append(calc_checksum(cmd_parts, path, root_dir))
        except Exception as exc:
            errors.append((path, str(exc)))
    return lines, errors, fallback


def positive_int(value):
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("Ожидается положительное целое число")
    if number < 1:
        raise argparse.ArgumentTypeError("Значение должно быть больше нуля")
    return number


def safe_tool_tag(tool_cmd):
    return "_".join(shlex.split(tool_cmd)).replace("-", "").replace("/", "_")


def report_tool_tag(tool_cmd):
    """Название алгоритма для файла отчёта (rhash -G -> gostsum)."""
    parts = shlex.split(tool_cmd)
    exe = os.path.basename(parts[0]).lower()
    if exe == "gostsum":
        return "gostsum"
    if exe == "rhash" and ("-G" in parts[1:] or "--gost12-256" in parts[1:]):
        return "gostsum"
    return safe_tool_tag(tool_cmd)


def checksum_source_dir(project, subdir_name):
    source_subdir = "origin_bin" if subdir_name == "bin" else subdir_name
    return os.path.join(UNPACKED_DIR, project, source_subdir)


def streebog_work_blocks(size):
    # Полные блоки, блок дополнения и два заключительных сжатия.
    return size // STREEBOG_BLOCK_SIZE + 3


def calibrate_streebog(bits, sample_path):
    data = b""
    start = time.monotonic()
    if sample_path is not None:
        try:
            with open(sample_path, "rb") as source:
                data = source.read(STREEBOG_CALIBRATION_SIZE)
        except OSError:
            pass
    if len(data) != STREEBOG_CALIBRATION_SIZE:
        sample_path = None
        data = os.urandom(STREEBOG_CALIBRATION_SIZE)
        start = time.monotonic()
    with io.BytesIO(data) as sample:
        _streebog_hash_stream(sample, bits)
    elapsed = time.monotonic() - start
    return streebog_work_blocks(len(data)) / max(elapsed, 0.001), sample_path


def prepare_streebog_inputs(project, bits):
    files_by_subdir = {}
    estimates = []
    sample_path = None
    largest_size = STREEBOG_CALIBRATION_SIZE - 1
    for subdir_name in CHECKSUM_SECTIONS:
        target_dir = checksum_source_dir(project, subdir_name)
        if not os.path.isdir(target_dir):
            continue
        print("  [{}] Сбор списка файлов: {}".format(
            subdir_name, os.path.basename(target_dir)), flush=True)
        files = collect_files(target_dir)
        files_by_subdir[subdir_name] = files
        total_size = blocks = missing_sizes = 0
        for path in files:
            try:
                size = os.path.getsize(path)
            except OSError:
                missing_sizes += 1
                continue
            total_size += size
            blocks += streebog_work_blocks(size)
            if size > largest_size:
                sample_path, largest_size = path, size
        estimates.append((subdir_name, total_size, blocks, missing_sizes))

    if not estimates:
        return files_by_subdir

    print("Замер скорости встроенного Стрибога...", flush=True)
    blocks_per_second, sample_path = calibrate_streebog(bits, sample_path)
    sample_label = "проба в памяти"
    if sample_path is not None:
        sample_label = "начало файла {}".format(
            os.path.relpath(sample_path, os.path.join(UNPACKED_DIR, project)))
    print("Измеренная скорость: {:.2f} МиБ/с ({} КиБ, {}). "
          "Оценка времени приблизительная.".format(
              blocks_per_second * STREEBOG_BLOCK_SIZE / MIB,
              STREEBOG_CALIBRATION_SIZE // 1024, sample_label), flush=True)

    total_blocks = 0
    for subdir_name, total_size, blocks, missing_sizes in estimates:
        total_blocks += blocks
        print("  [ОЦЕНКА] {} | файлов: {} | {} байт ({:.2f} МиБ) | около {}".format(
            subdir_name, len(files_by_subdir[subdir_name]), total_size, total_size / MIB,
            timedelta(seconds=ceil(blocks / blocks_per_second))), flush=True)
        if missing_sizes:
            print("  [{}] Размер недоступен для {} файлов".format(
                subdir_name, missing_sizes), flush=True)
    print("  [ОЦЕНКА] По проекту: около {}".format(
        timedelta(seconds=ceil(total_blocks / blocks_per_second))), flush=True)
    return files_by_subdir


def process_subdir(project, subdir_name, cmd_parts, tool_tag,
                   batch_size=DEFAULT_BATCH_SIZE, threads=DEFAULT_THREADS, builtin=False, files=None):
    target_dir = checksum_source_dir(project, subdir_name)
    if not os.path.isdir(target_dir):
        print("  [SKIP] Нет каталога: {}".format(target_dir))
        return None

    started = time.monotonic()
    if files is None:
        print("  [{}] Сбор списка файлов: {}".format(
            subdir_name, os.path.basename(target_dir)), flush=True)
        files = collect_files(target_dir)
    # Отчёты bin и src имеют одинаковое имя, но разные каталоги.
    out_dir = os.path.join(RESULTS_DIR, project, "checksums", subdir_name)
    os.makedirs(out_dir, exist_ok=True)
    out_file = os.path.join(out_dir, "{}_{}.txt".format(project, tool_tag))

    kind = None if builtin else batch_kind(cmd_parts)
    mode = ("встроенный {}".format(builtin_label(cmd_parts[0])) if builtin
            else ("пакетный" if kind else "пофайловый"))
    batches = list(iter_batches(files, batch_size, cmd_parts))
    results = [None] * len(batches)
    errors, completed, fallback_count = 0, 0, 0
    total = len(files)
    last_progress = time.monotonic()
    print("  [{}] Файлов: {}; пакетов: {}; потоков: {}; режим: {}".format(
        subdir_name, total, len(batches), min(threads, len(batches)), mode), flush=True)

    if batches:
        with ThreadPoolExecutor(max_workers=min(threads, len(batches))) as pool:
            futures = {pool.submit(calc_batch, cmd_parts, batch, target_dir, kind, builtin): idx
                       for idx, batch in enumerate(batches)}
            for future in as_completed(futures):
                idx = futures[future]
                batch_lines, batch_errors, fallback = future.result()
                results[idx] = batch_lines
                completed += len(batches[idx])
                errors += len(batch_errors)
                fallback_count += int(fallback)
                for path, message in batch_errors:
                    print("  [ERROR] {}: {}".format(path, message), flush=True)
                now = time.monotonic()
                if completed == total or now - last_progress >= PROGRESS_INTERVAL:
                    elapsed = max(now - started, 0.001)
                    print("  [PROGRESS] {} {}/{} ({:.1f}%) | {:.0f} файлов/с | {:.1f} с".format(
                        subdir_name, completed, total, 100 * completed / total,
                        completed / elapsed, elapsed), flush=True)
                    last_progress = now

    if fallback_count:
        print("  [WARN] Пакетов пересчитано пофайлово: {}".format(fallback_count))
    lines = [line for batch_lines in results for line in batch_lines]

    with open(out_file, "w", encoding="utf-8", newline="\n") as f:
        for ln in lines:
            f.write(ln + "\n")

    print("  [{}] {:<3} -> {} (файлов: {}, ошибок: {}, время: {:.2f} с)".format(
        "OK" if errors == 0 else "WARN", subdir_name, out_file, len(lines), errors,
        time.monotonic() - started))
    return out_file


def main():
    parser = argparse.ArgumentParser(
        description="НАЗНАЧЕНИЕ: расчёт КС дистрибутива (origin_bin) и исходных текстов (src).",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""ВХОД: unpacked/PROJ/origin_bin/ и unpacked/PROJ/src/.
РЕЗУЛЬТАТ: results/PROJ/checksums/{bin,src}/PROJ_АЛГОРИТМ.txt.
ЗАВИСИМОСТИ: Python 3 и выбранная утилита КС в PATH.
Для --builtin достаточно Python 3.

ПРИМЕРЫ:
  ./checksums.py
  ./checksums.py --project PROJ --tool md5sum
  ./checksums.py --tool "rhash -G" --batch-size 1000 --threads 4
  ./checksums.py --tool sha256sum --threads 1
  ./checksums.py --tool cksum --builtin
  ./checksums.py --tool md5sum --builtin
  ./checksums.py --tool gost12-256 --builtin
  ./checksums.py --tool gost12-512 --builtin

ВАЖНО:
  Без --tool открывается меню (только интерактивно).
  --builtin действует с cksum, md5sum, gost12-256 и gost12-512.
  Встроенный Стрибог замеряет скорость на этой машине и показывает примерное
  время по суммарному размеру файлов перед расчётом каждого проекта.
  Без --builtin всегда используется выбранная внешняя утилита, без автозамены.
  Распакованные архивы и симлинки пропускаются; _dir/_unpack удаляются из путей.
  Имена файлов не меняются; некорректный UTF-8 экранируется в отчёте.
  Неизвестные команды и неподдерживаемые пакеты считаются пофайлово.
  Порядок и формат отчёта сохраняются; существующие отчёты перезаписываются."""
    )
    parser.add_argument("--project", action="append", default=None,
                        help="Имя проекта (можно несколько раз; по умолчанию все из unpacked/)")
    parser.add_argument("--tool", default=None,
                        help="Команда КС: md5sum, sha256sum, cksum, gostsum, 'rhash -G' или своя. "
                             "Для встроенного Стрибога: gost12-256, gost12-512")
    parser.add_argument("--builtin", action="store_true",
                        help="Встроенный расчёт без внешней утилиты для cksum, md5sum, gost12-256, gost12-512")
    parser.add_argument("--batch-size", type=positive_int, default=DEFAULT_BATCH_SIZE,
                        help="Максимум файлов в пакете (по умолчанию: %(default)s)")
    parser.add_argument("--threads", type=positive_int, default=DEFAULT_THREADS,
                        help="Параллельных пакетов (по умолчанию: %(default)s)")
    args = parser.parse_args()

    if not os.path.isdir(UNPACKED_DIR):
        print("[ERROR] Не найдена директория: {}".format(UNPACKED_DIR))
        sys.exit(1)

    tool_cmd = args.tool
    if not tool_cmd:
        if not sys.stdin.isatty():
            print("[ERROR] Не задан --tool при неинтерактивном запуске.")
            sys.exit(1)
        tool_cmd = choose_tool_interactive(builtin=args.builtin)

    cmd_parts = shlex.split(tool_cmd)
    if args.builtin and (len(cmd_parts) != 1 or cmd_parts[0] not in BUILTIN_TOOLS):
        parser.error("--builtin поддерживается для --tool cksum, md5sum, gost12-256 или gost12-512")
    if not args.builtin and not shutil.which(cmd_parts[0]):
        print("[ERROR] Утилита '{}' не найдена в PATH.".format(cmd_parts[0]))
        sys.exit(1)

    tool_tag = cmd_parts[0] if args.builtin else report_tool_tag(tool_cmd)
    projects = args.project or sorted(
        d for d in os.listdir(UNPACKED_DIR)
        if os.path.isdir(os.path.join(UNPACKED_DIR, d))
    )
    if not projects:
        print("[INFO] Проектов в {} не найдено.".format(UNPACKED_DIR))
        sys.exit(1)

    print("\nУтилита: {}".format(tool_cmd))
    streebog_bits = None
    if args.builtin:
        print("Реализация: встроенный {} (--builtin)".format(builtin_label(cmd_parts[0])))
        streebog_bits = BUILTIN_TOOLS[cmd_parts[0]]
    print("Размер пакета: {} | Потоков: {}".format(args.batch_size, args.threads))
    for proj in projects:
        print("\n[Проект: {}]".format(proj))
        files_by_subdir = prepare_streebog_inputs(proj, streebog_bits) if streebog_bits else {}
        for subdir_name in CHECKSUM_SECTIONS:
            process_subdir(proj, subdir_name, cmd_parts, tool_tag, args.batch_size,
                           args.threads, builtin=args.builtin, files=files_by_subdir.get(subdir_name))

    print("\nГотово. Результаты в {}/<PROJ>/checksums/bin/ и src/".format(RESULTS_DIR))


if __name__ == "__main__":
    main()
