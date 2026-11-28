#!/usr/bin/env python3
"""Summarize paired DMF guest runs without discarding the measured samples."""

import argparse
import json
from pathlib import Path
import re
import statistics


def read_trials(folder, topology):
    source = (folder / "serial.log").read_text()
    if not re.search(r"^DMF_VM_PASS$", source, re.M):
        raise ValueError(f"guest did not pass: {folder}")
    trials = {}
    decoder = json.JSONDecoder()
    for event in re.finditer(r"^PERF_(BEFORE|BLOCK|AFTER) (lan|wan) ([123]) (4|128)\n", source, re.M):
        kind, actual_topology, run, block = event.groups()
        if actual_topology != topology:
            raise ValueError(f"unexpected topology: {actual_topology}")
        trial = trials.setdefault((int(run), int(block)), {"ram": {}})
        value, _ = decoder.raw_decode(source[event.end():])
        trial[kind.lower()] = value
    for event in re.finditer(r"^PERF_RAM (lan|wan) ([123]) (4|128) ([a-d]) (\d+) (\d+) (\d+)$", source, re.M):
        actual_topology, run, block, node, rss, peak, locked = event.groups()
        if actual_topology != topology:
            raise ValueError(f"unexpected topology: {actual_topology}")
        trials[(int(run), int(block))]["ram"][node] = {
            "rss_kib": int(rss), "peak_rss_kib": int(peak), "locked_kib": int(locked),
        }
    output = []
    for run in range(1, 4):
        for block in (4, 128):
            trial = trials[(run, block)]
            before, after = (trial[key]["export"] for key in ("before", "after"))
            delta = {key: after[key] - before[key] for key in (
                "local_reads", "remote_reads", "shadow_reads", "local_writes",
                "remote_writes", "shadow_only_writes", "io_errors",
            )}
            if delta["io_errors"] != 0 or set(trial["ram"]) != set("abcd"):
                raise ValueError(f"expected successful I/O and four RSS samples: {folder}")
            measurements = trial["block"]
            if measurements["block_bytes"] != block * 1024 or measurements["working_set_bytes"] != 4 * 1024**2:
                raise ValueError(f"mismatched workload: {folder}")
            for operation in ("read", "write"):
                stats = measurements[operation]
                stats.setdefault("iops", stats["mib_per_sec"] * 1024**2 / measurements["block_bytes"])
            output.append({
                "run": run, "block_kib": block, "measurements": measurements,
                "ram": trial["ram"], "export_counters": delta, "peers": trial["after"]["peers"],
            })
    return output


def median(rows, extract):
    return statistics.median(extract(row) for row in rows)


def report(stand, data):
    lines = [
        "# Сравнение DMF v0.1.1 и v0.2.0", "", "```text", stand.rstrip(), "```", "",
        "Замеры выполнены последовательно на одном хосте в QEMU. Для каждой пары версий использованы "
        "одинаковые ядро, 2 vCPU, 384 МиБ RAM, NBD-устройство, по 8 МиБ арены поставщика у всех четырёх узлов, "
        "1 МиБ дополнительной локальной арены у клиента и отдельный локальный shadow на ext4 через virtio. "
        "Стенд содержит две LAN и WireGuard с добавкой 5 мс на отправку в каждой стороне. "
        "При измерении клиент использует только одного указанного соседа в каждой топологии.", "",
        "Рабочий набор 4 МиБ, QD1, O_DIRECT, псевдослучайные данные с проверкой содержимого. "
        "Доступ 4 КиБ случайный, 128 КиБ последовательный. "
        "В каждой строке показана медиана трёх прогонов для каждого показателя. "
        "p99 для 128 КиБ оценивается по 32 операциям в прогоне. IOPS и МиБ/с используют "
        "сумму длительностей I/O. FLUSH измеряется отдельно и доступен в JSON.", "",
        "| Маршрут | Версия | Блок | I/O | p50, мкс | p95, мкс | p99, мкс | IOPS | МиБ/с |",
        "|---|---|---:|---|---:|---:|---:|---:|---:|",
    ]
    names = {"baseline": "v0.1.1", "candidate": "v0.2.0"}
    for topology, runs in data.items():
        for block in (4, 128):
            for operation in ("write", "read"):
                for key, rows in runs.items():
                    selected = [row for row in rows if row["block_kib"] == block]
                    values = [median(selected, lambda row: row["measurements"][operation][metric])
                              for metric in ("p50_us", "p95_us", "p99_us", "iops", "mib_per_sec")]
                    lines.append(f"| {topology.upper()} | {names[key]} | {block} КиБ | {operation} | "
                                 + " | ".join(f"{value:.2f}" for value in values) + " |")
    lines += [
        "", "## RAM процессов", "",
        "RSS замерен после каждой пары чтения и записи. Пиковый RSS и блокированная RAM получены "
        "из `VmHWM` и `VmLck` в `/proc/PID/status`. Суммарный RSS учитывает совместно отображаемые "
        "страницы в каждом процессе. Данные ниже выражены в МиБ.", "",
        "| Маршрут | Версия | RSS клиента, медиана | Пик RSS клиента | Суммарный RSS, медиана | Блокированная RAM, сумма |",
        "|---|---|---:|---:|---:|---:|",
    ]
    for topology, runs in data.items():
        for key, rows in runs.items():
            stats = [
                median(rows, lambda row: row["ram"]["a"]["rss_kib"]),
                max(row["ram"]["a"]["peak_rss_kib"] for row in rows),
                median(rows, lambda row: sum(proc["rss_kib"] for proc in row["ram"].values())),
                median(rows, lambda row: sum(proc["locked_kib"] for proc in row["ram"].values())),
            ]
            lines.append(f"| {topology.upper()} | {names[key]} | "
                         + " | ".join(f"{value / 1024:.2f}" for value in stats) + " |")
    lines += ["", "## Фактические маршруты чтения", "",
              "Сумма счётчиков страниц по трём прогонам. Адаптивный выбор может изменить маршрут "
              "при одинаковом блоковом запросе.", "",
              "| Маршрут | Версия | Блок | Локальная RAM | Удалённая RAM | Диск |",
              "|---|---|---:|---:|---:|---:|"]
    for topology, runs in data.items():
        for block in (4, 128):
            for key, rows in runs.items():
                totals = [sum(row["export_counters"][counter] for row in rows if row["block_kib"] == block)
                          for counter in ("local_reads", "remote_reads", "shadow_reads")]
                lines.append(f"| {topology.upper()} | {names[key]} | {block} КиБ | "
                             + " | ".join(str(value) for value in totals) + " |")
    lines += ["", "Детальные измерения, FLUSH, счётчики записи и состояние линков — в `comparison.json`.", ""]
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    folder = parser.parse_args().directory
    stand = (folder / "stand.txt").read_text()
    data = {topology: {version: read_trials(folder / f"{version}-{topology}", topology)
                       for version in ("baseline", "candidate")} for topology in ("lan", "wan")}
    (folder / "comparison.json").write_text(json.dumps({"stand": stand, "trials": data}, indent=2) + "\n")
    (folder / "comparison.md").write_text(report(stand, data))


if __name__ == "__main__":
    main()
