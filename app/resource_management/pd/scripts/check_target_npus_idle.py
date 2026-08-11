#!/usr/bin/env python3
"""Fail closed when any selected physical Ascend device has a process."""

from __future__ import annotations

import argparse
import re
import subprocess


def command(*args: str) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout


def mapped_pairs(physical_ids: set[str]) -> set[tuple[int, int]]:
    pairs: set[tuple[int, int]] = set()
    found: set[str] = set()
    for line in command("npu-smi", "info", "-m").splitlines():
        fields = line.split()
        if len(fields) != 5 or fields[-1] != "Ascend910":
            continue
        npu_id, chip_id, _logical_id, physical_id, _name = fields
        if physical_id in physical_ids:
            pairs.add((int(npu_id), int(chip_id)))
            found.add(physical_id)
    missing = physical_ids - found
    if missing:
        raise RuntimeError(f"physical NPU mappings not found: {sorted(missing)}")
    return pairs


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--physical-ids", default="2,3,4,5,6,7")
    args = parser.parse_args()
    physical_ids = {value.strip() for value in args.physical_ids.split(",") if value.strip()}
    if not physical_ids:
        raise ValueError("at least one physical NPU ID is required")

    target_pairs = mapped_pairs(physical_ids)
    process_row = re.compile(r"^\|\s*(\d+)\s+(\d+)\s+\|\s*(\d+)\s+\|\s*([^|]+?)\s+\|")
    occupied: list[tuple[int, int, int, str]] = []
    in_process_table = False
    for line in command("npu-smi", "info").splitlines():
        if "Process id" in line and "Process memory" in line:
            in_process_table = True
            continue
        if not in_process_table:
            continue
        match = process_row.match(line)
        if not match:
            continue
        npu_id, chip_id, pid, process_name = match.groups()
        pair = (int(npu_id), int(chip_id))
        if pair in target_pairs:
            occupied.append((*pair, int(pid), process_name.strip()))

    if occupied:
        for npu_id, chip_id, pid, process_name in occupied:
            print(f"BUSY npu={npu_id} chip={chip_id} pid={pid} process={process_name}")
        raise SystemExit(2)
    print(f"PASS: physical NPU IDs {','.join(sorted(physical_ids, key=int))} are idle")


if __name__ == "__main__":
    main()

