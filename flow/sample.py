"""Generate two independent files with known reconciliation outcomes."""

import argparse
import random
from datetime import date, timedelta
from pathlib import Path

HEADER = "id,day,cents"


def generate(folder, count=30000, seed=42):
    if not 1 <= count <= 10_000_000:
        raise ValueError("Use entre 1 y 10 000 000 operaciones.")
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    days = [(date(2026, 11, 1) + timedelta(days=i)).isoformat() for i in range(30)]
    with (
        (folder / "wallet.csv").open("w", encoding="utf8", newline="") as w,
        (folder / "bank.csv").open("w", encoding="utf8", newline="") as b,
    ):
        w.write(HEADER + "\n")
        b.write(HEADER + "\n")
        for i in range(1, count + 1):
            key = f"PF-{i:08}"
            day = rng.choice(days)
            amount = rng.randint(100, 45000)
            row = f"{key},{day},{amount}\n"
            w.write(row)
            if i % 137 == 0:
                w.write(row)
            if i % 71 == 0:
                continue
            if i % 53 == 0:
                b.write(f"{key},{day},{amount + (-1 if i % 2 else 5)}\n")
            else:
                b.write(row)
        for i in range(count // 200):
            b.write(f"BK-{i:08},{rng.choice(days)},{rng.randint(100, 35000)}\n")
        w.write("BAD-AMOUNT,2026-11-03,-10\nBAD-DATE,2026-11-31,500\n")
        b.write("CONFLICT,2026-11-18,3200\nCONFLICT,2026-11-18,3300\n")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--output", default="work/demo")
    p.add_argument("--count", type=int, default=30000)
    args = p.parse_args()
    generate(args.output, args.count)
