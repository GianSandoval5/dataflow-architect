import argparse
from pathlib import Path

from . import sample
from .lake import run
from .report import publish
from .spark import session


def main():
    parser = argparse.ArgumentParser(
        description="Conciliación por instantánea de dos CSV completos"
    )
    parser.add_argument(
        "--input", type=Path, help="Directorio con bank.csv y wallet.csv"
    )
    parser.add_argument("--work", type=Path, default=Path("work"))
    parser.add_argument("--count", type=int, default=30000)
    args = parser.parse_args()
    folder = args.input or args.work / "demo"
    if not args.input:
        sample.generate(folder, args.count)
    for name in ("wallet.csv", "bank.csv"):
        with (folder / name).open(encoding="utf8") as f:
            if f.readline().rstrip("\r\n") != sample.HEADER:
                parser.error("Cabecera requerida: " + sample.HEADER)
    spark = session()
    try:
        gold, detail, meta = run(spark, folder.resolve(), args.work.resolve() / "lake")
        meta["demo"] = not args.input
        publish(gold, detail, meta, args.work / "public")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
