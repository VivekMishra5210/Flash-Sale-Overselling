"""Check a sale's invariants straight from Postgres (works even when the API is down).

    uv run python -m benchmark.invariant [SALE_ID]

Exits 0 if no check failed, 1 on a violation, 2 if the sale does not exist.
"""

import argparse
import asyncio
import sys
import uuid

from app.config import get_settings
from app.db.session import create_engine, create_sessionmaker
from app.services.invariants import InvariantReport, check_sale
from scripts.seed import DEMO_SALE_ID


async def load_report(sale_id: uuid.UUID) -> InvariantReport | None:
    engine = create_engine(get_settings().database_url, pool_size=1)
    try:
        async with create_sessionmaker(engine)() as session:
            return await check_sale(session, sale_id)
    finally:
        await engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description="Check a sale's invariants.")
    parser.add_argument("sale_id", type=uuid.UUID, nargs="?", default=DEMO_SALE_ID)
    args = parser.parse_args()

    report = asyncio.run(load_report(args.sale_id))
    if report is None:
        sys.stderr.write(f"no sale {args.sale_id}\n")
        return 2
    for check in report.checks:
        sys.stdout.write(f"{check.id}  {check.status.upper():<12} {check.name}: {check.detail}\n")
    sys.stdout.write("OK: no check failed\n" if report.ok else "VIOLATED\n")
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
