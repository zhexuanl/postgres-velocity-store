"""Calculate logical workload rates and conditional PostgreSQL capacity estimates."""

import argparse
from decimal import Decimal, InvalidOperation
from math import ceil


def nonnegative(value: str) -> Decimal:
    """Parse a finite, nonnegative workload input."""
    try:
        number = Decimal(value)
    except InvalidOperation as error:
        raise argparse.ArgumentTypeError("expected a finite nonnegative value") from error
    if not number.is_finite() or number < 0:
        raise argparse.ArgumentTypeError("expected a finite nonnegative value")
    return number


def main() -> None:
    """Print capacity figures in decimal units from stated inputs."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tps", type=nonnegative, default="10000")
    parser.add_argument("--fanout", type=nonnegative, default="5")
    parser.add_argument("--features", type=nonnegative, default="100")
    parser.add_argument("--entity-reads", type=nonnegative, default="50000")
    parser.add_argument("--history-days", type=nonnegative, default="365")
    parser.add_argument("--payload-bytes", type=nonnegative, default="64")
    parser.add_argument("--read-bytes", type=nonnegative, help="measured per entity read")
    parser.add_argument("--wal-bytes", type=nonnegative, help="measured per contribution")
    parser.add_argument("--shard-rate", type=nonnegative, help="measured contributions/s at the same read mix and SLO")
    parser.add_argument("--utilization", type=nonnegative, default="0.7")
    parser.add_argument("--peak-factor", type=nonnegative, default="1")
    args = parser.parse_args()
    if not 0 < args.utilization <= 1 or args.peak_factor < 1:
        parser.error("utilization must be in (0, 1] and peak factor at least 1")
    if args.shard_rate is not None and args.shard_rate == 0:
        parser.error("measured shard rate must be positive")

    contributions = args.tps * args.fanout
    retained = contributions * 86_400 * args.history_days
    print(f"Contributions/s          {contributions:,.2f}")
    print(f"Contributions/day        {contributions * 86_400:,.0f}")
    print(f"Retained contributions   {retained:,.0f}")
    print(f"Logical payload TB       {retained * args.payload_bytes / 10**12:,.4f}")
    print(f"Feature outputs/s        {args.tps * args.features:,.2f}")
    if args.read_bytes is not None:
        print(f"Read MB/s                {args.entity_reads * args.read_bytes / 10**6:,.2f}")
    if args.wal_bytes is not None:
        print(f"WAL MB/s                 {contributions * args.wal_bytes / 10**6:,.2f}")
    if args.shard_rate is not None:
        shards = ceil(contributions * args.peak_factor / (args.shard_rate * args.utilization))
        print(f"Balanced shard minimum   {shards}")


if __name__ == "__main__":
    main()
