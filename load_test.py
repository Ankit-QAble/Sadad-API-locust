"""
Load test script for invoice payment API.
Reads (receiverid, amount) pairs from a CSV file and fires 4000-5000 requests
in 2-5 minutes using async HTTP.

CSV format (with header row):
    receiverid,amount
    123,50.00
    456,75.50
    ...
"""

import asyncio
import csv
import random
import time
import argparse
import sys
from pathlib import Path
from dataclasses import dataclass, field
from typing import List

import aiohttp

# ── Configuration ─────────────────────────────────────────────────────────────

API_URL = "https://aks-kafka-producer-sna.sadad.qa/api-v6/load-test/trigger-invoice-payment"
AUTH_TOKEN = "00214e03552d25746c06e450519e9fd15f0831ecc01110a42cf19ea315fb4ec4"

HEADERS = {
    "Content-Type": "application/json",
    "Authorization": AUTH_TOKEN,
}

# Fixed payload fields
GUEST_USER_ID = 4
TRANSACTION_MODE_ID = 1
CREDIT_CARD_PAYMENT_MODE_ID = 2
CELLNO = "974-58361234"

# ── Stats ─────────────────────────────────────────────────────────────────────

@dataclass
class Stats:
    success: int = 0
    failed: int = 0
    errors: List[str] = field(default_factory=list)
    latencies: List[float] = field(default_factory=list)

    def record(self, status: int, latency: float, error: str = None):
        self.latencies.append(latency)
        if error or status >= 400:
            self.failed += 1
            self.errors.append(error or f"HTTP {status}")
        else:
            self.success += 1

    def report(self, elapsed: float):
        total = self.success + self.failed
        avg_lat = sum(self.latencies) / len(self.latencies) if self.latencies else 0
        sorted_lat = sorted(self.latencies)
        p95 = sorted_lat[int(len(sorted_lat) * 0.95)] if sorted_lat else 0
        p99 = sorted_lat[int(len(sorted_lat) * 0.99)] if sorted_lat else 0

        print("\n" + "=" * 55)
        print("  LOAD TEST RESULTS")
        print("=" * 55)
        print(f"  Total requests : {total}")
        print(f"  Success (2xx)  : {self.success}")
        print(f"  Failed         : {self.failed}")
        print(f"  Duration       : {elapsed:.1f}s")
        print(f"  Throughput     : {total / elapsed:.1f} req/s")
        print(f"  Avg latency    : {avg_lat * 1000:.0f}ms")
        print(f"  p95 latency    : {p95 * 1000:.0f}ms")
        print(f"  p99 latency    : {p99 * 1000:.0f}ms")
        if self.errors:
            from collections import Counter
            top = Counter(self.errors).most_common(5)
            print(f"\n  Top errors:")
            for msg, count in top:
                print(f"    [{count:>4}x] {msg}")
        print("=" * 55)

# ── Core ──────────────────────────────────────────────────────────────────────

async def send_request(
    session: aiohttp.ClientSession,
    receiverid,
    amount,
    stats: Stats,
    semaphore: asyncio.Semaphore,
):
    payload = {
        "invoice_sender_id": receiverid,
        "guest_user_id": GUEST_USER_ID,
        "amount": amount,
        "transaction_mode_id": TRANSACTION_MODE_ID,
        "credit_card_payment_mode_id": CREDIT_CARD_PAYMENT_MODE_ID,
        "cellno": CELLNO,
    }
    async with semaphore:
        t0 = time.perf_counter()
        try:
            async with session.post(API_URL, json=payload, headers=HEADERS) as resp:
                await resp.read()  # drain body
                latency = time.perf_counter() - t0
                stats.record(resp.status, latency)
        except Exception as exc:
            latency = time.perf_counter() - t0
            stats.record(0, latency, str(exc))


async def run(rows: List[dict], total: int, concurrency: int, duration_secs: float):
    stats = Stats()
    semaphore = asyncio.Semaphore(concurrency)

    # Calculate inter-request delay to spread load across the target duration
    delay = duration_secs / total

    connector = aiohttp.TCPConnector(limit=concurrency, ssl=False)
    timeout = aiohttp.ClientTimeout(total=30)

    print(f"  Sending {total} requests over ~{duration_secs}s "
          f"({total/duration_secs:.1f} req/s, concurrency={concurrency})")
    print("  Press Ctrl+C to stop early.\n")

    t_start = time.perf_counter()
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        tasks = []
        for i in range(total):
            row = rows[i % len(rows)]
            task = asyncio.create_task(
                send_request(session, row["receiverid"], row["amount"], stats, semaphore)
            )
            tasks.append(task)

            # Throttle dispatch rate
            await asyncio.sleep(delay)

            # Live progress every 500 requests
            dispatched = i + 1
            if dispatched % 500 == 0:
                done = stats.success + stats.failed
                elapsed = time.perf_counter() - t_start
                print(f"  [{elapsed:5.1f}s] dispatched={dispatched} "
                      f"done={done} ok={stats.success} fail={stats.failed}")

        await asyncio.gather(*tasks, return_exceptions=True)

    elapsed = time.perf_counter() - t_start
    stats.report(elapsed)


def load_csv(path: str) -> List[dict]:
    rows = []
    with open(path, newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            rows.append({
                "receiverid": row["receiverid"].strip(),
                "amount": row["amount"].strip(),
            })
    if not rows:
        print("ERROR: CSV file is empty or has no data rows.")
        sys.exit(1)
    return rows


# ── CLI ───────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Invoice payment load tester")
    parser.add_argument("csv", help="Path to CSV file with receiverid,amount columns")
    parser.add_argument("-n", "--total", type=int, default=4500,
                        help="Total number of requests to send (default: 4500)")
    parser.add_argument("-d", "--duration", type=float, default=240,
                        help="Target duration in seconds (default: 240 = 4 min)")
    parser.add_argument("-c", "--concurrency", type=int, default=50,
                        help="Max concurrent requests (default: 50)")
    args = parser.parse_args()

    csv_path = Path("datasheet.csv")
    if not csv_path.exists():
        print(f"ERROR: CSV file not found: {csv_path}")
        sys.exit(1)

    rows = load_csv(str(csv_path))
    print(f"\n  Loaded {len(rows)} rows from {csv_path}")
    print(f"  Rows will be cycled if total > CSV length.\n")

    try:
        asyncio.run(run(rows, args.total, args.concurrency, args.duration))
    except KeyboardInterrupt:
        print("\n  Interrupted by user.")


if __name__ == "__main__":
    main()
