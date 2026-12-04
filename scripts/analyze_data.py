#!/usr/bin/env python3
"""Analyze and validate all 7 seed CSV files in dataset/.

Checks:
  - Total row counts for all tables
  - Distributions (avg / median / min / max):
      * menu_items per restaurant
      * menu_options per menu_item
      * order_items per group_order
  - Monthly growth trend: new users & new group_orders per month
  - Cross-table chronological causality checks
  - Financial ledger balance & payment/refund consistency checks
  - Per-column NULL counts and percentages

Usage:
  python3 scripts/analyze_data.py
"""

from __future__ import annotations

import csv
import statistics
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path


def parse_cents(val: str) -> int:
    return int((Decimal(val.strip()) * 100).to_integral_value())


def dt_lt(a: str, b: str) -> bool:
    """Fast UTC ISO-8601 comparison with datetime fallback for mixed timezones."""
    if a.endswith("+00:00") and b.endswith("+00:00"):
        return a < b
    return datetime.fromisoformat(a) < datetime.fromisoformat(b)


def dt_gt(a: str, b: str) -> bool:
    if a.endswith("+00:00") and b.endswith("+00:00"):
        return a > b
    return datetime.fromisoformat(a) > datetime.fromisoformat(b)


def print_dist(label: str, counts: list[int]) -> None:
    if not counts:
        print(f"{label}: no data")
        return
    print(
        f"{label}: avg={statistics.mean(counts):.2f}, "
        f"median={statistics.median(counts):.2f}, "
        f"min={min(counts)}, max={max(counts)}"
    )


def print_null_summary(table_name: str, cols: list[str], null_counts: dict[str, int], total: int) -> None:
    print(f"\n[{table_name}] NULL check ({total:,} rows):")
    for col in cols:
        nulls = null_counts.get(col, 0)
        pct = (nulls / total * 100) if total else 0.0
        print(f"  {col:<22}: {nulls:>7,} NULL ({pct:5.1f}%)")


def read_small_csv(path: Path) -> tuple[list[str], list[dict[str, str]], dict[str, int]]:
    if not path.is_file():
        raise FileNotFoundError(f"Missing seed file: {path}")
    rows: list[dict[str, str]] = []
    nulls: dict[str, int] = Counter()
    with path.open("r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        cols = list(reader.fieldnames or [])
        for row in reader:
            rows.append(row)
            for c in cols:
                if not (row.get(c) or "").strip():
                    nulls[c] += 1
    return cols, rows, nulls


def main() -> None:
    dataset_dir = Path(__file__).resolve().parent.parent / "dataset"

    # 1. Load catalog tables (restaurants, menu_items, menu_options)
    r_cols, restaurants, r_nulls = read_small_csv(dataset_dir / "seed_restaurants.csv")
    m_cols, menu_items, m_nulls = read_small_csv(dataset_dir / "seed_menu_items.csv")
    o_cols, menu_options, o_nulls = read_small_csv(dataset_dir / "seed_menu_options.csv")

    rest_created: dict[int, str] = {int(r["restaurant_id"]): r["created_at"].strip() for r in restaurants}
    item_info: dict[int, tuple[int, str]] = {
        int(m["menu_item_id"]): (int(m["restaurant_id"]), m["created_at"].strip()) for m in menu_items
    }

    items_per_rest_counter = Counter(int(m["restaurant_id"]) for m in menu_items)
    items_per_rest = [items_per_rest_counter.get(int(r["restaurant_id"]), 0) for r in restaurants]

    opts_per_item_counter = Counter(int(o["menu_item_id"]) for o in menu_options)
    opts_per_item = [opts_per_item_counter.get(int(m["menu_item_id"]), 0) for m in menu_items]
    items_with_opts = sum(1 for c in opts_per_item if c > 0)
    items_without_opts = len(opts_per_item) - items_with_opts

    # Check if mock tables exist
    mock_files = (
        dataset_dir / "seed_users.csv",
        dataset_dir / "seed_group_orders.csv",
        dataset_dir / "seed_order_items.csv",
        dataset_dir / "seed_transaction_logs.csv",
    )
    has_mock = all(p.is_file() for p in mock_files)

    if not has_mock:
        print(f"=== Seed Data Summary ({dataset_dir}) ===")
        print(f"Total restaurants : {len(restaurants):,}")
        print(f"Total menu_items  : {len(menu_items):,}")
        print(f"Total menu_options: {len(menu_options):,}")
        print()
        print_dist("Menu items per restaurant", items_per_rest)
        print_dist("Menu options per menu item", opts_per_item)
        print(f"Menu items with options   : {items_with_opts:,}/{len(menu_items):,} ({items_with_opts / len(menu_items) * 100:.1f}%)")
        print(f"Menu items without options: {items_without_opts:,}/{len(menu_items):,} ({items_without_opts / len(menu_items) * 100:.1f}%)")
        print_null_summary("restaurants", r_cols, r_nulls, len(restaurants))
        print_null_summary("menu_items", m_cols, m_nulls, len(menu_items))
        print_null_summary("menu_options", o_cols, o_nulls, len(menu_options))
        print("\n[info] Mock CSVs (seed_users/group_orders/order_items/transaction_logs) not found yet.")
        return

    # 2. Load users (small) and stream group_orders, order_items, transaction_logs
    u_cols, users, u_nulls = read_small_csv(dataset_dir / "seed_users.csv")
    user_created: dict[int, str] = {}
    user_balance_c: dict[int, int] = {}
    users_per_month: Counter[str] = Counter()
    for u in users:
        uid = int(u["user_id"])
        cdt = u["created_at"].strip()
        user_created[uid] = cdt
        user_balance_c[uid] = parse_cents(u["account_balance"])
        users_per_month[cdt[:7]] += 1

    # Stream seed_group_orders.csv
    go_nulls: dict[str, int] = Counter()
    go_status_counts: Counter[str] = Counter()
    orders_per_month: Counter[str] = Counter()
    # Store compact metadata per group_order_id: (rid, status, created_at, cutoff_time)
    go_meta: dict[int, tuple[int, str, str, str]] = {}
    go_total = 0

    err_go_before_rest = 0
    err_go_before_host = 0
    err_go_cutoff_before_created = 0
    err_go_expected_before_cutoff = 0

    with (dataset_dir / "seed_group_orders.csv").open("r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        go_cols = list(reader.fieldnames or [])
        for row in reader:
            go_total += 1
            for c in go_cols:
                if not (row.get(c) or "").strip():
                    go_nulls[c] += 1

            gid = int(row["group_order_id"])
            host_uid = int(row["host_user_id"])
            rid = int(row["restaurant_id"])
            status = row["status"].strip()
            created = row["created_at"].strip()
            cutoff = row["cutoff_time"].strip()
            expected = (row.get("expected_delivery_time") or "").strip()

            go_meta[gid] = (rid, status, created, cutoff)
            go_status_counts[status] += 1
            orders_per_month[created[:7]] += 1

            if rid not in rest_created or dt_lt(created, rest_created[rid]):
                err_go_before_rest += 1
            if host_uid not in user_created or dt_lt(created, user_created[host_uid]):
                err_go_before_host += 1
            if dt_lt(cutoff, created):
                err_go_cutoff_before_created += 1
            if expected and dt_lt(expected, cutoff):
                err_go_expected_before_cutoff += 1

    # Stream seed_order_items.csv
    oi_nulls: dict[str, int] = Counter()
    oi_per_go: Counter[int] = Counter()
    # Expected payment per (group_order_id, user_id) packed as gid * 1_000_000 + uid
    expected_pay_c: dict[int, int] = defaultdict(int)
    oi_total = 0

    err_oi_outside_go_window = 0
    err_oi_before_user = 0
    err_oi_before_menu_item = 0
    err_oi_wrong_restaurant = 0

    with (dataset_dir / "seed_order_items.csv").open("r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        oi_cols = list(reader.fieldnames or [])
        for row in reader:
            oi_total += 1
            for c in oi_cols:
                if not (row.get(c) or "").strip():
                    oi_nulls[c] += 1

            gid = int(row["group_order_id"])
            uid = int(row["user_id"])
            iid = int(row["menu_item_id"])
            qty = int(row["quantity"])
            price_c = parse_cents(row["price"])
            created = row["created_at"].strip()

            oi_per_go[gid] += 1
            expected_pay_c[gid * 1_000_000 + uid] += price_c * qty

            go_rid, _, go_created, go_cutoff = go_meta[gid]
            if dt_lt(created, go_created) or dt_gt(created, go_cutoff):
                err_oi_outside_go_window += 1
            if uid not in user_created or dt_lt(created, user_created[uid]):
                err_oi_before_user += 1
            item_rid, item_created = item_info[iid]
            if dt_lt(created, item_created):
                err_oi_before_menu_item += 1
            if item_rid != go_rid:
                err_oi_wrong_restaurant += 1

    # Stream seed_transaction_logs.csv
    tx_nulls: dict[str, int] = Counter()
    tx_type_counts: Counter[str] = Counter()
    ledger_c: dict[int, int] = defaultdict(int)
    actual_pay_c: dict[int, int] = defaultdict(int)
    actual_ref_c: dict[int, int] = defaultdict(int)
    tx_total = 0

    err_tx_before_user = 0
    err_tx_before_go = 0
    err_tx_check_rule = 0
    err_negative_running_bal = 0

    with (dataset_dir / "seed_transaction_logs.csv").open("r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        tx_cols = list(reader.fieldnames or [])
        for row in reader:
            tx_total += 1
            for c in tx_cols:
                if not (row.get(c) or "").strip():
                    tx_nulls[c] += 1

            uid = int(row["user_id"])
            gid_str = (row.get("group_order_id") or "").strip()
            tx_type = row["transaction_type"].strip()
            amt_c = parse_cents(row["amount"])
            created = row["created_at"].strip()

            tx_type_counts[tx_type] += 1
            ledger_c[uid] += amt_c
            if ledger_c[uid] < 0:
                err_negative_running_bal += 1

            if uid not in user_created or dt_lt(created, user_created[uid]):
                err_tx_before_user += 1

            if tx_type == "DEPOSIT":
                if gid_str or amt_c <= 0:
                    err_tx_check_rule += 1
            elif tx_type == "WITHDRAWAL":
                if gid_str or amt_c >= 0:
                    err_tx_check_rule += 1
            elif tx_type == "ORDER_PAYMENT":
                if not gid_str or amt_c >= 0:
                    err_tx_check_rule += 1
                else:
                    gid = int(gid_str)
                    if dt_lt(created, go_meta[gid][2]):
                        err_tx_before_go += 1
                    actual_pay_c[gid * 1_000_000 + uid] += -amt_c
            elif tx_type == "REFUND":
                if not gid_str or amt_c <= 0:
                    err_tx_check_rule += 1
                else:
                    gid = int(gid_str)
                    if dt_lt(created, go_meta[gid][2]):
                        err_tx_before_go += 1
                    actual_ref_c[gid * 1_000_000 + uid] += amt_c
            else:
                err_tx_check_rule += 1

    # Financial reconciliation checks
    balance_mismatches = sum(
        1 for uid, bal_c in user_balance_c.items() if bal_c != ledger_c.get(uid, 0)
    )
    payment_mismatches = sum(
        1 for key, exp_c in expected_pay_c.items() if exp_c > 0 and actual_pay_c.get(key, 0) != exp_c
    ) + sum(
        1 for key in actual_pay_c if key not in expected_pay_c
    )
    cancelled_refund_mismatches = 0
    for key, exp_c in expected_pay_c.items():
        if exp_c <= 0:
            continue
        gid = key // 1_000_000
        status = go_meta[gid][1]
        ref_c = actual_ref_c.get(key, 0)
        if status == "CANCELLED" and ref_c != exp_c:
            cancelled_refund_mismatches += 1
        elif status != "CANCELLED" and ref_c != 0:
            cancelled_refund_mismatches += 1

    oi_counts_list = [oi_per_go.get(gid, 0) for gid in go_meta]

    # 3. Print complete report
    print(f"=== Seed Data Summary ({dataset_dir}) ===")
    print(f"Total restaurants     : {len(restaurants):,}")
    print(f"Total menu_items      : {len(menu_items):,}")
    print(f"Total menu_options    : {len(menu_options):,}")
    print(f"Total users           : {len(users):,}")
    print(f"Total group_orders    : {go_total:,}  {dict(go_status_counts)}")
    print(f"Total order_items     : {oi_total:,}")
    print(f"Total transaction_logs: {tx_total:,}  {dict(tx_type_counts)}")
    print()

    print("=== Distribution Stats ===")
    print_dist("Menu items per restaurant ", items_per_rest)
    print_dist("Menu options per menu item", opts_per_item)
    print(f"  -> items with options   : {items_with_opts:,}/{len(menu_items):,} ({items_with_opts / len(menu_items) * 100:.1f}%)")
    print(f"  -> items without options: {items_without_opts:,}/{len(menu_items):,} ({items_without_opts / len(menu_items) * 100:.1f}%)")
    print_dist("Order items per group_order", oi_counts_list)
    print()

    print("=== Monthly Growth (New Users & New Group Orders) ===")
    all_months = sorted(set(users_per_month.keys()) | set(orders_per_month.keys()))
    print(f"{'Month':<10} {'New Users':>10} {'Cum Users':>10} {'New Orders':>12} {'Cum Orders':>12}")
    print("-" * 58)
    cum_u = 0
    cum_o = 0
    for ym in all_months:
        nu = users_per_month.get(ym, 0)
        no = orders_per_month.get(ym, 0)
        cum_u += nu
        cum_o += no
        print(f"{ym:<10} {nu:>10,} {cum_u:>10,} {no:>12,} {cum_o:>12,}")
    print()

    print("=== Time Causality & Consistency Checks (expected: all 0) ===")
    print(f"  group_orders.created_at < restaurants.created_at : {err_go_before_rest}")
    print(f"  group_orders.created_at < host.created_at        : {err_go_before_host}")
    print(f"  group_orders.cutoff_time < created_at            : {err_go_cutoff_before_created}")
    print(f"  group_orders.expected_delivery < cutoff_time     : {err_go_expected_before_cutoff}")
    print(f"  order_items outside [go.created_at, cutoff_time] : {err_oi_outside_go_window}")
    print(f"  order_items.created_at < user.created_at         : {err_oi_before_user}")
    print(f"  order_items.created_at < menu_item.created_at    : {err_oi_before_menu_item}")
    print(f"  order_items menu_item wrong restaurant           : {err_oi_wrong_restaurant}")
    print(f"  transaction_logs.created_at < user.created_at    : {err_tx_before_user}")
    print(f"  transaction_logs.created_at < go.created_at      : {err_tx_before_go}")
    print(f"  transaction_logs CHECK rule violations           : {err_tx_check_rule}")
    print()

    print("=== Financial Ledger Checks (expected: all 0) ===")
    print(f"  users.account_balance != SUM(tx.amount)          : {balance_mismatches}")
    print(f"  negative running balance moments (stream order)  : {err_negative_running_bal}")
    print(f"  ORDER_PAYMENT != SUM(order_items) mismatches     : {payment_mismatches}")
    print(f"  CANCELLED order REFUND mismatches                : {cancelled_refund_mismatches}")

    print_null_summary("restaurants", r_cols, r_nulls, len(restaurants))
    print_null_summary("menu_items", m_cols, m_nulls, len(menu_items))
    print_null_summary("menu_options", o_cols, o_nulls, len(menu_options))
    print_null_summary("users", u_cols, u_nulls, len(users))
    print_null_summary("group_orders", go_cols, go_nulls, go_total)
    print_null_summary("order_items", oi_cols, oi_nulls, oi_total)
    print_null_summary("transaction_logs", tx_cols, tx_nulls, tx_total)


if __name__ == "__main__":
    main()
