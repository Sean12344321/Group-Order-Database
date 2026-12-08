#!/usr/bin/env python3
"""Generate streaming mock CSV data for the remaining 4 tables of group_order_app.

Reads existing seed CSVs (read-only):
  - dataset/seed_restaurants.csv
  - dataset/seed_menu_items.csv
  - dataset/seed_menu_options.csv

Streams schema-aligned CSVs directly to dataset/:
  - dataset/seed_users.csv
  - dataset/seed_group_orders.csv
  - dataset/seed_order_items.csv
  - dataset/seed_transaction_logs.csv

Presets (--users, default: 2000, fixed SEED=42):
  - --users 100  (2025-08-01 ~ 2026-01-31, 6 months):
      users=100, group_orders~2,400, order_items~11,000, transaction_logs~12,500
  - --users 2000 (2025-02-01 ~ 2026-11-30, 22 months, default):
      users=2,000, group_orders~110,000, order_items~810,000, transaction_logs~920,000

Usage:
  python3 scripts/generate_mock_data.py
  python3 scripts/generate_mock_data.py --users 2000
  python3 scripts/generate_mock_data.py --users 100
"""

from __future__ import annotations

import argparse
import csv
import heapq
import random
import re
from bisect import bisect_right
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path

SEED = 42

PRESETS: dict[int, dict[str, object]] = {
    100: {
        "start_date": date(2025, 8, 1),
        "end_date": date(2026, 1, 31),
        "initial_users": 18,
        "num_groups": 20,
        "target_orders": 2400,
        "part_counts": (2, 3, 4, 5, 6),
        "part_weights": (10, 22, 32, 24, 12),
        "two_item_prob": 0.13,
        "cancel_prob": 0.08,
        "topup_choices": (6000, 8000, 10000, 12000),  # cents ($60..$120)
        "withdraw_day_prob": 0.015,
    },
    2000: {
        "start_date": date(2025, 2, 1),
        "end_date": date(2026, 11, 30),
        "initial_users": 100,
        "num_groups": 250,
        "target_orders": 110000,
        "part_counts": (4, 5, 6, 7, 8, 9, 10),
        "part_weights": (8, 16, 24, 24, 16, 8, 4),
        "two_item_prob": 0.115,
        "cancel_prob": 0.075,
        "topup_choices": (8000, 10000, 12000, 14000),  # cents ($80..$140)
        "withdraw_day_prob": 0.014,
    },
}

FIRST_NAMES = (
    "Alex", "Allen", "Amy", "Andrew", "Angela", "Ben", "Brian", "Chloe", "Chris", "Claire",
    "Daniel", "David", "Derek", "Emily", "Eric", "Ethan", "Eva", "Frank", "Grace", "Hannah",
    "Henry", "Iris", "Jack", "James", "Jason", "Jenny", "Jessica", "John", "Joyce", "Justin",
    "Karen", "Kelly", "Kevin", "Laura", "Leo", "Lily", "Lucas", "Mark", "Megan", "Michael",
    "Michelle", "Nathan", "Nick", "Nina", "Olivia", "Oscar", "Patrick", "Paul", "Peter", "Rachel",
    "Ray", "Rebecca", "Ryan", "Sam", "Sarah", "Sean", "Sharon", "Sophia", "Steven", "Tina",
    "Tom", "Tony", "Victor", "Vivian", "Wendy", "William", "Yuki", "Zoe",
)

LAST_NAMES = (
    "Chang", "Chen", "Cheng", "Chiang", "Chiu", "Chou", "Chu", "Ho", "Hsieh", "Hsu",
    "Hu", "Huang", "Hung", "Kao", "Kuo", "Lai", "Lee", "Liao", "Lin", "Liu",
    "Lo", "Lu", "Ma", "Pan", "Peng", "Shen", "Shih", "Su", "Sun", "Sung",
    "Tang", "Tsai", "Tseng", "Wang", "Wei", "Wu", "Yang", "Yeh", "Yu", "Yuan",
)

BUILDINGS = (
    "CSIE Building", "EECS Building", "Engineering Building I", "Engineering Building II",
    "Engineering Building III", "Research Center", "Innovation Hall", "Science Building",
    "Life Science Building", "Management Building", "Main Library", "Student Activity Center",
)

# Context-aware freeform notes so desserts/drinks never receive savory notes like "Less salt"
NOTES_BY_KIND: dict[str, tuple[str, ...]] = {
    "hot_drink": (
        "Extra sleeve please",
        "No stirrer needed",
        "Extra napkins please",
        "Please pack separately",
    ),
    "cold_drink": (
        "No straw needed",
        "Please secure lid tightly",
        "Extra napkins please",
        "Please pack separately",
    ),
    "dessert": (
        "Please pack carefully",
        "No utensils needed",
        "Extra napkins please",
        "Please pack separately",
    ),
    "sushi": (
        "No chopsticks needed",
        "Extra soy sauce packets",
        "Extra napkins please",
        "Please pack separately",
    ),
    "salad": (
        "Dressing on the side",
        "No utensils needed",
        "Extra napkins please",
        "Please pack separately",
    ),
    "soup_noodle": (
        "Please secure lid tightly",
        "No utensils needed",
        "Extra napkins please",
        "Please pack separately",
    ),
    "pizza": (
        "Please cut neatly",
        "Extra napkins please",
        "Please pack separately",
    ),
    "cuttable_savory": (
        "Cut in half please",
        "Sauce on the side",
        "No utensils needed",
        "Extra napkins please",
        "Please pack separately",
    ),
    "savory": (
        "Less salt if possible",
        "Sauce on the side",
        "No utensils needed",
        "Extra napkins please",
        "Please pack separately",
    ),
    "general_safe": (
        "No utensils needed",
        "Extra napkins please",
        "Please pack separately",
    ),
}

HOT_DRINK_RE = re.compile(
    r"\b(coffee|espresso|latte|cappuccino|mocha|americano|macchiato|chai|hot tea|hot chocolate|cocoa)\b",
    re.IGNORECASE,
)
COLD_MARKER_RE = re.compile(r"\b(iced|ice|cold|frozen|frappe|blended|smoothie|shake|milkshake|slush)\b", re.IGNORECASE)
DRINK_RE = re.compile(
    r"\b(tea|boba|matcha|smoothie|soda|cola|coke|pepsi|sprite|lemonade|juice|beverages?|drinks?|milkshakes?|shakes?|water|frappe)\b",
    re.IGNORECASE,
)
DESSERT_RE = re.compile(
    r"\b(desserts?|cakes?|pies?|brownies?|cookies?|ice cream|sundaes?|gelato|yogurt|donuts?|doughnuts?|pastr\w*|cheesecakes?|churros?|tiramisu|custard|sorbet|muffins?|cupcakes?|sweets?|bakery|fudge|pudding|parfait|waffle cone)\b",
    re.IGNORECASE,
)
SUSHI_RE = re.compile(r"\b(sushi|sashimi|maki|nigiri|hand rolls?|california rolls?|poke)\b", re.IGNORECASE)
SALAD_RE = re.compile(r"\b(salads?|caesar|cobb)\b", re.IGNORECASE)
SOUP_NOODLE_RE = re.compile(r"\b(soups?|chowder|broth|ramen|pho|udon|noodles?|stew|chili)\b", re.IGNORECASE)
PIZZA_RE = re.compile(r"\b(pizza|calzone|flatbread)\b", re.IGNORECASE)
CUTTABLE_SAVORY_RE = re.compile(
    r"\b(burgers?|cheeseburgers?|sandwich\w*|subs?|hoagies?|cheesesteaks?|paninis?|wraps?|melts?|burritos?|quesadillas?|blt|club|gyros?|pita|bagels?)\b",
    re.IGNORECASE,
)
SAVORY_RE = re.compile(
    r"\b(chicken|wings?|tenders?|nuggets?|steaks?|ribeye|sirloin|beef|pork|ribs|bbq|tacos?|enchiladas?|nachos?|fajitas?|pasta|spaghetti|penne|fettuccine|lasagna|curry|fried rice|teriyaki|biryani|dumplings?|fries|onion rings?|fish|shrimp|salmon|seafood|omelets?|eggs?|bacon|sausage|entrees?|mains?)\b",
    re.IGNORECASE,
)
DESSERT_REST_RE = re.compile(r"\b(creamery|yogurt|ice cream|bakery|donuts?|doughnuts?|gelato|dessert|cupcake|cookie|sweets?)\b", re.IGNORECASE)
CAFE_REST_RE = re.compile(r"\b(coffee|roasters?|tea|boba|smoothie|juice)\b", re.IGNORECASE)

# Semantic conflict buckets so two mutually exclusive options (even with NULL category) are never paired.
# More specific / anchored patterns come first to avoid cross-bucket collisions (e.g. "Regular Ice" vs "Regular").
OPT_CONFLICT_BUCKETS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("ice", re.compile(r"\b(regular ice|less ice|light ice|no ice)\b", re.IGNORECASE)),
    ("steak_or_spice", re.compile(r"^(rare|medium rare|medium|medium well|well done|mild|spicy|extra spicy)$", re.IGNORECASE)),
    ("temp", re.compile(r"^(hot|iced|blended|warmed up|room temperature)$", re.IGNORECASE)),
    ("sweetness", re.compile(r"\b(full sweet|half sweet|lightly sweet|unsweetened)\b", re.IGNORECASE)),
    ("milk", re.compile(r"\b(whole milk|oat milk|almond milk|soy milk)\b", re.IGNORECASE)),
    ("roll_wrap", re.compile(r"\b(soy paper wrap|brown rice substitution|cucumber wrap)\b", re.IGNORECASE)),
    ("crust", re.compile(r"\b(hand-tossed|thin crust|stuffed crust|gluten-free crust)\b", re.IGNORECASE)),
    ("bread", re.compile(r"\b(brioche bun|pretzel bun|gluten-free bun|lettuce wrap|sourdough|ciabatta|whole wheat wrap|gluten-free bread)\b", re.IGNORECASE)),
    ("tortilla", re.compile(r"\b(soft corn tortilla|flour tortilla|crispy shell)\b", re.IGNORECASE)),
    ("pasta_shape", re.compile(r"^(spaghetti|penne|fettuccine|gluten-free penne)$", re.IGNORECASE)),
    ("wing_style", re.compile(r"^(bone-in|boneless)$", re.IGNORECASE)),
    ("egg_style", re.compile(r"^(scrambled|over easy|sunny-side up|egg whites)$", re.IGNORECASE)),
    ("dressing", re.compile(r"\b(caesar dressing|ranch dressing|balsamic vinaigrette|lemon herb vinaigrette)\b", re.IGNORECASE)),
    ("size", re.compile(r"\b(small|large|oz|portion)\b|^regular$", re.IGNORECASE)),
)


def classify_note_kind(item_cat: str, item_name: str, rest_name: str) -> str:
    """Classify an item for semantically safe freeform notes (using item + restaurant context)."""
    text = f"{item_cat} {item_name}"
    if HOT_DRINK_RE.search(text):
        return "cold_drink" if COLD_MARKER_RE.search(text) else "hot_drink"
    if DRINK_RE.search(text):
        return "cold_drink"
    if DESSERT_RE.search(text):
        return "dessert"
    if SUSHI_RE.search(text):
        return "sushi"
    if SALAD_RE.search(text):
        return "salad"
    if SOUP_NOODLE_RE.search(text):
        return "soup_noodle"
    if PIZZA_RE.search(text):
        return "pizza"
    if CUTTABLE_SAVORY_RE.search(text):
        return "cuttable_savory"
    if SAVORY_RE.search(text):
        return "savory"
    # Fall back to restaurant-type hint for branded item names (e.g., Cold Stone Creamery)
    if DESSERT_REST_RE.search(rest_name):
        return "dessert"
    if CAFE_REST_RE.search(rest_name):
        return "cold_drink"
    # Ambiguous item: only allow universally safe packaging/utensil notes
    return "general_safe"


def option_conflict_key(cat: str, opt_name: str, opt_id: str) -> str:
    """Group mutually exclusive options together even when menu_options.category is NULL."""
    for bucket, pattern in OPT_CONFLICT_BUCKETS:
        if pattern.search(opt_name):
            return f"__bucket_{bucket}"
    return cat if cat else f"__id_{opt_id}"


def fmt_cents(cents: int) -> str:
    sign = "-" if cents < 0 else ""
    a = abs(cents)
    return f"{sign}{a // 100}.{a % 100:02d}"


def parse_cents(value: str) -> int:
    return int((Decimal(value.strip()) * 100).to_integral_value())


def parse_dt(value: str) -> datetime:
    dt = datetime.fromisoformat(value.strip())
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def read_csv(path: Path) -> list[dict[str, str]]:
    if not path.is_file():
        raise FileNotFoundError(
            f"Missing input file: {path}. Run scripts/prepare_ubereats.py first."
        )
    with path.open("r", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def load_catalog(
    dataset_dir: Path,
) -> tuple[
    list[tuple[datetime, int]],
    dict[int, list[datetime]],
    dict[int, list[tuple[int, int]]],
    dict[int, list[list[tuple[str, int]]]],
    dict[int, tuple[str, ...]],
]:
    """Load restaurants, available menu items (sorted by created_at), grouped options, and safe notes."""
    rest_rows = read_csv(dataset_dir / "seed_restaurants.csv")
    item_rows = read_csv(dataset_dir / "seed_menu_items.csv")
    opt_rows = read_csv(dataset_dir / "seed_menu_options.csv")

    rest_created: dict[int, datetime] = {}
    rest_names: dict[int, str] = {}
    for r in rest_rows:
        rid = int(r["restaurant_id"])
        rest_created[rid] = parse_dt(r["created_at"])
        rest_names[rid] = (r.get("name") or "").strip()

    # Group menu_options by menu_item_id -> conflict-safe option groups
    opts_raw_by_item: dict[int, dict[str, list[tuple[str, int]]]] = defaultdict(lambda: defaultdict(list))
    for o in opt_rows:
        iid = int(o["menu_item_id"])
        cat = (o.get("category") or "").strip()
        name = (o.get("name") or "").strip()
        extra_c = parse_cents(o["extra_price"])
        label = f"{cat}: {name}" if cat else name
        cat_key = option_conflict_key(cat, name, o["menu_option_id"])
        opts_raw_by_item[iid][cat_key].append((label, extra_c))

    options_by_item: dict[int, list[list[tuple[str, int]]]] = {
        iid: list(groups.values()) for iid, groups in opts_raw_by_item.items()
    }

    # Collect available menu items with price > 0 per restaurant, sorted by item created_at
    # (Fallback to price >= 0 only if a restaurant has no priced available items)
    raw_avail: dict[int, list[tuple[datetime, int, int]]] = defaultdict(list)
    raw_zero: dict[int, list[tuple[datetime, int, int]]] = defaultdict(list)
    notes_by_item: dict[int, tuple[str, ...]] = {}
    for m in item_rows:
        if (m.get("is_available") or "").strip().lower() != "true":
            continue
        rid = int(m["restaurant_id"])
        if rid not in rest_created:
            continue
        iid = int(m["menu_item_id"])
        price_c = parse_cents(m["price"])
        dt = parse_dt(m["created_at"])
        note_kind = classify_note_kind(
            (m.get("category") or "").strip(),
            (m.get("name") or "").strip(),
            rest_names[rid],
        )
        notes_by_item[iid] = NOTES_BY_KIND[note_kind]
        if price_c > 0:
            raw_avail[rid].append((dt, iid, price_c))
        else:
            raw_zero[rid].append((dt, iid, price_c))

    rest_ready: list[tuple[datetime, int]] = []
    item_times_by_rest: dict[int, list[datetime]] = {}
    items_by_rest: dict[int, list[tuple[int, int]]] = {}

    for rid, r_dt in rest_created.items():
        pool = raw_avail.get(rid) or raw_zero.get(rid)
        if not pool:
            continue
        pool.sort(key=lambda x: x[0])
        earliest_item_dt = pool[0][0]
        ready_dt = r_dt if r_dt >= earliest_item_dt else earliest_item_dt
        rest_ready.append((ready_dt, rid))
        item_times_by_rest[rid] = [x[0] for x in pool]
        items_by_rest[rid] = [(x[1], x[2]) for x in pool]

    rest_ready.sort(key=lambda x: x[0])
    if not rest_ready:
        raise RuntimeError("No restaurants with available menu items found in dataset/seed_*.csv.")

    return rest_ready, item_times_by_rest, items_by_rest, options_by_item, notes_by_item


def build_user_schedule(
    num_users: int,
    initial_users: int,
    num_groups: int,
    start_date: date,
    end_date: date,
    rng: random.Random,
) -> tuple[list[dict[str, object]], dict[date, list[int]]]:
    """Build deterministic user registration schedule along a realistic growth curve."""
    total_days = (end_date - start_date).days
    reg_dates: list[date] = [start_date] * initial_users

    # Remaining users register smoothly over the period (mild S-curve / concave growth)
    remaining = num_users - initial_users
    for _ in range(remaining):
        # Mix uniform + slight front-loaded beta(1.3, 1.1) for organic adoption curve
        u = rng.betavariate(1.3, 1.1)
        day_idx = max(1, min(total_days, int(u * total_days) + 1))
        reg_dates.append(start_date + timedelta(days=day_idx))

    used_phones: set[str] = set()
    raw_users: list[tuple[datetime, str, str, int]] = []

    for idx, reg_day in enumerate(reg_dates):
        # Register early in the day (00:05..01:30 UTC) so users are ready before daytime group orders
        reg_dt = datetime.combine(reg_day, time(0, 5, 0), tzinfo=timezone.utc) + timedelta(
            seconds=rng.randint(0, 85 * 60)
        )
        while True:
            phone = f"09{rng.randint(10, 89):02d}-{rng.randint(100, 999):03d}-{rng.randint(100, 999):03d}"
            if phone not in used_phones:
                used_phones.add(phone)
                break
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        # Add middle initial for larger user pools to keep names varied
        name = f"{first} {chr(65 + rng.randint(0, 25))}. {last}" if num_users > 500 else f"{first} {last}"
        group_id = idx % num_groups
        raw_users.append((reg_dt, name, phone, group_id))

    raw_users.sort(key=lambda x: x[0])

    users: list[dict[str, object]] = []
    users_by_day: dict[date, list[int]] = defaultdict(list)
    for uid, (reg_dt, name, phone, group_id) in enumerate(raw_users, start=1):
        users.append(
            {
                "user_id": uid,
                "name": name,
                "phone_number": phone,
                "created_at": reg_dt,
                "group_id": group_id,
            }
        )
        users_by_day[reg_dt.date()].append(uid)

    return users, users_by_day


def build_workday_order_plan(
    start_date: date,
    end_date: date,
    users_by_day: dict[date, list[int]],
    num_users: int,
    target_orders: int,
) -> dict[date, int]:
    """Allocate daily group_order counts across Mon-Fri workdays, scaling with active user growth."""
    workdays: list[date] = []
    weights: list[float] = []
    active_so_far = 0

    cur = start_date
    while cur <= end_date:
        active_so_far += len(users_by_day.get(cur, ()))
        if cur.weekday() < 5 and active_so_far > 0:
            workdays.append(cur)
            # Smoothly scale daily order volume with active user ratio (floor 0.20 so early days stay lively)
            ratio = active_so_far / num_users
            weights.append(0.20 + 0.80 * ratio)
        cur += timedelta(days=1)

    total_w = sum(weights)
    plan: dict[date, int] = {}
    assigned = 0
    for d, w in zip(workdays, weights):
        cnt = max(1, round(target_orders * (w / total_w)))
        plan[d] = cnt
        assigned += cnt

    # Adjust slight rounding drift on the final few workdays
    diff = target_orders - assigned
    if diff != 0 and workdays:
        step = 1 if diff > 0 else -1
        for i in range(abs(diff)):
            d = workdays[-(i % len(workdays)) - 1]
            if plan[d] + step >= 1:
                plan[d] += step

    return plan


def pick_options_fast(
    groups: list[list[tuple[str, int]]] | None,
    safe_notes: tuple[str, ...],
    rng: random.Random,
) -> tuple[int, str]:
    """Select 0..2 non-conflicting options or a semantically safe note for the item."""
    if not groups:
        if rng.random() < 0.18:
            return 0, safe_notes[rng.randrange(len(safe_notes))]
        return 0, ""

    if rng.random() > 0.60:
        if rng.random() < 0.12:
            return 0, safe_notes[rng.randrange(len(safe_notes))]
        return 0, ""

    n_groups = len(groups)
    if n_groups == 1 or rng.random() < 0.68:
        chosen_group = groups[rng.randrange(n_groups)]
        label, extra_c = chosen_group[rng.randrange(len(chosen_group))]
        return extra_c, label

    g1_idx = rng.randrange(n_groups)
    g2_idx = rng.randrange(n_groups - 1)
    if g2_idx >= g1_idx:
        g2_idx += 1
    l1, c1 = groups[g1_idx][rng.randrange(len(groups[g1_idx]))]
    l2, c2 = groups[g2_idx][rng.randrange(len(groups[g2_idx]))]
    return c1 + c2, f"{l1}, {l2}"


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate streaming mock CSVs for users, group_orders, order_items, and transaction_logs."
    )
    parser.add_argument(
        "--users",
        type=int,
        choices=(100, 2000),
        default=2000,
        help="Target user scale: 100 (6 months) or 2000 (22 months, default).",
    )
    args = parser.parse_args()

    cfg = PRESETS[args.users]
    rng = random.Random(SEED)
    dataset_dir = Path(__file__).resolve().parent.parent / "dataset"

    start_date: date = cfg["start_date"]  # type: ignore[assignment]
    end_date: date = cfg["end_date"]  # type: ignore[assignment]
    initial_users: int = cfg["initial_users"]  # type: ignore[assignment]
    num_groups: int = cfg["num_groups"]  # type: ignore[assignment]
    target_orders: int = cfg["target_orders"]  # type: ignore[assignment]
    part_counts: tuple[int, ...] = cfg["part_counts"]  # type: ignore[assignment]
    part_weights: tuple[int, ...] = cfg["part_weights"]  # type: ignore[assignment]
    two_item_prob: float = cfg["two_item_prob"]  # type: ignore[assignment]
    cancel_prob: float = cfg["cancel_prob"]  # type: ignore[assignment]
    topup_choices: tuple[int, ...] = cfg["topup_choices"]  # type: ignore[assignment]
    withdraw_day_prob: float = cfg["withdraw_day_prob"]  # type: ignore[assignment]

    # 1. Load prepared UberEats catalog
    rest_ready, item_times_by_rest, items_by_rest, options_by_item, notes_by_item = load_catalog(dataset_dir)
    rest_ready_times = [x[0] for x in rest_ready]
    rest_ready_ids = [x[1] for x in rest_ready]

    # Pre-assign a realistic delivery location per team/group
    group_locations = [
        f"{BUILDINGS[g % len(BUILDINGS)]} Room {201 + (g % 5) * 100 + (g % 25)}"
        for g in range(num_groups)
    ]

    # 2. Build user registration schedule and daily workday order plan
    users, users_by_day = build_user_schedule(
        num_users=args.users,
        initial_users=initial_users,
        num_groups=num_groups,
        start_date=start_date,
        end_date=end_date,
        rng=rng,
    )
    order_plan = build_workday_order_plan(
        start_date=start_date,
        end_date=end_date,
        users_by_day=users_by_day,
        num_users=args.users,
        target_orders=target_orders,
    )
    workday_list = sorted(order_plan.keys())
    recent_open_days = set(workday_list[-2:]) if len(workday_list) >= 2 else set(workday_list)

    # 3. Stream group_orders, order_items, and transaction_logs day-by-day
    balances_cents: dict[int, int] = {int(u["user_id"]): 0 for u in users}
    user_created_map: dict[int, datetime] = {int(u["user_id"]): u["created_at"] for u in users}  # type: ignore[misc]
    last_tx_dt_by_user: dict[int, datetime] = dict(user_created_map)
    active_users: list[int] = []
    active_by_group: list[list[int]] = [[] for _ in range(num_groups)]

    # Min-heap of pending refunds: (refund_at, seq_tiebreaker, uid, gid, amount_cents)
    pending_refunds: list[tuple[datetime, int, int, int, int]] = []
    refund_seq = 0

    next_go_id = 1
    next_oi_id = 1
    next_tx_id = 1
    tx_counts = defaultdict(int)
    status_counts = defaultdict(int)
    null_expected_delivery = 0
    null_custom_pref = 0

    go_path = dataset_dir / "seed_group_orders.csv"
    oi_path = dataset_dir / "seed_order_items.csv"
    tx_path = dataset_dir / "seed_transaction_logs.csv"
    users_path = dataset_dir / "seed_users.csv"

    with (
        go_path.open("w", newline="", encoding="utf-8") as f_go,
        oi_path.open("w", newline="", encoding="utf-8") as f_oi,
        tx_path.open("w", newline="", encoding="utf-8") as f_tx,
    ):
        w_go = csv.writer(f_go, lineterminator="\n")
        w_oi = csv.writer(f_oi, lineterminator="\n")
        w_tx = csv.writer(f_tx, lineterminator="\n")

        w_go.writerow(
            [
                "group_order_id",
                "host_user_id",
                "restaurant_id",
                "status",
                "delivery_location",
                "cutoff_time",
                "expected_delivery_time",
                "created_at",
            ]
        )
        w_oi.writerow(
            [
                "order_item_id",
                "group_order_id",
                "user_id",
                "menu_item_id",
                "quantity",
                "price",
                "custom_preference",
                "created_at",
            ]
        )
        w_tx.writerow(
            ["transaction_id", "user_id", "group_order_id", "transaction_type", "amount", "created_at"]
        )

        def emit_tx(uid: int, gid_val: int | str, tx_type: str, amount_c: int, tx_dt: datetime) -> None:
            nonlocal next_tx_id
            balances_cents[uid] += amount_c
            if tx_dt > last_tx_dt_by_user[uid]:
                last_tx_dt_by_user[uid] = tx_dt
            w_tx.writerow([next_tx_id, uid, gid_val, tx_type, fmt_cents(amount_c), tx_dt.isoformat()])
            next_tx_id += 1
            tx_counts[tx_type] += 1

        def flush_refunds_up_to(cutoff_dt: datetime) -> None:
            while pending_refunds and pending_refunds[0][0] <= cutoff_dt:
                ref_dt, _, r_uid, r_gid, r_amt = heapq.heappop(pending_refunds)
                emit_tx(r_uid, r_gid, "REFUND", r_amt, ref_dt)

        cur_day = start_date
        while cur_day <= end_date:
            # 3a. Register users joining today (early morning UTC 00:05..01:30) + initial DEPOSIT
            for uid in users_by_day.get(cur_day, ()):
                u = users[uid - 1]
                reg_dt: datetime = u["created_at"]  # type: ignore[assignment]
                flush_refunds_up_to(reg_dt)
                active_users.append(uid)
                active_by_group[int(u["group_id"])].append(uid)

                init_dep = rng.choice((6000, 8000, 10000, 12000, 15000))
                dep_dt = reg_dt + timedelta(seconds=rng.randint(60, 600))
                emit_tx(uid, "", "DEPOSIT", init_dep, dep_dt)

            # 3b. Simulate today's group orders in chronological order
            n_orders_today = order_plan.get(cur_day, 0)
            if n_orders_today > 0 and active_users:
                # Generate chronological order creation times (02:00..08:30 UTC, i.e., 10:00..16:30 UTC+8)
                day_base = datetime.combine(cur_day, time(2, 0, 0), tzinfo=timezone.utc)
                order_times = sorted(
                    day_base + timedelta(seconds=rng.randint(0, 390 * 60))
                    for _ in range(n_orders_today)
                )
                is_recent_day = cur_day in recent_open_days
                # Collect today's payment events so they are processed in strict pay_dt order
                # (guarantees running balance >= 0 at every exact timestamp even across overlapping orders)
                day_payments: list[tuple[datetime, int, int, int, datetime, str, datetime]] = []

                for go_created in order_times:
                    # Eligible restaurants: created_at <= go_created and has >=1 available item with created_at <= go_created
                    eligible_r_count = bisect_right(rest_ready_times, go_created)
                    if eligible_r_count == 0:
                        raise RuntimeError(
                            f"No restaurants available at {go_created.isoformat()}. "
                            f"Earliest ready restaurant is {rest_ready_times[0].isoformat()}."
                        )
                    rid = rest_ready_ids[rng.randrange(eligible_r_count)]
                    avail_item_count = bisect_right(item_times_by_rest[rid], go_created)
                    rest_items = items_by_rest[rid]

                    # Pick host from currently active users (and prefer teammates in same group)
                    host_uid = active_users[rng.randrange(len(active_users))]
                    host_group = int(users[host_uid - 1]["group_id"])
                    delivery_loc = group_locations[host_group]

                    cutoff_dt = go_created + timedelta(minutes=rng.randint(45, 150))

                    if is_recent_day:
                        r_stat = rng.random()
                        if r_stat < 0.30:
                            status = "OPEN"
                        elif r_stat < 0.60:
                            status = "RECEIVED"
                        elif r_stat < 0.60 + cancel_prob:
                            status = "CANCELLED"
                        else:
                            status = "DELIVERED"
                    else:
                        status = "CANCELLED" if rng.random() < cancel_prob else "DELIVERED"

                    has_expected = rng.random() < (0.88 if status in ("DELIVERED", "RECEIVED") else 0.55)
                    if has_expected:
                        expected_str = (cutoff_dt + timedelta(minutes=rng.randint(30, 75))).isoformat()
                    else:
                        expected_str = ""
                        null_expected_delivery += 1

                    gid = next_go_id
                    next_go_id += 1
                    status_counts[status] += 1

                    w_go.writerow(
                        [
                            gid,
                            host_uid,
                            rid,
                            status,
                            delivery_loc,
                            cutoff_dt.isoformat(),
                            expected_str,
                            go_created.isoformat(),
                        ]
                    )

                    # Pick participants: host + teammates (supplemented from active_users if group is still growing)
                    target_parts = min(
                        len(active_users),
                        rng.choices(part_counts, weights=part_weights, k=1)[0],
                    )
                    participants = [host_uid]
                    seen_p = {host_uid}

                    teammates = active_by_group[host_group]
                    if len(teammates) > 1 and len(participants) < target_parts:
                        need_from_team = min(len(teammates) - 1, target_parts - 1)
                        for cand in rng.sample(teammates, k=min(len(teammates), need_from_team + 1)):
                            if cand not in seen_p:
                                seen_p.add(cand)
                                participants.append(cand)
                                if len(participants) >= target_parts:
                                    break

                    while len(participants) < target_parts:
                        cand = active_users[rng.randrange(len(active_users))]
                        if cand not in seen_p:
                            seen_p.add(cand)
                            participants.append(cand)

                    window_sec = max(60, int((cutoff_dt - go_created).total_seconds()))

                    for uid in participants:
                        n_lines = 2 if rng.random() < two_item_prob else 1
                        user_cost_c = 0
                        last_item_dt = go_created

                        for _ in range(n_lines):
                            item_id, base_price_c = rest_items[rng.randrange(avail_item_count)]
                            extra_c, custom_pref = pick_options_fast(
                                options_by_item.get(item_id), notes_by_item[item_id], rng
                            )
                            if not custom_pref:
                                null_custom_pref += 1
                            unit_price_c = base_price_c + extra_c
                            q_roll = rng.random()
                            qty = 1 if q_roll < 0.78 else (2 if q_roll < 0.96 else 3)

                            item_dt = go_created + timedelta(seconds=rng.randint(10, window_sec - 10))
                            if item_dt > last_item_dt:
                                last_item_dt = item_dt

                            w_oi.writerow(
                                [
                                    next_oi_id,
                                    gid,
                                    uid,
                                    item_id,
                                    qty,
                                    fmt_cents(unit_price_c),
                                    custom_pref,
                                    item_dt.isoformat(),
                                ]
                            )
                            next_oi_id += 1
                            user_cost_c += unit_price_c * qty

                        if user_cost_c > 0:
                            pay_dt = last_item_dt + timedelta(seconds=rng.randint(1, 5))
                            day_payments.append((pay_dt, uid, gid, user_cost_c, go_created, status, cutoff_dt))

                # Process all payments of today in exact chronological pay_dt order
                day_payments.sort(key=lambda x: (x[0], x[2], x[1]))
                for pay_dt, uid, gid, user_cost_c, go_created, status, cutoff_dt in day_payments:
                    flush_refunds_up_to(pay_dt)

                    if balances_cents[uid] < user_cost_c:
                        shortfall = user_cost_c - balances_cents[uid]
                        base_topup = rng.choice(topup_choices)
                        topup_c = (
                            ((shortfall + 1999) // 2000) * 2000
                            if base_topup < shortfall
                            else base_topup
                        )
                        min_dep_dt = max(user_created_map[uid], last_tx_dt_by_user[uid], go_created)
                        dep_dt = max(min_dep_dt, pay_dt - timedelta(seconds=rng.randint(15, 240)))
                        if dep_dt > pay_dt:
                            dep_dt = pay_dt
                        emit_tx(uid, "", "DEPOSIT", topup_c, dep_dt)

                    emit_tx(uid, gid, "ORDER_PAYMENT", -user_cost_c, pay_dt)

                    if status == "CANCELLED":
                        ref_dt = cutoff_dt + timedelta(minutes=rng.randint(5, 45))
                        refund_seq += 1
                        heapq.heappush(pending_refunds, (ref_dt, refund_seq, uid, gid, user_cost_c))

                # 3c. End-of-day flush & occasional realistic WITHDRAWALs (12:00..14:00 UTC, sorted)
                eod_base = datetime.combine(cur_day, time(12, 0, 0), tzinfo=timezone.utc)
                flush_refunds_up_to(eod_base)
                n_withdraw_trials = max(1, int(len(active_users) * withdraw_day_prob))
                withdraw_times = sorted(
                    eod_base + timedelta(seconds=rng.randint(1, 7200))
                    for _ in range(n_withdraw_trials)
                )
                for w_dt in withdraw_times:
                    flush_refunds_up_to(w_dt)
                    uid = active_users[rng.randrange(len(active_users))]
                    bal = balances_cents[uid]
                    if bal >= 6000:
                        max_w = min(bal, 8000)
                        w_amt = (rng.randint(2, max_w // 1000)) * 1000  # $20..$80 in $10 steps, <= bal
                        emit_tx(uid, "", "WITHDRAWAL", -w_amt, w_dt)

            cur_day += timedelta(days=1)

        # Flush any remaining pending refunds after end_date
        while pending_refunds:
            ref_dt, _, r_uid, r_gid, r_amt = heapq.heappop(pending_refunds)
            emit_tx(r_uid, r_gid, "REFUND", r_amt, ref_dt)

    # 4. Write seed_users.csv with exact ledger-reconciled account_balance
    with users_path.open("w", newline="", encoding="utf-8") as f_u:
        w_u = csv.writer(f_u, lineterminator="\n")
        w_u.writerow(["user_id", "name", "phone_number", "account_balance", "created_at"])
        for u in users:
            uid = int(u["user_id"])
            bal = balances_cents[uid]
            if bal < 0:
                raise RuntimeError(f"Invariant violation: user {uid} ended with negative balance {bal}")
            w_u.writerow(
                [
                    uid,
                    u["name"],
                    u["phone_number"],
                    fmt_cents(bal),
                    u["created_at"].isoformat(),
                ]
            )

    total_go = next_go_id - 1
    total_oi = next_oi_id - 1
    total_tx = next_tx_id - 1
    avg_oi = total_oi / total_go if total_go else 0.0

    print(f"[done] Generated mock CSVs in {dataset_dir} (--users {args.users}, {start_date} ~ {end_date})")
    print(f"  seed_users.csv            : {len(users):,} rows")
    print(f"  seed_group_orders.csv     : {total_go:,} rows {dict(status_counts)} (null expected_delivery={null_expected_delivery:,})")
    print(f"  seed_order_items.csv      : {total_oi:,} rows (avg {avg_oi:.2f}/order, null custom_pref={null_custom_pref:,})")
    print(f"  seed_transaction_logs.csv : {total_tx:,} rows {dict(tx_counts)}")


if __name__ == "__main__":
    main()
