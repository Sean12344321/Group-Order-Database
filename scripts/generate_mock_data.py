#!/usr/bin/env python3
"""Generate mock CSV data for users, group_orders, order_items, and transaction_logs.

Reads prepared catalog CSVs (read-only):
  - dataset/seed_restaurants.csv
  - dataset/seed_menu_items.csv
  - dataset/seed_menu_options.csv

Writes 4 CSV files to dataset/ using streaming (low memory usage):
  - dataset/seed_users.csv
  - dataset/seed_group_orders.csv
  - dataset/seed_order_items.csv
  - dataset/seed_transaction_logs.csv

Order lifecycle timeline (strictly enforced):
  1. group_orders.created_at       (open order)
  2. order_items.created_at        (members order between created_at and cutoff_time)
  3. group_orders.cutoff_time      (stop accepting/modifying items)
  4. ORDER_PAYMENT.created_at      (charged 1-15 minutes AFTER cutoff_time)
  5. REFUND.created_at             (for CANCELLED orders: 5-45 minutes AFTER payment)

Usage:
  python3 scripts/generate_mock_data.py               # default: --users 2000
  python3 scripts/generate_mock_data.py --users 100
  python3 scripts/generate_mock_data.py --users 2000
"""

from __future__ import annotations

import argparse
import csv
import heapq
import random
import re
from bisect import bisect_right
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path

# =============================================================================
# 1. Configuration & Data Models
# =============================================================================

SEED = 42
UTC = timezone.utc


@dataclass(frozen=True)
class PresetConfig:
    """Scale settings for each supported --users preset."""

    start_date: date
    end_date: date
    initial_users: int
    num_groups: int
    target_orders: int
    participant_counts: tuple[int, ...]
    participant_weights: tuple[int, ...]
    two_item_probability: float
    cancel_probability: float
    topup_choices_cents: tuple[int, ...]
    daily_withdrawal_rate: float


PRESETS: dict[int, PresetConfig] = {
    100: PresetConfig(
        start_date=date(2025, 8, 1),
        end_date=date(2026, 1, 31),
        initial_users=18,
        num_groups=20,
        target_orders=2400,
        participant_counts=(2, 3, 4, 5, 6),
        participant_weights=(10, 22, 32, 24, 12),
        two_item_probability=0.13,
        cancel_probability=0.08,
        topup_choices_cents=(6000, 8000, 10000, 12000),  # $60 - $120
        daily_withdrawal_rate=0.015,
    ),
    2000: PresetConfig(
        start_date=date(2025, 2, 1),
        end_date=date(2026, 11, 30),
        initial_users=100,
        num_groups=250,
        target_orders=110000,
        participant_counts=(4, 5, 6, 7, 8, 9, 10),
        participant_weights=(8, 16, 24, 24, 16, 8, 4),
        two_item_probability=0.115,
        cancel_probability=0.075,
        topup_choices_cents=(8000, 10000, 12000, 14000),  # $80 - $140
        daily_withdrawal_rate=0.014,
    ),
}

# Payment happens 1-15 minutes after cutoff_time; refund happens 5-45 minutes after payment.
PAYMENT_DELAY_SECONDS_RANGE = (60, 15 * 60)
REFUND_DELAY_MINUTES_RANGE = (5, 45)
ORDER_OPEN_WINDOW_MINUTES_RANGE = (45, 150)
EXPECTED_DELIVERY_AFTER_CUTOFF_MINUTES_RANGE = (30, 75)


@dataclass(frozen=True)
class MenuItem:
    item_id: int
    price_cents: int
    created_at: datetime


@dataclass(frozen=True)
class MenuOption:
    label: str
    extra_cents: int


@dataclass(frozen=True)
class User:
    user_id: int
    name: str
    phone_number: str
    created_at: datetime
    group_id: int


@dataclass(frozen=True)
class PendingPayment:
    """A member's total charge for one group order, settled after cutoff_time."""

    pay_at: datetime
    group_order_id: int
    user_id: int
    total_cost_cents: int
    order_created_at: datetime
    cutoff_time: datetime
    status: str


@dataclass(frozen=True, order=True)
class PendingRefund:
    """Scheduled refund for a cancelled order (ordered by refund_at for heapq)."""

    refund_at: datetime
    sequence: int
    user_id: int
    group_order_id: int
    amount_cents: int


@dataclass
class Catalog:
    """Pre-indexed restaurant, menu item, option, and safe-note lookups."""

    ready_times: list[datetime]
    ready_restaurant_ids: list[int]
    item_times_by_rest: dict[int, list[datetime]]
    items_by_rest: dict[int, list[MenuItem]]
    option_groups_by_item: dict[int, list[list[MenuOption]]]
    safe_notes_by_item: dict[int, tuple[str, ...]]


# =============================================================================
# 2. Sample Text Pools & Semantic Preference Rules
# =============================================================================

FIRST_NAMES = (
    "Alex", "Allen", "Amy", "Andrew", "Angela", "Ben", "Brian", "Chloe",
    "Chris", "Claire", "Daniel", "David", "Derek", "Emily", "Eric", "Ethan",
    "Eva", "Frank", "Grace", "Hannah", "Henry", "Iris", "Jack", "James",
    "Jason", "Jenny", "Jessica", "John", "Joyce", "Justin", "Karen", "Kelly",
    "Kevin", "Laura", "Leo", "Lily", "Lucas", "Mark", "Megan", "Michael",
    "Michelle", "Nathan", "Nick", "Nina", "Olivia", "Oscar", "Patrick", "Paul",
    "Peter", "Rachel", "Ray", "Rebecca", "Ryan", "Sam", "Sarah", "Sean",
    "Sharon", "Sophia", "Steven", "Tina", "Tom", "Tony", "Victor", "Vivian",
    "Wendy", "William", "Yuki", "Zoe",
)

LAST_NAMES = (
    "Chang", "Chen", "Cheng", "Chiang", "Chiu", "Chou", "Chu", "Ho",
    "Hsieh", "Hsu", "Hu", "Huang", "Hung", "Kao", "Kuo", "Lai",
    "Lee", "Liao", "Lin", "Liu", "Lo", "Lu", "Ma", "Pan",
    "Peng", "Shen", "Shih", "Su", "Sun", "Sung", "Tang", "Tsai",
    "Tseng", "Wang", "Wei", "Wu", "Yang", "Yeh", "Yu", "Yuan",
)

BUILDINGS = (
    "CSIE Building",
    "EECS Building",
    "Engineering Building I",
    "Engineering Building II",
    "Engineering Building III",
    "Research Center",
    "Innovation Hall",
    "Science Building",
    "Life Science Building",
    "Management Building",
    "Main Library",
    "Student Activity Center",
)

# Freeform notes mapped to dish kind so desserts/drinks never get savory notes (e.g. "Less salt")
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
COLD_MARKER_RE = re.compile(
    r"\b(iced|ice|cold|frozen|frappe|blended|smoothie|shake|milkshake|slush)\b",
    re.IGNORECASE,
)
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
DESSERT_REST_RE = re.compile(
    r"\b(creamery|yogurt|ice cream|bakery|donuts?|doughnuts?|gelato|dessert|cupcake|cookie|sweets?)\b",
    re.IGNORECASE,
)
CAFE_REST_RE = re.compile(r"\b(coffee|roasters?|tea|boba|smoothie|juice)\b", re.IGNORECASE)

# Group mutually exclusive options into the same bucket even if menu_options.category is NULL.
# Specific/anchored patterns come first so "Regular Ice" matches "ice" rather than "size".
OPTION_CONFLICT_BUCKETS: tuple[tuple[str, re.Pattern[str]], ...] = (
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


# =============================================================================
# 3. Utility Helpers
# =============================================================================

def format_cents(cents: int) -> str:
    """Convert integer cents to SQL NUMERIC(12, 2) string (e.g. -1250 -> '-12.50')."""
    sign = "-" if cents < 0 else ""
    absolute = abs(cents)
    return f"{sign}{absolute // 100}.{absolute % 100:02d}"


def parse_cents(text: str) -> int:
    """Parse decimal currency text into exact integer cents (avoids float rounding errors)."""
    return int((Decimal(text.strip()) * 100).to_integral_value())


def parse_timestamp(text: str) -> datetime:
    dt = datetime.fromisoformat(text.strip())
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)


def read_csv_rows(path: Path) -> list[dict[str, str]]:
    if not path.is_file():
        raise FileNotFoundError(f"Missing input file: {path}. Run scripts/prepare_ubereats.py first.")
    with path.open("r", newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def classify_note_kind(item_category: str, item_name: str, restaurant_name: str) -> str:
    """Choose a dish kind for freeform notes using item and restaurant context."""
    item_text = f"{item_category} {item_name}"

    if HOT_DRINK_RE.search(item_text):
        return "cold_drink" if COLD_MARKER_RE.search(item_text) else "hot_drink"
    if DRINK_RE.search(item_text):
        return "cold_drink"
    if DESSERT_RE.search(item_text):
        return "dessert"
    if SUSHI_RE.search(item_text):
        return "sushi"
    if SALAD_RE.search(item_text):
        return "salad"
    if SOUP_NOODLE_RE.search(item_text):
        return "soup_noodle"
    if PIZZA_RE.search(item_text):
        return "pizza"
    if CUTTABLE_SAVORY_RE.search(item_text):
        return "cuttable_savory"
    if SAVORY_RE.search(item_text):
        return "savory"

    # Fallback to restaurant brand hints when item name is ambiguous (e.g. Cold Stone flavors)
    if DESSERT_REST_RE.search(restaurant_name):
        return "dessert"
    if CAFE_REST_RE.search(restaurant_name):
        return "cold_drink"

    return "general_safe"


def option_conflict_key(category: str, option_name: str, option_id: str) -> str:
    """Return a grouping key so two conflicting options cannot be picked together."""
    for bucket_name, pattern in OPTION_CONFLICT_BUCKETS:
        if pattern.search(option_name):
            return f"__bucket_{bucket_name}"
    if category:
        return category
    return f"__id_{option_id}"


# =============================================================================
# 4. Data Loading & Scheduling
# =============================================================================

def load_catalog(dataset_dir: Path) -> Catalog:
    """Load restaurants, available menu items (sorted by created_at), and grouped options."""
    restaurant_rows = read_csv_rows(dataset_dir / "seed_restaurants.csv")
    menu_item_rows = read_csv_rows(dataset_dir / "seed_menu_items.csv")
    option_rows = read_csv_rows(dataset_dir / "seed_menu_options.csv")

    restaurant_created_at: dict[int, datetime] = {}
    restaurant_names: dict[int, str] = {}
    for row in restaurant_rows:
        restaurant_id = int(row["restaurant_id"])
        restaurant_created_at[restaurant_id] = parse_timestamp(row["created_at"])
        restaurant_names[restaurant_id] = (row.get("name") or "").strip()

    # Build conflict-free option groups per menu item
    grouped_options: dict[int, dict[str, list[MenuOption]]] = defaultdict(lambda: defaultdict(list))
    for row in option_rows:
        item_id = int(row["menu_item_id"])
        category = (row.get("category") or "").strip()
        name = (row.get("name") or "").strip()
        extra_cents = parse_cents(row["extra_price"])
        label = f"{category}: {name}" if category else name
        conflict_key = option_conflict_key(category, name, row["menu_option_id"])
        grouped_options[item_id][conflict_key].append(MenuOption(label=label, extra_cents=extra_cents))

    option_groups_by_item = {
        item_id: list(groups.values()) for item_id, groups in grouped_options.items()
    }

    # Collect available items per restaurant (prefer price > 0 so payments are strictly negative)
    priced_items_by_rest: dict[int, list[MenuItem]] = defaultdict(list)
    free_items_by_rest: dict[int, list[MenuItem]] = defaultdict(list)
    safe_notes_by_item: dict[int, tuple[str, ...]] = {}

    for row in menu_item_rows:
        if (row.get("is_available") or "").strip().lower() != "true":
            continue
        restaurant_id = int(row["restaurant_id"])
        if restaurant_id not in restaurant_created_at:
            continue

        item_id = int(row["menu_item_id"])
        price_cents = parse_cents(row["price"])
        created_at = parse_timestamp(row["created_at"])
        item = MenuItem(item_id=item_id, price_cents=price_cents, created_at=created_at)

        note_kind = classify_note_kind(
            item_category=(row.get("category") or "").strip(),
            item_name=(row.get("name") or "").strip(),
            restaurant_name=restaurant_names[restaurant_id],
        )
        safe_notes_by_item[item_id] = NOTES_BY_KIND[note_kind]

        if price_cents > 0:
            priced_items_by_rest[restaurant_id].append(item)
        else:
            free_items_by_rest[restaurant_id].append(item)

    # A restaurant is ready for orders once both it and its earliest available item exist
    ready_restaurants: list[tuple[datetime, int]] = []
    item_times_by_rest: dict[int, list[datetime]] = {}
    items_by_rest: dict[int, list[MenuItem]] = {}

    for restaurant_id, rest_created_at in restaurant_created_at.items():
        items = priced_items_by_rest.get(restaurant_id) or free_items_by_rest.get(restaurant_id)
        if not items:
            continue
        items.sort(key=lambda item: item.created_at)
        ready_at = max(rest_created_at, items[0].created_at)
        ready_restaurants.append((ready_at, restaurant_id))
        item_times_by_rest[restaurant_id] = [item.created_at for item in items]
        items_by_rest[restaurant_id] = items

    if not ready_restaurants:
        raise RuntimeError("No restaurants with available menu items found in dataset/seed_*.csv.")

    ready_restaurants.sort(key=lambda pair: pair[0])
    return Catalog(
        ready_times=[pair[0] for pair in ready_restaurants],
        ready_restaurant_ids=[pair[1] for pair in ready_restaurants],
        item_times_by_rest=item_times_by_rest,
        items_by_rest=items_by_rest,
        option_groups_by_item=option_groups_by_item,
        safe_notes_by_item=safe_notes_by_item,
    )


def build_user_schedule(
    num_users: int,
    config: PresetConfig,
    rng: random.Random,
) -> tuple[list[User], dict[date, list[int]]]:
    """Generate users along a smooth growth curve starting on config.start_date."""
    total_days = (config.end_date - config.start_date).days
    registration_dates: list[date] = [config.start_date] * config.initial_users

    for _ in range(num_users - config.initial_users):
        progress = rng.betavariate(1.3, 1.1)
        day_offset = max(1, min(total_days, int(progress * total_days) + 1))
        registration_dates.append(config.start_date + timedelta(days=day_offset))

    used_phones: set[str] = set()
    pending_users: list[tuple[datetime, str, str, int]] = []

    for index, reg_day in enumerate(registration_dates):
        # Register early (00:05 - 01:30 UTC) so users can join orders opened later that day
        reg_at = datetime.combine(reg_day, time(0, 5), tzinfo=UTC) + timedelta(
            seconds=rng.randint(0, 85 * 60)
        )
        phone = generate_unique_taiwan_phone(used_phones, rng)
        name = generate_user_name(use_middle_initial=(num_users > 500), rng=rng)
        group_id = index % config.num_groups
        pending_users.append((reg_at, name, phone, group_id))

    pending_users.sort(key=lambda entry: entry[0])

    users: list[User] = []
    users_by_day: dict[date, list[int]] = defaultdict(list)
    for user_id, (reg_at, name, phone, group_id) in enumerate(pending_users, start=1):
        users.append(
            User(
                user_id=user_id,
                name=name,
                phone_number=phone,
                created_at=reg_at,
                group_id=group_id,
            )
        )
        users_by_day[reg_at.date()].append(user_id)

    return users, users_by_day


def generate_unique_taiwan_phone(used_phones: set[str], rng: random.Random) -> str:
    while True:
        phone = f"09{rng.randint(10, 89):02d}-{rng.randint(100, 999):03d}-{rng.randint(100, 999):03d}"
        if phone not in used_phones:
            used_phones.add(phone)
            return phone


def generate_user_name(use_middle_initial: bool, rng: random.Random) -> str:
    first = rng.choice(FIRST_NAMES)
    last = rng.choice(LAST_NAMES)
    if use_middle_initial:
        initial = chr(65 + rng.randint(0, 25))
        return f"{first} {initial}. {last}"
    return f"{first} {last}"


def build_workday_order_plan(
    config: PresetConfig,
    users_by_day: dict[date, list[int]],
    total_users: int,
) -> dict[date, int]:
    """Spread target_orders across Mon-Fri workdays, scaling up as users join."""
    workdays: list[date] = []
    weights: list[float] = []
    registered_so_far = 0

    current_day = config.start_date
    while current_day <= config.end_date:
        registered_so_far += len(users_by_day.get(current_day, ()))
        is_weekday = current_day.weekday() < 5
        if is_weekday and registered_so_far > 0:
            workdays.append(current_day)
            user_ratio = registered_so_far / total_users
            weights.append(0.20 + 0.80 * user_ratio)
        current_day += timedelta(days=1)

    total_weight = sum(weights)
    daily_counts: dict[date, int] = {}
    assigned = 0
    for day, weight in zip(workdays, weights):
        count = max(1, round(config.target_orders * (weight / total_weight)))
        daily_counts[day] = count
        assigned += count

    # Fix rounding difference across the last workdays
    difference = config.target_orders - assigned
    if difference != 0 and workdays:
        step = 1 if difference > 0 else -1
        for i in range(abs(difference)):
            day = workdays[-(i % len(workdays)) - 1]
            if daily_counts[day] + step >= 1:
                daily_counts[day] += step

    return daily_counts


# =============================================================================
# 5. Order & Transaction Simulation
# =============================================================================

def choose_custom_preference(
    option_groups: list[list[MenuOption]] | None,
    safe_notes: tuple[str, ...],
    rng: random.Random,
) -> tuple[int, str]:
    """Return (extra_cents, custom_preference) from non-conflicting options or safe notes."""
    if not option_groups:
        if rng.random() < 0.18:
            return 0, rng.choice(safe_notes)
        return 0, ""

    if rng.random() > 0.60:
        if rng.random() < 0.12:
            return 0, rng.choice(safe_notes)
        return 0, ""

    # Pick 1 option from 1 group (68%) or 1 option from each of 2 distinct groups (32%)
    num_groups_to_pick = 1 if (len(option_groups) == 1 or rng.random() < 0.68) else 2
    selected_groups = rng.sample(option_groups, k=num_groups_to_pick)

    total_extra = 0
    labels: list[str] = []
    for group in selected_groups:
        option = rng.choice(group)
        total_extra += option.extra_cents
        labels.append(option.label)

    return total_extra, ", ".join(labels)


def choose_order_status(is_recent_day: bool, cancel_prob: float, rng: random.Random) -> str:
    """Keep OPEN/RECEIVED orders only on the final two workdays; older orders are settled."""
    if not is_recent_day:
        return "CANCELLED" if rng.random() < cancel_prob else "DELIVERED"

    roll = rng.random()
    if roll < 0.30:
        return "OPEN"
    if roll < 0.60:
        return "RECEIVED"
    if roll < 0.60 + cancel_prob:
        return "CANCELLED"
    return "DELIVERED"


def choose_order_quantity(rng: random.Random) -> int:
    roll = rng.random()
    if roll < 0.78:
        return 1
    if roll < 0.96:
        return 2
    return 3


def choose_participants(
    host_user_id: int,
    teammates: list[int],
    active_users: list[int],
    config: PresetConfig,
    rng: random.Random,
) -> list[int]:
    """Select the host plus teammates (filling from all active users if the team is still small)."""
    desired_count = rng.choices(
        config.participant_counts,
        weights=config.participant_weights,
        k=1,
    )[0]
    target_count = min(len(active_users), desired_count)

    participants = [host_user_id]
    selected = {host_user_id}

    if len(teammates) > 1 and len(participants) < target_count:
        sample_size = min(len(teammates), target_count)
        for candidate in rng.sample(teammates, k=sample_size):
            if candidate not in selected:
                selected.add(candidate)
                participants.append(candidate)
                if len(participants) >= target_count:
                    return participants

    while len(participants) < target_count:
        candidate = rng.choice(active_users)
        if candidate not in selected:
            selected.add(candidate)
            participants.append(candidate)

    return participants


class LedgerSimulator:
    """Tracks running balances, pending refunds, and writes transaction_logs in time order."""

    def __init__(
        self,
        writer: csv.writer,
        users: list[User],
        topup_choices_cents: tuple[int, ...],
        rng: random.Random,
    ) -> None:
        self.writer = writer
        self.topup_choices_cents = topup_choices_cents
        self.rng = rng
        self.next_tx_id = 1
        self.balances_cents: dict[int, int] = {user.user_id: 0 for user in users}
        self.user_created_at: dict[int, datetime] = {user.user_id: user.created_at for user in users}
        self.last_tx_at: dict[int, datetime] = {user.user_id: user.created_at for user in users}
        self.pending_refunds: list[PendingRefund] = []
        self.refund_sequence = 0
        self.tx_type_counts: dict[str, int] = defaultdict(int)

    def record(
        self,
        user_id: int,
        group_order_id: int | None,
        tx_type: str,
        amount_cents: int,
        created_at: datetime,
    ) -> None:
        self.balances_cents[user_id] += amount_cents
        if created_at > self.last_tx_at[user_id]:
            self.last_tx_at[user_id] = created_at
        self.writer.writerow([
            self.next_tx_id,
            user_id,
            "" if group_order_id is None else group_order_id,
            tx_type,
            format_cents(amount_cents),
            created_at.isoformat(),
        ])
        self.next_tx_id += 1
        self.tx_type_counts[tx_type] += 1

    def flush_refunds_up_to(self, timestamp: datetime) -> None:
        while self.pending_refunds and self.pending_refunds[0].refund_at <= timestamp:
            refund = heapq.heappop(self.pending_refunds)
            self.record(
                user_id=refund.user_id,
                group_order_id=refund.group_order_id,
                tx_type="REFUND",
                amount_cents=refund.amount_cents,
                created_at=refund.refund_at,
            )

    def schedule_refund(
        self,
        payment: PendingPayment,
    ) -> None:
        delay_minutes = self.rng.randint(*REFUND_DELAY_MINUTES_RANGE)
        refund_at = payment.pay_at + timedelta(minutes=delay_minutes)
        self.refund_sequence += 1
        heapq.heappush(
            self.pending_refunds,
            PendingRefund(
                refund_at=refund_at,
                sequence=self.refund_sequence,
                user_id=payment.user_id,
                group_order_id=payment.group_order_id,
                amount_cents=payment.total_cost_cents,
            ),
        )

    def settle_payment(self, payment: PendingPayment) -> None:
        """Top up if needed, charge ORDER_PAYMENT after cutoff_time, and schedule refund if cancelled."""
        self.flush_refunds_up_to(payment.pay_at)

        user_id = payment.user_id
        if self.balances_cents[user_id] < payment.total_cost_cents:
            shortfall = payment.total_cost_cents - self.balances_cents[user_id]
            topup_cents = self._calculate_topup(shortfall)
            earliest_deposit = max(
                self.user_created_at[user_id],
                self.last_tx_at[user_id],
                payment.order_created_at,
            )
            deposit_at = payment.pay_at - timedelta(seconds=self.rng.randint(15, 240))
            deposit_at = min(payment.pay_at, max(earliest_deposit, deposit_at))
            self.record(
                user_id=user_id,
                group_order_id=None,
                tx_type="DEPOSIT",
                amount_cents=topup_cents,
                created_at=deposit_at,
            )

        self.record(
            user_id=user_id,
            group_order_id=payment.group_order_id,
            tx_type="ORDER_PAYMENT",
            amount_cents=-payment.total_cost_cents,
            created_at=payment.pay_at,
        )

        if payment.status == "CANCELLED":
            self.schedule_refund(payment)

    def _calculate_topup(self, shortfall_cents: int) -> int:
        preset_topup = self.rng.choice(self.topup_choices_cents)
        if preset_topup >= shortfall_cents:
            return preset_topup
        # Round up to the nearest $20 increment so balance covers the order
        return ((shortfall_cents + 1999) // 2000) * 2000


def write_users_csv(path: Path, users: list[User], balances_cents: dict[int, int]) -> None:
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(["user_id", "name", "phone_number", "account_balance", "created_at"])
        for user in users:
            balance = balances_cents[user.user_id]
            if balance < 0:
                raise RuntimeError(f"User {user.user_id} ended with negative balance: {balance}")
            writer.writerow([
                user.user_id,
                user.name,
                user.phone_number,
                format_cents(balance),
                user.created_at.isoformat(),
            ])


def simulate_all_days(
    config: PresetConfig,
    catalog: Catalog,
    users: list[User],
    users_by_day: dict[date, list[int]],
    order_plan: dict[date, int],
    dataset_dir: Path,
    rng: random.Random,
) -> dict[str, object]:
    """Run day-by-day simulation and stream all CSV outputs."""
    workdays = sorted(order_plan.keys())
    recent_days = set(workdays[-2:]) if len(workdays) >= 2 else set(workdays)
    group_locations = [
        f"{BUILDINGS[group_id % len(BUILDINGS)]} Room {201 + (group_id % 5) * 100 + (group_id % 25)}"
        for group_id in range(config.num_groups)
    ]

    active_users: list[int] = []
    active_by_group: list[list[int]] = [[] for _ in range(config.num_groups)]
    status_counts: dict[str, int] = defaultdict(int)
    next_order_id = 1
    next_order_item_id = 1
    null_expected_delivery = 0
    null_custom_pref = 0

    group_orders_path = dataset_dir / "seed_group_orders.csv"
    order_items_path = dataset_dir / "seed_order_items.csv"
    tx_logs_path = dataset_dir / "seed_transaction_logs.csv"
    users_path = dataset_dir / "seed_users.csv"

    with (
        group_orders_path.open("w", newline="", encoding="utf-8") as f_orders,
        order_items_path.open("w", newline="", encoding="utf-8") as f_items,
        tx_logs_path.open("w", newline="", encoding="utf-8") as f_tx,
    ):
        orders_writer = csv.writer(f_orders, lineterminator="\n")
        items_writer = csv.writer(f_items, lineterminator="\n")
        tx_writer = csv.writer(f_tx, lineterminator="\n")

        orders_writer.writerow([
            "group_order_id", "host_user_id", "restaurant_id", "status",
            "delivery_location", "cutoff_time", "expected_delivery_time", "created_at",
        ])
        items_writer.writerow([
            "order_item_id", "group_order_id", "user_id", "menu_item_id",
            "quantity", "price", "custom_preference", "created_at",
        ])
        tx_writer.writerow([
            "transaction_id", "user_id", "group_order_id",
            "transaction_type", "amount", "created_at",
        ])

        ledger = LedgerSimulator(tx_writer, users, config.topup_choices_cents, rng)

        current_day = config.start_date
        while current_day <= config.end_date:
            # Step A: Register today's new users and give each an initial deposit
            for user_id in users_by_day.get(current_day, ()):
                user = users[user_id - 1]
                ledger.flush_refunds_up_to(user.created_at)
                active_users.append(user_id)
                active_by_group[user.group_id].append(user_id)

                initial_deposit = rng.choice((6000, 8000, 10000, 12000, 15000))
                deposit_at = user.created_at + timedelta(seconds=rng.randint(60, 600))
                ledger.record(user_id, None, "DEPOSIT", initial_deposit, deposit_at)

            # Step B: Open today's group orders and record order_items before cutoff_time
            num_orders_today = order_plan.get(current_day, 0)
            if num_orders_today > 0 and active_users:
                day_open_base = datetime.combine(current_day, time(2, 0), tzinfo=UTC)  # 10:00 UTC+8
                order_open_times = sorted(
                    day_open_base + timedelta(seconds=rng.randint(0, 390 * 60))
                    for _ in range(num_orders_today)
                )
                is_recent_day = current_day in recent_days
                day_payments: list[PendingPayment] = []

                for order_created_at in order_open_times:
                    eligible_rest_count = bisect_right(catalog.ready_times, order_created_at)
                    if eligible_rest_count == 0:
                        raise RuntimeError(
                            f"No restaurants available at {order_created_at.isoformat()}. "
                            f"Earliest ready restaurant is {catalog.ready_times[0].isoformat()}."
                        )
                    restaurant_id = catalog.ready_restaurant_ids[rng.randrange(eligible_rest_count)]
                    available_item_count = bisect_right(
                        catalog.item_times_by_rest[restaurant_id], order_created_at
                    )
                    restaurant_items = catalog.items_by_rest[restaurant_id]

                    host_user_id = rng.choice(active_users)
                    host_group_id = users[host_user_id - 1].group_id
                    delivery_location = group_locations[host_group_id]

                    cutoff_time = order_created_at + timedelta(
                        minutes=rng.randint(*ORDER_OPEN_WINDOW_MINUTES_RANGE)
                    )
                    status = choose_order_status(is_recent_day, config.cancel_probability, rng)
                    status_counts[status] += 1

                    expected_delivery_prob = 0.88 if status in ("DELIVERED", "RECEIVED") else 0.55
                    if rng.random() < expected_delivery_prob:
                        expected_delivery = (
                            cutoff_time
                            + timedelta(minutes=rng.randint(*EXPECTED_DELIVERY_AFTER_CUTOFF_MINUTES_RANGE))
                        ).isoformat()
                    else:
                        expected_delivery = ""
                        null_expected_delivery += 1

                    group_order_id = next_order_id
                    next_order_id += 1
                    orders_writer.writerow([
                        group_order_id,
                        host_user_id,
                        restaurant_id,
                        status,
                        delivery_location,
                        cutoff_time.isoformat(),
                        expected_delivery,
                        order_created_at.isoformat(),
                    ])

                    participants = choose_participants(
                        host_user_id=host_user_id,
                        teammates=active_by_group[host_group_id],
                        active_users=active_users,
                        config=config,
                        rng=rng,
                    )
                    order_window_seconds = max(60, int((cutoff_time - order_created_at).total_seconds()))

                    for user_id in participants:
                        num_lines = 2 if rng.random() < config.two_item_probability else 1
                        member_total_cents = 0

                        for _ in range(num_lines):
                            menu_item = restaurant_items[rng.randrange(available_item_count)]
                            extra_cents, custom_pref = choose_custom_preference(
                                catalog.option_groups_by_item.get(menu_item.item_id),
                                catalog.safe_notes_by_item[menu_item.item_id],
                                rng,
                            )
                            if not custom_pref:
                                null_custom_pref += 1

                            unit_price_cents = menu_item.price_cents + extra_cents
                            quantity = choose_order_quantity(rng)
                            item_created_at = order_created_at + timedelta(
                                seconds=rng.randint(10, order_window_seconds - 10)
                            )

                            items_writer.writerow([
                                next_order_item_id,
                                group_order_id,
                                user_id,
                                menu_item.item_id,
                                quantity,
                                format_cents(unit_price_cents),
                                custom_pref,
                                item_created_at.isoformat(),
                            ])
                            next_order_item_id += 1
                            member_total_cents += unit_price_cents * quantity

                        # Charge the member AFTER cutoff_time so items can be cancelled before cutoff
                        if member_total_cents > 0:
                            pay_at = cutoff_time + timedelta(
                                seconds=rng.randint(*PAYMENT_DELAY_SECONDS_RANGE)
                            )
                            day_payments.append(
                                PendingPayment(
                                    pay_at=pay_at,
                                    group_order_id=group_order_id,
                                    user_id=user_id,
                                    total_cost_cents=member_total_cents,
                                    order_created_at=order_created_at,
                                    cutoff_time=cutoff_time,
                                    status=status,
                                )
                            )

                # Step C: Settle all payments for the day in strict pay_at order
                day_payments.sort(key=lambda p: (p.pay_at, p.group_order_id, p.user_id))
                for payment in day_payments:
                    ledger.settle_payment(payment)

                # Step D: End-of-day refund flush and occasional withdrawals (12:00 - 14:00 UTC)
                # Latest possible payment is 11:15 UTC; latest refund from today is 12:00 UTC.
                eod_base = datetime.combine(current_day, time(12, 0), tzinfo=UTC)
                ledger.flush_refunds_up_to(eod_base)

                num_withdrawal_trials = max(1, int(len(active_users) * config.daily_withdrawal_rate))
                withdrawal_times = sorted(
                    eod_base + timedelta(seconds=rng.randint(1, 7200))
                    for _ in range(num_withdrawal_trials)
                )
                for withdraw_at in withdrawal_times:
                    ledger.flush_refunds_up_to(withdraw_at)
                    user_id = rng.choice(active_users)
                    balance = ledger.balances_cents[user_id]
                    if balance >= 6000:
                        max_withdraw = min(balance, 8000)
                        withdraw_amount = rng.randint(2, max_withdraw // 1000) * 1000
                        ledger.record(user_id, None, "WITHDRAWAL", -withdraw_amount, withdraw_at)

            current_day += timedelta(days=1)

        # Flush any remaining scheduled refunds after end_date
        while ledger.pending_refunds:
            refund = heapq.heappop(ledger.pending_refunds)
            ledger.record(refund.user_id, refund.group_order_id, "REFUND", refund.amount_cents, refund.refund_at)

    write_users_csv(users_path, users, ledger.balances_cents)

    return {
        "total_users": len(users),
        "total_orders": next_order_id - 1,
        "total_order_items": next_order_item_id - 1,
        "total_transactions": ledger.next_tx_id - 1,
        "status_counts": dict(status_counts),
        "tx_type_counts": dict(ledger.tx_type_counts),
        "null_expected_delivery": null_expected_delivery,
        "null_custom_pref": null_custom_pref,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate mock CSVs for users, group_orders, order_items, and transaction_logs."
    )
    parser.add_argument(
        "--users",
        type=int,
        choices=(100, 2000),
        default=2000,
        help="Target user scale: 100 (6 months) or 2000 (22 months, default).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = PRESETS[args.users]
    rng = random.Random(SEED)
    dataset_dir = Path(__file__).resolve().parent.parent / "dataset"

    catalog = load_catalog(dataset_dir)
    users, users_by_day = build_user_schedule(args.users, config, rng)
    order_plan = build_workday_order_plan(config, users_by_day, total_users=args.users)

    summary = simulate_all_days(
        config=config,
        catalog=catalog,
        users=users,
        users_by_day=users_by_day,
        order_plan=order_plan,
        dataset_dir=dataset_dir,
        rng=rng,
    )

    total_orders = int(summary["total_orders"])
    total_items = int(summary["total_order_items"])
    avg_items = total_items / total_orders if total_orders else 0.0

    print(
        f"[done] Generated mock CSVs in {dataset_dir} "
        f"(--users {args.users}, {config.start_date} ~ {config.end_date})"
    )
    print(f"  seed_users.csv            : {summary['total_users']:,} rows")
    print(
        f"  seed_group_orders.csv     : {total_orders:,} rows {summary['status_counts']} "
        f"(null expected_delivery={summary['null_expected_delivery']:,})"
    )
    print(
        f"  seed_order_items.csv      : {total_items:,} rows "
        f"(avg {avg_items:.2f}/order, null custom_pref={summary['null_custom_pref']:,})"
    )
    print(
        f"  seed_transaction_logs.csv : {summary['total_transactions']:,} rows "
        f"{summary['tx_type_counts']}"
    )


if __name__ == "__main__":
    main()
