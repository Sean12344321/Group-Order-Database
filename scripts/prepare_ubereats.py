#!/usr/bin/env python3
"""Prepare clean, schema-aligned UberEats CSV files for PostgreSQL import.

Reads raw datasets (read-only):
  - dataset/restaurants.csv
  - dataset/restaurant-menus.csv

Writes pure CSV files directly to dataset/:
  - dataset/seed_restaurants.csv   (20 or 100 food-only restaurants)
  - dataset/seed_menu_items.csv    (3..50/rest; total 300..400 for 20, 1500..2000 for 100)
  - dataset/seed_menu_options.csv  (0..6/item; total 400..700 for 20, 2000..3500 for 100)

Usage:
  python3 scripts/prepare_ubereats.py
  python3 scripts/prepare_ubereats.py --restaurants 100
  python3 scripts/prepare_ubereats.py --restaurants 20
"""

from __future__ import annotations

import argparse
import csv
import html
import random
import re
import unicodedata
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path

SEED = 42

# Base count constraints (for 20 restaurants; scaled 5x for 100 restaurants)
BASE_RESTAURANTS = 20
MIN_ITEMS_PER_REST, MAX_ITEMS_PER_REST = 3, 50
BASE_ITEMS_MIN, BASE_ITEMS_MAX = 300, 400
MAX_OPTIONS_PER_ITEM = 6
BASE_OPTIONS_MIN, BASE_OPTIONS_MAX = 400, 700

# Schema limits (schema.sql)
MAX_REST_NAME, MAX_REST_PHONE = 200, 30
MAX_ITEM_CAT, MAX_ITEM_NAME = 120, 255
MAX_OPT_CAT, MAX_OPT_NAME = 100, 150
MAX_PRICE = Decimal("9999999999.99")

# Non-NULL retention ratios for nullable columns
PHONE_KEEP_RATIO = 0.85
HOURS_KEEP_RATIO = 0.82
ADDRESS_KEEP_RATIO = 0.90
ITEM_CAT_KEEP_RATIO = 0.80
OPT_CAT_KEEP_RATIO = 0.85
ITEM_AVAILABLE_RATIO = 0.92

BASE_START = datetime(2024, 1, 1, tzinfo=timezone.utc)
BASE_SPAN_SEC = int((datetime(2025, 10, 1, tzinfo=timezone.utc) - BASE_START).total_seconds())
MAX_MENU_LAG_SEC = 30 * 24 * 3600

PRICE_RE = re.compile(r"^(-?[0-9]+(?:\.[0-9]+)?)\s*USD$", re.IGNORECASE)
WS_RE = re.compile(r"\s+")
NON_NAME_CHAR_RE = re.compile(r"[^A-Za-z0-9 '()-]")
NON_TEXT_CHAR_RE = re.compile(r"[^A-Za-z0-9 '(),.-]")
HAS_LETTER_RE = re.compile(r"[A-Za-z]")
EMPTY_PARENS_RE = re.compile(r"\(\s*\)")

# Food-only filters
NON_FOOD_REST_RE = re.compile(
    r"\b(convenience|grocery|everyday essentials|pharmacy|drugstore|household|"
    r"personal care|beauty|pet|floral|flowers|retail|liquor|wine|spirits|"
    r"gas station|mini mart|mart|walgreens|cvs|7-eleven|rite aid|"
    r"dollar general|family dollar|dollar tree|target|walmart|costco|safeway|"
    r"kroger|publix|aldi|circle k|speedway|ampm|gnc|vitamin)\b",
    re.IGNORECASE,
)
FOOD_REST_CAT_RE = re.compile(
    r"\b(american|burgers?|pizza|sandwich\w*|mexican|asian|chinese|japanese|sushi|"
    r"thai|indian|italian|breakfast|brunch|coffee|tea|bakery|desserts?|chicken|"
    r"wings?|seafood|steak|bbq|barbecue|salads?|pasta|ramen|noodles?|korean|"
    r"vietnamese|mediterranean|greek|tacos?|fast food|cafe|diner|comfort food|"
    r"soul food|deli|ice cream|bubble tea|smoothie|hawaiian|middle eastern|latin)\b",
    re.IGNORECASE,
)
NON_FOOD_ITEM_RE = re.compile(
    r"\b(personal care|household|beauty|pharmacy|medicine|detergent|shampoo|"
    r"toothpaste|battery|paper towel|toilet paper|cleaning|laundry|pet food|"
    r"gift card|merchandise|t-shirt|tumbler|mug|bag fee)\b",
    re.IGNORECASE,
)

# Adjective / qualifier conflict patterns (exclude option group if dish name/category already states it)
CONFLICT_PATTERNS: dict[str, re.Pattern[str]] = {
    "size": re.compile(
        r"\b(small|sm|medium|med|large|lg|extra large|x-large|xl|xxl|mini|junior|jr|"
        r"kids?|king|jumbo|giant|mega|regular|half|whole|single|double|triple|"
        r"personal|family|party|slice|individual|tall|grande|venti|short|"
        r"\d+\s*(oz|ml|l|liter|inch|in|pc|pcs|piece|pieces|pack|ct|count))\b|\d+\"",
        re.IGNORECASE,
    ),
    "temp": re.compile(r"\b(hot|iced|ice|cold|frozen|blended|frappe|chilled|warm|steamed)\b", re.IGNORECASE),
    "ice": re.compile(r"\b(hot|warm|steamed|no ice|blended|frozen|frappe|milkshake|shake|smoothie|bottle|bottled|can|canned|espresso)\b", re.IGNORECASE),
    "sweetness": re.compile(r"\b(sweet|sweetened|unsweet|unsweetened|sugar[- ]?free|zero sugar|diet|no sugar|half sweet|less sweet)\b", re.IGNORECASE),
    "milk": re.compile(r"\b(oat|almond|soy|coconut|skim|whole milk|dairy[- ]?free|vegan|black|americano|espresso|water|soda|juice)\b", re.IGNORECASE),
    "spice": re.compile(r"\b(mild|medium|spicy|hot|extra hot|fiery|habanero|jalapeno|buffalo|nashville|szechuan|cajun|sweet)\b", re.IGNORECASE),
    "crust": re.compile(r"\b(thin|thick|deep dish|pan|stuffed|gluten[- ]?free|cauliflower|brooklyn|hand[- ]?tossed|sicilian|flatbread|slice)\b", re.IGNORECASE),
    "bread": re.compile(r"\b(brioche|pretzel|sourdough|wheat|ciabatta|croissant|rye|bagel|panini|wrap|lettuce wrap|gluten[- ]?free|hoagie|sub|pita)\b", re.IGNORECASE),
    "tortilla": re.compile(r"\b(corn|flour|crispy|hard shell|soft|bowl|crunchy)\b", re.IGNORECASE),
    "pasta_shape": re.compile(r"\b(spaghetti|penne|fettuccine|rigatoni|angel hair|lasagna|ravioli|gnocchi|ziti|macaroni|mac|linguine|tortellini)\b", re.IGNORECASE),
    "wing_style": re.compile(r"\b(boneless|bone[- ]?in|tender|nugget|strip|drum|flat)\b", re.IGNORECASE),
    "cheese": re.compile(r"\b(vegan|dairy[- ]?free|no cheese|cheddar|swiss|american|provolone|mozzarella|pepper jack|blue cheese)\b", re.IGNORECASE),
    "egg_prep": re.compile(r"\b(scrambled|fried|poached|boiled|over easy|sunny|omelet|omelette|benedict|egg white)\b", re.IGNORECASE),
    "steak_temp": re.compile(r"\b(rare|medium|well done|blackened|crispy|fried|chicken|pork|turkey|fish|salmon|shrimp|vegan|veggie)\b", re.IGNORECASE),
    "dressing": re.compile(r"\b(caesar|ranch|balsamic|greek|sesame|vinaigrette|cobb|thousand island|blue cheese)\b", re.IGNORECASE),
    "sushi_wrap": re.compile(r"\b(sashimi|nigiri|poke|bowl|soy paper|cucumber wrap)\b", re.IGNORECASE),
}

VEGAN_RE = re.compile(r"\b(vegan|plant[- ]?based|dairy[- ]?free)\b", re.IGNORECASE)
VEGETARIAN_RE = re.compile(r"\b(vegetarian|veggie|tofu)\b", re.IGNORECASE)
MEAT_OPT_RE = re.compile(r"\b(bacon|chicken|beef|pork|sausage|pepperoni|shrimp|salmon|meatball|chashu|prosciutto|ham|turkey)\b", re.IGNORECASE)
DAIRY_EGG_OPT_RE = re.compile(r"\b(cheese|milk|cream|butter|egg|ranch|caesar|alfredo|feta|mozzarella|cheddar|swiss|provolone|queso|sour cream)\b", re.IGNORECASE)

AREA_CODES = ("205", "206", "212", "213", "303", "305", "312", "404", "415", "512", "617", "713")
HOURS_CAFE = ("Mon-Sun 06:30-15:00", "Mon-Fri 07:00-16:00, Sat-Sun 07:30-17:00", "Mon-Sun 07:00-18:00")
HOURS_LATE = ("Mon-Thu 11:00-23:00, Fri-Sat 11:00-01:00, Sun 12:00-22:00", "Mon-Sun 11:00-23:30", "Mon-Sun 10:30-00:00")
HOURS_STD = ("Mon-Sun 11:00-21:30", "Mon-Fri 11:00-21:00, Sat-Sun 11:30-22:00", "Tue-Sun 11:30-21:00 (Mon Closed)")

OptItem = tuple[str, int, int]
OptGroup = tuple[str, str | None, tuple[OptItem, ...]]

# Domain-specific option pools (clean English only; strictly matched to dish type)
OPTION_POOLS: dict[str, tuple[OptGroup, ...]] = {
    "coffee_tea": (
        ("Drink Size", "size", (("Small (12 oz)", 0, 0), ("Medium (16 oz)", 0, 50), ("Large (20 oz)", 75, 125))),
        ("Temperature", "temp", (("Hot", 0, 0), ("Iced", 0, 50), ("Blended", 50, 100))),
        ("Ice Level", "ice", (("Regular Ice", 0, 0), ("Less Ice", 0, 0), ("No Ice", 0, 0))),
        ("Sweetness", "sweetness", (("Full Sweet", 0, 0), ("Half Sweet", 0, 0), ("Lightly Sweet", 0, 0), ("Unsweetened", 0, 0))),
        ("Milk Option", "milk", (("Whole Milk", 0, 0), ("Oat Milk", 75, 100), ("Almond Milk", 75, 100), ("Soy Milk", 50, 75))),
        ("Toppings", None, (("Boba Pearls", 75, 100), ("Whipped Cream", 50, 75), ("Cold Foam", 75, 125), ("Extra Espresso Shot", 100, 150))),
    ),
    "cold_drink": (
        ("Cup Size", "size", (("Regular (16 oz)", 0, 0), ("Medium (22 oz)", 25, 75), ("Large (32 oz)", 75, 125))),
        ("Ice Level", "ice", (("Regular Ice", 0, 0), ("Light Ice", 0, 0), ("No Ice", 0, 0))),
        ("Add-ins", None, (("Fresh Lemon Wedge", 0, 25), ("Fresh Lime Wedge", 0, 25), ("Cherry Flavor Shot", 25, 50))),
    ),
    "pizza": (
        ("Crust Style", "crust", (("Hand-Tossed", 0, 0), ("Thin Crust", 0, 0), ("Stuffed Crust", 200, 300), ("Gluten-Free Crust", 250, 350))),
        ("Sauce", None, (("Classic Marinara", 0, 0), ("Garlic White Sauce", 50, 100), ("Basil Pesto", 75, 125), ("Extra Sauce", 50, 75))),
        ("Extra Toppings", None, (("Extra Mozzarella", 125, 200), ("Pepperoni", 150, 225), ("Mushrooms", 100, 150), ("Jalapenos", 75, 125), ("Black Olives", 100, 150))),
        ("Dipping Sauce", None, (("Ranch Dip", 50, 100), ("Garlic Butter", 50, 100), ("Hot Honey Drizzle", 100, 150))),
    ),
    "burger": (
        ("Bun Choice", "bread", (("Brioche Bun", 0, 50), ("Pretzel Bun", 75, 125), ("Gluten-Free Bun", 150, 225), ("Lettuce Wrap", 0, 50))),
        ("Cooking Temp", "steak_temp", (("Medium Rare", 0, 0), ("Medium", 0, 0), ("Medium Well", 0, 0), ("Well Done", 0, 0))),
        ("Cheese", "cheese", (("American Cheese", 75, 100), ("Aged Cheddar", 75, 125), ("Pepper Jack", 75, 125), ("Swiss Cheese", 75, 125))),
        ("Add-ons", None, (("Smoked Bacon", 150, 225), ("Avocado", 150, 200), ("Fried Egg", 125, 175), ("Sauteed Mushrooms", 100, 150))),
        ("Side Upgrade", None, (("French Fries", 200, 300), ("Sweet Potato Fries", 275, 350), ("Onion Rings", 275, 350))),
    ),
    "sandwich": (
        ("Bread or Wrap", "bread", (("Sourdough", 0, 50), ("Ciabatta", 50, 100), ("Whole Wheat Wrap", 0, 50), ("Gluten-Free Bread", 150, 225))),
        ("Cheese", "cheese", (("Provolone", 75, 100), ("Swiss Cheese", 75, 100), ("Sharp Cheddar", 75, 100))),
        ("Extras", None, (("Crispy Bacon", 150, 225), ("Avocado", 150, 200), ("Roasted Red Peppers", 75, 125), ("Chipotle Mayo", 0, 50))),
        ("Preparation", None, (("Toasted", 0, 0), ("Cut in Half", 0, 0), ("Sauce on the Side", 0, 0))),
    ),
    "wings": (
        ("Wing Style", "wing_style", (("Bone-In", 0, 0), ("Boneless", 0, 0), ("Extra Crispy", 0, 50))),
        ("Wing Sauce", "spice", (("Honey BBQ", 0, 50), ("Garlic Parmesan", 50, 100), ("Lemon Pepper Rub", 0, 50), ("Buffalo Mild", 0, 0), ("Mango Habanero", 50, 100))),
        ("Dipping Sauce", None, (("House Ranch", 50, 100), ("Blue Cheese Dip", 50, 100), ("Celery and Carrots", 75, 150))),
    ),
    "mexican": (
        ("Tortilla", "tortilla", (("Soft Corn Tortilla", 0, 0), ("Flour Tortilla", 0, 0), ("Crispy Shell", 0, 0))),
        ("Salsa", "spice", (("Pico de Gallo", 0, 0), ("Salsa Verde", 0, 50), ("Red Chile Salsa", 0, 50), ("Chipotle Crema", 50, 75))),
        ("Toppings", None, (("Fresh Guacamole", 175, 275), ("Queso Blanco", 150, 225), ("Sour Cream", 50, 100), ("Pickled Jalapenos", 50, 75))),
    ),
    "sushi": (
        ("Roll Wrap", "sushi_wrap", (("Soy Paper Wrap", 100, 150), ("Brown Rice Substitution", 75, 125), ("Cucumber Wrap", 150, 225))),
        ("Sushi Sauce", None, (("Eel Sauce", 50, 75), ("Spicy Mayo", 50, 75), ("Ponzu Sauce", 50, 75), ("Extra Wasabi and Ginger", 0, 50))),
        ("Roll Add-ons", None, (("Avocado", 125, 175), ("Tempura Crunch", 75, 100), ("Tobiko", 150, 225))),
    ),
    "asian": (
        ("Spice Level", "spice", (("Mild", 0, 0), ("Medium", 0, 0), ("Spicy", 0, 0), ("Extra Spicy", 25, 75))),
        ("Protein Add-on", None, (("Extra Chicken", 225, 300), ("Sliced Beef", 275, 350), ("Crispy Tofu", 150, 225), ("Tiger Shrimp", 300, 400))),
        ("Extras", None, (("Steamed Rice", 175, 250), ("Soft-Boiled Egg", 150, 200), ("Garlic Chili Oil", 50, 100), ("No Cilantro", 0, 0))),
    ),
    "pasta": (
        ("Pasta Shape", "pasta_shape", (("Spaghetti", 0, 0), ("Penne", 0, 0), ("Fettuccine", 0, 50), ("Gluten-Free Penne", 175, 250))),
        ("Add-ons", None, (("Grilled Chicken", 275, 375), ("House Meatballs", 300, 400), ("Sauteed Shrimp", 350, 450), ("Shaved Parmesan", 75, 150))),
        ("Sides", None, (("Garlic Bread", 200, 300), ("Extra Marinara Sauce", 100, 150))),
    ),
    "salad": (
        ("Dressing", "dressing", (("Caesar Dressing", 0, 0), ("Ranch Dressing", 0, 0), ("Balsamic Vinaigrette", 0, 0), ("Lemon Herb Vinaigrette", 0, 0))),
        ("Add-ons", None, (("Grilled Chicken", 275, 375), ("Avocado", 150, 225), ("Feta Cheese", 100, 150), ("Garlic Croutons", 50, 100))),
        ("Preparation", None, (("Dressing on the Side", 0, 0), ("Light Dressing", 0, 0), ("No Onions", 0, 0))),
    ),
    "breakfast": (
        ("Egg Style", "egg_prep", (("Scrambled", 0, 0), ("Over Easy", 0, 0), ("Sunny-Side Up", 0, 0), ("Egg Whites", 75, 150))),
        ("Breakfast Sides", None, (("Hash Browns", 175, 250), ("Bacon Strips", 200, 275), ("Sourdough Toast", 125, 200), ("Fresh Fruit", 225, 300))),
    ),
    "steak_bbq": (
        ("Cooking Temp", "steak_temp", (("Rare", 0, 0), ("Medium Rare", 0, 0), ("Medium", 0, 0), ("Medium Well", 0, 0), ("Well Done", 0, 0))),
        ("Sauce or Glaze", None, (("Garlic Herb Butter", 100, 175), ("Chimichurri Sauce", 100, 150), ("Hickory BBQ Glaze", 50, 100))),
        ("Sides", None, (("Baked Potato", 275, 350), ("Garlic Mashed Potatoes", 250, 325), ("Grilled Asparagus", 300, 375))),
    ),
    "dessert": (
        ("Serving Temp", "temp", (("Warmed Up", 0, 0), ("Room Temperature", 0, 0))),
        ("Sweet Toppings", None, (("Vanilla Ice Cream Scoop", 175, 250), ("Hot Fudge", 75, 125), ("Salted Caramel", 75, 125), ("Whipped Cream", 50, 100), ("Fresh Strawberries", 100, 175))),
    ),
    "side_snack": (
        ("Portion Size", "size", (("Regular", 0, 0), ("Large", 150, 250))),
        ("Dipping Sauce", None, (("House Ranch", 50, 75), ("Spicy Mayo", 50, 75), ("BBQ Sauce", 50, 75), ("Honey Mustard", 50, 75))),
    ),
    "other_entree": (
        ("Portion Size", "size", (("Regular Portion", 0, 0), ("Large Portion", 200, 325))),
        ("Preparation", None, (("Sauce on the Side", 0, 0), ("Extra Crispy", 0, 50), ("Include Utensils", 0, 0))),
        ("Side Add-on", None, (("Steamed Vegetables", 200, 300), ("House Side Salad", 250, 325), ("French Fries", 225, 300))),
    ),
}

# Word-boundary dish classifiers (prevents substring mistakes like "tea" inside "steak")
DISH_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("coffee_tea", re.compile(r"\b(coffee|espresso|latte|cappuccino|mocha|tea|boba|matcha|chai|frappe|smoothie|macchiato|americano|cold brew)\b", re.IGNORECASE)),
    ("cold_drink", re.compile(r"\b(soda|cola|coke|pepsi|sprite|lemonade|juice|beverages?|drinks?|milkshakes?|shakes?|water)\b", re.IGNORECASE)),
    ("pizza", re.compile(r"\b(pizza|calzone|flatbread)\b", re.IGNORECASE)),
    ("burger", re.compile(r"\b(burgers?|cheeseburgers?|sliders?)\b", re.IGNORECASE)),
    ("sandwich", re.compile(r"\b(sandwich\w*|subs?|hoagies?|cheesesteaks?|paninis?|wraps?|melts?|blt|club|gyros?|pita)\b", re.IGNORECASE)),
    ("wings", re.compile(r"\b(wings?|tenders?|nuggets?|chicken strips?|fried chicken)\b", re.IGNORECASE)),
    ("mexican", re.compile(r"\b(tacos?|burritos?|quesadillas?|enchiladas?|nachos?|fajitas?|tostadas?)\b", re.IGNORECASE)),
    ("sushi", re.compile(r"\b(sushi|sashimi|maki|nigiri|hand rolls?|california rolls?|poke)\b", re.IGNORECASE)),
    ("asian", re.compile(r"\b(ramen|pho|udon|pad thai|noodles?|curry|fried rice|teriyaki|lo mein|chow mein|biryani|tikka|bibimbap|dumplings?|stir fry)\b", re.IGNORECASE)),
    ("pasta", re.compile(r"\b(pasta|spaghetti|fettuccine|penne|lasagna|ravioli|alfredo|rigatoni|gnocchi|mac and cheese)\b", re.IGNORECASE)),
    ("salad", re.compile(r"\b(salads?|caesar|cobb)\b", re.IGNORECASE)),
    ("breakfast", re.compile(r"\b(breakfast|omelets?|omelettes?|pancakes?|waffles?|french toast|eggs?|benedict|hash browns?)\b", re.IGNORECASE)),
    ("steak_bbq", re.compile(r"\b(steaks?|ribeye|sirloin|filet|brisket|ribs|bbq)\b", re.IGNORECASE)),
    ("dessert", re.compile(r"\b(desserts?|cakes?|pies?|brownies?|cookies?|ice cream|sundaes?|gelato|donuts?|doughnuts?|pastr\w*|cheesecakes?|churros?|tiramisu)\b", re.IGNORECASE)),
    ("side_snack", re.compile(r"\b(fries|onion rings?|mozzarella sticks?|chips|soups?|breadsticks?|garlic bread|edamame|spring rolls?|sides?)\b", re.IGNORECASE)),
)


def to_ascii_base(value: str | None) -> str:
    if not value:
        return ""
    decoded = html.unescape(value).replace("\x00", "")
    ascii_only = unicodedata.normalize("NFKD", decoded).encode("ascii", "ignore").decode("ascii")
    return ascii_only.replace("&", " and ")


def clean_name(value: str | None, max_len: int) -> str:
    """Keep clean English letters/digits/basic punctuation; drop &, @, ;, etc."""
    s = NON_NAME_CHAR_RE.sub(" ", to_ascii_base(value))
    s = WS_RE.sub(" ", EMPTY_PARENS_RE.sub("", s)).strip(" -'")
    if len(s) > max_len:
        s = s[:max_len].strip(" -'")
    return s if HAS_LETTER_RE.search(s) else ""


def clean_text(value: str | None) -> str:
    s = NON_TEXT_CHAR_RE.sub(" ", to_ascii_base(value))
    return WS_RE.sub(" ", EMPTY_PARENS_RE.sub("", s)).strip()


def parse_price(raw: str | None) -> Decimal | None:
    m = PRICE_RE.match((raw or "").strip())
    if not m:
        return None
    try:
        val = Decimal(m.group(1)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    except InvalidOperation:
        return None
    return val if Decimal("0.00") <= val <= MAX_PRICE else None


def sample_price(min_c: int, max_c: int, rng: random.Random) -> str:
    cents = min_c if min_c >= max_c else min_c + rng.randint(0, (max_c - min_c) // 25) * 25
    return f"{cents / 100:.2f}"


def is_food_restaurant(name: str, raw_category: str) -> bool:
    if NON_FOOD_REST_RE.search(name) or NON_FOOD_REST_RE.search(raw_category):
        return False
    return bool(FOOD_REST_CAT_RE.search(raw_category))


def classify_dish(category: str, name: str) -> str:
    text = f"{category} {name}"
    for dish_type, pattern in DISH_PATTERNS:
        if pattern.search(text):
            return dish_type
    return "other_entree"


def valid_option_groups(raw_cat: str, raw_name: str, clean_cat: str, name: str) -> list[tuple[str, list[OptItem]]]:
    """Filter option groups by dish type, adjective/qualifier conflicts, and dietary rules."""
    dish_type = classify_dish(clean_cat, name)
    combined = f"{raw_cat} {raw_name} {clean_cat} {name}"
    name_low = name.lower()
    is_vegan = bool(VEGAN_RE.search(combined))
    is_veg = is_vegan or bool(VEGETARIAN_RE.search(combined))

    valid: list[tuple[str, list[OptItem]]] = []
    for group_cat, conflict_tag, opts in OPTION_POOLS[dish_type]:
        if conflict_tag and CONFLICT_PATTERNS[conflict_tag].search(combined):
            continue
        kept = [
            opt for opt in opts
            if not (is_veg and MEAT_OPT_RE.search(opt[0]))
            and not (is_vegan and DAIRY_EGG_OPT_RE.search(opt[0]))
            and opt[0].lower() not in name_low
        ]
        if kept:
            valid.append((group_cat, kept))
    return valid


def enforce_null_mix(values: list[str], keep_ratio: float, rng: random.Random) -> list[str]:
    """Keep ~keep_ratio non-empty values and guarantee both NULL ('') and non-NULL exist."""
    n = len(values)
    if n < 2:
        return values
    result = list(values)
    non_empty = [i for i, v in enumerate(result) if v]
    target = max(1, min(n - 1, round(n * keep_ratio)))
    if len(non_empty) > target:
        for idx in rng.sample(non_empty, k=len(non_empty) - target):
            result[idx] = ""
    return result


def gen_phone(rng: random.Random) -> str:
    return f"({rng.choice(AREA_CODES)}) {rng.randint(200, 989)}-{rng.randint(1000, 9999)}"[:MAX_REST_PHONE]


def gen_hours(raw_cat: str, rng: random.Random) -> str:
    low = raw_cat.lower()
    if any(k in low for k in ("coffee", "tea", "breakfast", "brunch", "bakery")):
        return rng.choice(HOURS_CAFE)
    if any(k in low for k in ("fast food", "pizza", "wings", "bar")):
        return rng.choice(HOURS_LATE)
    return rng.choice(HOURS_STD)


def load_food_restaurants(path: Path) -> dict[str, dict[str, str]]:
    rests: dict[str, dict[str, str]] = {}
    with path.open("r", newline="", encoding="utf-8", errors="replace") as f:
        for row in csv.DictReader(f):
            rid = (row.get("id") or "").strip()
            raw_cat = clean_text(row.get("category"))
            name = clean_name(row.get("name"), MAX_REST_NAME)
            if not rid.isdigit() or not name or rid in rests or not is_food_restaurant(name, raw_cat):
                continue
            rests[rid] = {
                "name": name,
                "address": clean_text(row.get("full_address")),
                "raw_category": raw_cat,
            }
    return rests


def load_menus(path: Path, allowed_rids: set[str]) -> dict[str, list[dict[str, str]]]:
    menus: dict[str, list[dict[str, str]]] = {rid: [] for rid in allowed_rids}
    seen: dict[str, set[str]] = {rid: set() for rid in allowed_rids}
    with path.open("r", newline="", encoding="utf-8", errors="replace") as f:
        for row in csv.DictReader(f):
            rid = (row.get("restaurant_id") or "").strip()
            if rid not in allowed_rids:
                continue
            raw_name = html.unescape(row.get("name") or "")
            raw_cat = html.unescape(row.get("category") or "")
            name = clean_name(raw_name, MAX_ITEM_NAME)
            cat = clean_name(raw_cat, MAX_ITEM_CAT)
            if not name or NON_FOOD_ITEM_RE.search(f"{cat} {name}") or name.lower() in seen[rid]:
                continue
            price = parse_price(row.get("price"))
            if price is None:
                continue
            seen[rid].add(name.lower())
            menus[rid].append(
                {
                    "raw_category": raw_cat,
                    "raw_name": raw_name,
                    "category": cat,
                    "name": name,
                    "description": clean_text(row.get("description")),
                    "price": f"{price:.2f}",
                }
            )
    return menus


def allocate_quotas(
    rids: list[str], menus: dict[str, list[dict[str, str]]], target: int, rng: random.Random
) -> dict[str, int]:
    quotas = {rid: MIN_ITEMS_PER_REST for rid in rids}
    remaining = target - sum(quotas.values())
    while remaining > 0:
        expandable = [rid for rid in rids if quotas[rid] < min(len(menus[rid]), MAX_ITEMS_PER_REST)]
        if not expandable:
            break
        rid = rng.choice(expandable)
        cap = min(len(menus[rid]), MAX_ITEMS_PER_REST) - quotas[rid]
        step = rng.randint(1, min(5, cap, remaining))
        quotas[rid] += step
        remaining -= step
    return quotas


def generate_options(
    items: list[dict[str, object]],
    min_total: int,
    max_total: int,
    target: int,
    rng: random.Random,
) -> list[list[object]]:
    eligible = [
        (int(it["menu_item_id"]), groups)
        for it in items
        if (groups := valid_option_groups(
            str(it["raw_category"]), str(it["raw_name"]), str(it["full_category"]), str(it["name"])
        ))
    ]
    rng.shuffle(eligible)
    chosen: dict[int, list[tuple[str, str, int, int]]] = {}
    total = 0

    def pick_groups(groups: list[tuple[str, list[OptItem]]], used: set[str], max_add: int) -> list[tuple[str, str, int, int]]:
        picked: list[tuple[str, str, int, int]] = []
        n_groups = 1 if (len(groups) == 1 or rng.random() < 0.65) else 2
        for g_cat, opts in rng.sample(groups, k=n_groups):
            avail = [o for o in opts if o[0] not in used]
            if not avail or len(picked) >= max_add:
                continue
            hi = min(3, len(avail), max_add - len(picked))
            lo = min(2, hi)
            for opt_name, min_c, max_c in rng.sample(avail, k=rng.randint(lo, hi)):
                used.add(opt_name)
                picked.append((g_cat, opt_name, min_c, max_c))
        return picked

    # Pass 1: give ~65% of eligible items 1..2 coherent option groups (<= 6 options/item)
    for item_id, groups in eligible:
        if total >= target:
            break
        if rng.random() > 0.65:
            continue
        picked = pick_groups(groups, set(), min(MAX_OPTIONS_PER_ITEM, max_total - total))
        if picked:
            chosen[item_id] = picked
            total += len(picked)

    # Pass 2: top up if total is below min_total
    if total < min_total:
        for item_id, groups in eligible:
            if total >= target:
                break
            cur = chosen.get(item_id, [])
            room = min(MAX_OPTIONS_PER_ITEM - len(cur), max_total - total)
            if room <= 0:
                continue
            picked = pick_groups(groups, {x[1] for x in cur}, room)
            if picked:
                chosen[item_id] = cur + picked
                total += len(picked)

    rows: list[list[object]] = []
    next_id = 1
    for item_id in sorted(chosen):
        for g_cat, opt_name, min_c, max_c in chosen[item_id]:
            rows.append([next_id, item_id, clean_name(g_cat, MAX_OPT_CAT), clean_name(opt_name, MAX_OPT_NAME), sample_price(min_c, max_c, rng)])
            next_id += 1

    cats = enforce_null_mix([str(r[2]) for r in rows], OPT_CAT_KEEP_RATIO, rng)
    for r, c in zip(rows, cats):
        r[2] = c
    return rows


def write_csv(path: Path, header: list[str], rows: list[list[object]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Prepare schema-aligned UberEats CSV files.")
    parser.add_argument("--restaurants", type=int, choices=(20, 100), default=100, help="20 or 100 (default: 100).")
    args = parser.parse_args()

    rng = random.Random(SEED)
    scale = args.restaurants // BASE_RESTAURANTS  # 1x for 20, 5x for 100
    items_min, items_max = BASE_ITEMS_MIN * scale, BASE_ITEMS_MAX * scale
    opts_min, opts_max = BASE_OPTIONS_MIN * scale, BASE_OPTIONS_MAX * scale

    dataset_dir = Path(__file__).resolve().parent.parent / "dataset"

    # 1. Sample food-only restaurants and load their menus
    food_rests = load_food_restaurants(dataset_dir / "restaurants.csv")
    all_rids = sorted(food_rests, key=int)
    candidates = rng.sample(all_rids, k=min(len(all_rids), args.restaurants * 3))
    menus = load_menus(dataset_dir / "restaurant-menus.csv", set(candidates))
    qualified = [rid for rid in candidates if len(menus[rid]) >= MIN_ITEMS_PER_REST]

    target_items = rng.randint(items_min + 30 * scale, items_max - 20 * scale)
    selected_rids: list[str] = []
    for _ in range(20):
        trial = rng.sample(qualified, k=args.restaurants)
        if sum(min(len(menus[rid]), MAX_ITEMS_PER_REST) for rid in trial) >= target_items:
            selected_rids = sorted(trial, key=int)
            break
    if not selected_rids:
        raise RuntimeError("Could not sample enough food restaurants meeting menu capacity.")

    quotas = allocate_quotas(selected_rids, menus, target_items, rng)

    # 2. Build dataset/seed_restaurants.csv
    id_map: dict[str, int] = {}
    rest_created: dict[int, datetime] = {}
    phones = enforce_null_mix([gen_phone(rng) for _ in selected_rids], PHONE_KEEP_RATIO, rng)
    addresses = enforce_null_mix([food_rests[r]["address"] for r in selected_rids], ADDRESS_KEEP_RATIO, rng)
    hours = enforce_null_mix([gen_hours(food_rests[r]["raw_category"], rng) for r in selected_rids], HOURS_KEEP_RATIO, rng)

    rest_rows: list[list[object]] = []
    for new_id, (orig_rid, phone, addr, hrs) in enumerate(zip(selected_rids, phones, addresses, hours), start=1):
        created_dt = BASE_START + timedelta(seconds=rng.randint(0, BASE_SPAN_SEC))
        id_map[orig_rid] = new_id
        rest_created[new_id] = created_dt
        rest_rows.append([new_id, food_rests[orig_rid]["name"], phone, addr, hrs, created_dt.isoformat()])

    write_csv(
        dataset_dir / "seed_restaurants.csv",
        ["restaurant_id", "name", "phone_number", "address", "business_hours", "created_at"],
        rest_rows,
    )

    # 3. Build dataset/seed_menu_items.csv (80% category kept / 20% NULL)
    items: list[dict[str, object]] = []
    next_item_id = 1
    for orig_rid in selected_rids:
        new_rid = id_map[orig_rid]
        for it in rng.sample(menus[orig_rid], k=quotas[orig_rid]):
            created_dt = rest_created[new_rid] + timedelta(seconds=rng.randint(0, MAX_MENU_LAG_SEC))
            items.append(
                {
                    "menu_item_id": next_item_id,
                    "restaurant_id": new_rid,
                    "raw_category": it["raw_category"],
                    "raw_name": it["raw_name"],
                    "full_category": it["category"],
                    "category": it["category"],
                    "name": it["name"],
                    "description": it["description"],
                    "price": it["price"],
                    "is_available": "true" if rng.random() < ITEM_AVAILABLE_RATIO else "false",
                    "created_at": created_dt.isoformat(),
                }
            )
            next_item_id += 1

    item_cats = enforce_null_mix([str(it["category"]) for it in items], ITEM_CAT_KEEP_RATIO, rng)
    for it, cat in zip(items, item_cats):
        it["category"] = cat
    if all(it["description"] for it in items):
        descs = enforce_null_mix([str(it["description"]) for it in items], 0.72, rng)
        for it, d in zip(items, descs):
            it["description"] = d

    write_csv(
        dataset_dir / "seed_menu_items.csv",
        ["menu_item_id", "restaurant_id", "category", "name", "description", "price", "is_available", "created_at"],
        [[it["menu_item_id"], it["restaurant_id"], it["category"], it["name"], it["description"], it["price"], it["is_available"], it["created_at"]] for it in items],
    )

    # 4. Build dataset/seed_menu_options.csv (0..6/item; 400..700 for 20, 2000..3500 for 100)
    target_opts = rng.randint(opts_min + 100 * scale, opts_max - 80 * scale)
    option_rows = generate_options(items, opts_min, opts_max, target_opts, rng)
    write_csv(
        dataset_dir / "seed_menu_options.csv",
        ["menu_option_id", "menu_item_id", "category", "name", "extra_price"],
        option_rows,
    )

    print(f"[done] Wrote seed CSVs to {dataset_dir}")
    print(f"  seed_restaurants.csv  : {len(rest_rows)} rows")
    print(f"  seed_menu_items.csv   : {len(items)} rows (target range {items_min}..{items_max})")
    print(f"  seed_menu_options.csv : {len(option_rows)} rows (target range {opts_min}..{opts_max})")


if __name__ == "__main__":
    main()
