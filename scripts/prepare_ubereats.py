#!/usr/bin/env python3
"""Prepare clean, schema-aligned UberEats CSV files for PostgreSQL import.

Reads raw Kaggle datasets (read-only):
  - dataset/restaurants.csv
  - dataset/restaurant-menus.csv

Writes 3 clean CSV files directly to dataset/:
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
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path

# =============================================================================
# 1. Configuration & Data Models
# =============================================================================

SEED = 42
UTC = timezone.utc

# Base count ranges for 20 restaurants (scaled 5x when --restaurants 100)
BASE_RESTAURANTS = 20
MIN_ITEMS_PER_RESTAURANT = 3
MAX_ITEMS_PER_RESTAURANT = 50
BASE_TOTAL_ITEMS_MIN = 300
BASE_TOTAL_ITEMS_MAX = 400
MAX_OPTIONS_PER_ITEM = 6
BASE_TOTAL_OPTIONS_MIN = 400
BASE_TOTAL_OPTIONS_MAX = 700

# Column length and value limits matching schema.sql
MAX_RESTAURANT_NAME_LEN = 200
MAX_RESTAURANT_PHONE_LEN = 30
MAX_ITEM_CATEGORY_LEN = 120
MAX_ITEM_NAME_LEN = 255
MAX_OPTION_CATEGORY_LEN = 100
MAX_OPTION_NAME_LEN = 150
MAX_PRICE = Decimal("9999999999.99")

# Target non-NULL ratios for nullable columns
PHONE_KEEP_RATIO = 0.85
BUSINESS_HOURS_KEEP_RATIO = 0.82
ADDRESS_KEEP_RATIO = 0.90
ITEM_CATEGORY_KEEP_RATIO = 0.80
OPTION_CATEGORY_KEEP_RATIO = 0.85
ITEM_AVAILABLE_RATIO = 0.92

# Reproducible creation-time range for restaurants and menu items
CATALOG_START = datetime(2024, 1, 1, tzinfo=UTC)
CATALOG_END = datetime(2025, 10, 1, tzinfo=UTC)
CATALOG_SPAN_SECONDS = int((CATALOG_END - CATALOG_START).total_seconds())
MAX_MENU_ITEM_DELAY_SECONDS = 30 * 24 * 3600


@dataclass(frozen=True)
class OptionItem:
    name: str
    min_extra_cents: int
    max_extra_cents: int


@dataclass(frozen=True)
class OptionGroup:
    category: str
    conflict_tag: str | None
    options: tuple[OptionItem, ...]


@dataclass(frozen=True)
class RestaurantRecord:
    orig_id: str
    name: str
    address: str
    raw_category: str


@dataclass
class MenuItemRecord:
    raw_category: str
    raw_name: str
    full_category: str
    category: str
    name: str
    description: str
    price: str
    menu_item_id: int = 0
    restaurant_id: int = 0
    is_available: str = "true"
    created_at: str = ""


# =============================================================================
# 2. Text Filtering & Food Classification Rules
# =============================================================================

PRICE_RE = re.compile(r"^(-?[0-9]+(?:\.[0-9]+)?)\s*USD$", re.IGNORECASE)
WHITESPACE_RE = re.compile(r"\s+")
NON_NAME_CHAR_RE = re.compile(r"[^A-Za-z0-9 '()-]")
NON_TEXT_CHAR_RE = re.compile(r"[^A-Za-z0-9 '(),.-]")
HAS_LETTER_RE = re.compile(r"[A-Za-z]")
EMPTY_PARENS_RE = re.compile(r"\(\s*\)")

# Keep only food restaurants; exclude grocery stores, pharmacies, and retail shops
NON_FOOD_RESTAURANT_RE = re.compile(
    r"\b("
    r"convenience|grocery|everyday essentials|pharmacy|drugstore|household|"
    r"personal care|beauty|pet|floral|flowers|retail|liquor|wine|spirits|"
    r"gas station|mini mart|mart|walgreens|cvs|7-eleven|rite aid|"
    r"dollar general|family dollar|dollar tree|target|walmart|costco|safeway|"
    r"kroger|publix|aldi|circle k|speedway|ampm|gnc|vitamin"
    r")\b",
    re.IGNORECASE,
)

FOOD_RESTAURANT_CATEGORY_RE = re.compile(
    r"\b("
    r"american|burgers?|pizza|sandwich\w*|mexican|asian|chinese|japanese|sushi|"
    r"thai|indian|italian|breakfast|brunch|coffee|tea|bakery|desserts?|chicken|"
    r"wings?|seafood|steak|bbq|barbecue|salads?|pasta|ramen|noodles?|korean|"
    r"vietnamese|mediterranean|greek|tacos?|fast food|cafe|diner|comfort food|"
    r"soul food|deli|ice cream|bubble tea|smoothie|hawaiian|middle eastern|latin"
    r")\b",
    re.IGNORECASE,
)

NON_FOOD_ITEM_RE = re.compile(
    r"\b("
    r"personal care|household|beauty|pharmacy|medicine|detergent|shampoo|"
    r"toothpaste|battery|paper towel|toilet paper|cleaning|laundry|pet food|"
    r"gift card|merchandise|t-shirt|tumbler|mug|bag fee"
    r")\b",
    re.IGNORECASE,
)

# If a dish name or category already mentions one of these qualifiers, skip that option group
CONFLICT_PATTERNS: dict[str, re.Pattern[str]] = {
    "size": re.compile(
        r"\b("
        r"small|sm|medium|med|large|lg|extra large|x-large|xl|xxl|mini|junior|jr|"
        r"kids?|king|jumbo|giant|mega|regular|half|whole|single|double|triple|"
        r"personal|family|party|slice|individual|tall|grande|venti|short|"
        r"\d+\s*(oz|ml|l|liter|inch|in|pc|pcs|piece|pieces|pack|ct|count)"
        r")\b|\d+\"",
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
MEAT_OPTION_RE = re.compile(r"\b(bacon|chicken|beef|pork|sausage|pepperoni|shrimp|salmon|meatball|chashu|prosciutto|ham|turkey)\b", re.IGNORECASE)
DAIRY_EGG_OPTION_RE = re.compile(r"\b(cheese|milk|cream|butter|egg|ranch|caesar|alfredo|feta|mozzarella|cheddar|swiss|provolone|queso|sour cream)\b", re.IGNORECASE)

AREA_CODES = ("205", "206", "212", "213", "303", "305", "312", "404", "415", "512", "617", "713")

HOURS_CAFE = (
    "Mon-Sun 06:30-15:00",
    "Mon-Fri 07:00-16:00, Sat-Sun 07:30-17:00",
    "Mon-Sun 07:00-18:00",
)
HOURS_LATE_NIGHT = (
    "Mon-Thu 11:00-23:00, Fri-Sat 11:00-01:00, Sun 12:00-22:00",
    "Mon-Sun 11:00-23:30",
    "Mon-Sun 10:30-00:00",
)
HOURS_STANDARD = (
    "Mon-Sun 11:00-21:30",
    "Mon-Fri 11:00-21:00, Sat-Sun 11:30-22:00",
    "Tue-Sun 11:30-21:00 (Mon Closed)",
)

# Word-boundary dish classifiers (prevents substring mistakes like "tea" in "steak")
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


# =============================================================================
# 3. Domain-Specific Menu Option Pools
# =============================================================================

OPTION_POOLS: dict[str, tuple[OptionGroup, ...]] = {
    "coffee_tea": (
        OptionGroup("Drink Size", "size", (
            OptionItem("Small (12 oz)", 0, 0),
            OptionItem("Medium (16 oz)", 0, 50),
            OptionItem("Large (20 oz)", 75, 125),
        )),
        OptionGroup("Temperature", "temp", (
            OptionItem("Hot", 0, 0),
            OptionItem("Iced", 0, 50),
            OptionItem("Blended", 50, 100),
        )),
        OptionGroup("Ice Level", "ice", (
            OptionItem("Regular Ice", 0, 0),
            OptionItem("Less Ice", 0, 0),
            OptionItem("No Ice", 0, 0),
        )),
        OptionGroup("Sweetness", "sweetness", (
            OptionItem("Full Sweet", 0, 0),
            OptionItem("Half Sweet", 0, 0),
            OptionItem("Lightly Sweet", 0, 0),
            OptionItem("Unsweetened", 0, 0),
        )),
        OptionGroup("Milk Option", "milk", (
            OptionItem("Whole Milk", 0, 0),
            OptionItem("Oat Milk", 75, 100),
            OptionItem("Almond Milk", 75, 100),
            OptionItem("Soy Milk", 50, 75),
        )),
        OptionGroup("Toppings", None, (
            OptionItem("Boba Pearls", 75, 100),
            OptionItem("Whipped Cream", 50, 75),
            OptionItem("Cold Foam", 75, 125),
            OptionItem("Extra Espresso Shot", 100, 150),
        )),
    ),
    "cold_drink": (
        OptionGroup("Cup Size", "size", (
            OptionItem("Regular (16 oz)", 0, 0),
            OptionItem("Medium (22 oz)", 25, 75),
            OptionItem("Large (32 oz)", 75, 125),
        )),
        OptionGroup("Ice Level", "ice", (
            OptionItem("Regular Ice", 0, 0),
            OptionItem("Light Ice", 0, 0),
            OptionItem("No Ice", 0, 0),
        )),
        OptionGroup("Add-ins", None, (
            OptionItem("Fresh Lemon Wedge", 0, 25),
            OptionItem("Fresh Lime Wedge", 0, 25),
            OptionItem("Cherry Flavor Shot", 25, 50),
        )),
    ),
    "pizza": (
        OptionGroup("Crust Style", "crust", (
            OptionItem("Hand-Tossed", 0, 0),
            OptionItem("Thin Crust", 0, 0),
            OptionItem("Stuffed Crust", 200, 300),
            OptionItem("Gluten-Free Crust", 250, 350),
        )),
        OptionGroup("Sauce", None, (
            OptionItem("Classic Marinara", 0, 0),
            OptionItem("Garlic White Sauce", 50, 100),
            OptionItem("Basil Pesto", 75, 125),
            OptionItem("Extra Sauce", 50, 75),
        )),
        OptionGroup("Extra Toppings", None, (
            OptionItem("Extra Mozzarella", 125, 200),
            OptionItem("Pepperoni", 150, 225),
            OptionItem("Mushrooms", 100, 150),
            OptionItem("Jalapenos", 75, 125),
            OptionItem("Black Olives", 100, 150),
        )),
        OptionGroup("Dipping Sauce", None, (
            OptionItem("Ranch Dip", 50, 100),
            OptionItem("Garlic Butter", 50, 100),
            OptionItem("Hot Honey Drizzle", 100, 150),
        )),
    ),
    "burger": (
        OptionGroup("Bun Choice", "bread", (
            OptionItem("Brioche Bun", 0, 50),
            OptionItem("Pretzel Bun", 75, 125),
            OptionItem("Gluten-Free Bun", 150, 225),
            OptionItem("Lettuce Wrap", 0, 50),
        )),
        OptionGroup("Cooking Temp", "steak_temp", (
            OptionItem("Medium Rare", 0, 0),
            OptionItem("Medium", 0, 0),
            OptionItem("Medium Well", 0, 0),
            OptionItem("Well Done", 0, 0),
        )),
        OptionGroup("Cheese", "cheese", (
            OptionItem("American Cheese", 75, 100),
            OptionItem("Aged Cheddar", 75, 125),
            OptionItem("Pepper Jack", 75, 125),
            OptionItem("Swiss Cheese", 75, 125),
        )),
        OptionGroup("Add-ons", None, (
            OptionItem("Smoked Bacon", 150, 225),
            OptionItem("Avocado", 150, 200),
            OptionItem("Fried Egg", 125, 175),
            OptionItem("Sauteed Mushrooms", 100, 150),
        )),
        OptionGroup("Side Upgrade", None, (
            OptionItem("French Fries", 200, 300),
            OptionItem("Sweet Potato Fries", 275, 350),
            OptionItem("Onion Rings", 275, 350),
        )),
    ),
    "sandwich": (
        OptionGroup("Bread or Wrap", "bread", (
            OptionItem("Sourdough", 0, 50),
            OptionItem("Ciabatta", 50, 100),
            OptionItem("Whole Wheat Wrap", 0, 50),
            OptionItem("Gluten-Free Bread", 150, 225),
        )),
        OptionGroup("Cheese", "cheese", (
            OptionItem("Provolone", 75, 100),
            OptionItem("Swiss Cheese", 75, 100),
            OptionItem("Sharp Cheddar", 75, 100),
        )),
        OptionGroup("Extras", None, (
            OptionItem("Crispy Bacon", 150, 225),
            OptionItem("Avocado", 150, 200),
            OptionItem("Roasted Red Peppers", 75, 125),
            OptionItem("Chipotle Mayo", 0, 50),
        )),
        OptionGroup("Preparation", None, (
            OptionItem("Toasted", 0, 0),
            OptionItem("Cut in Half", 0, 0),
            OptionItem("Sauce on the Side", 0, 0),
        )),
    ),
    "wings": (
        OptionGroup("Wing Style", "wing_style", (
            OptionItem("Bone-In", 0, 0),
            OptionItem("Boneless", 0, 0),
            OptionItem("Extra Crispy", 0, 50),
        )),
        OptionGroup("Wing Sauce", "spice", (
            OptionItem("Honey BBQ", 0, 50),
            OptionItem("Garlic Parmesan", 50, 100),
            OptionItem("Lemon Pepper Rub", 0, 50),
            OptionItem("Buffalo Mild", 0, 0),
            OptionItem("Mango Habanero", 50, 100),
        )),
        OptionGroup("Dipping Sauce", None, (
            OptionItem("House Ranch", 50, 100),
            OptionItem("Blue Cheese Dip", 50, 100),
            OptionItem("Celery and Carrots", 75, 150),
        )),
    ),
    "mexican": (
        OptionGroup("Tortilla", "tortilla", (
            OptionItem("Soft Corn Tortilla", 0, 0),
            OptionItem("Flour Tortilla", 0, 0),
            OptionItem("Crispy Shell", 0, 0),
        )),
        OptionGroup("Salsa", "spice", (
            OptionItem("Pico de Gallo", 0, 0),
            OptionItem("Salsa Verde", 0, 50),
            OptionItem("Red Chile Salsa", 0, 50),
            OptionItem("Chipotle Crema", 50, 75),
        )),
        OptionGroup("Toppings", None, (
            OptionItem("Fresh Guacamole", 175, 275),
            OptionItem("Queso Blanco", 150, 225),
            OptionItem("Sour Cream", 50, 100),
            OptionItem("Pickled Jalapenos", 50, 75),
        )),
    ),
    "sushi": (
        OptionGroup("Roll Wrap", "sushi_wrap", (
            OptionItem("Soy Paper Wrap", 100, 150),
            OptionItem("Brown Rice Substitution", 75, 125),
            OptionItem("Cucumber Wrap", 150, 225),
        )),
        OptionGroup("Sushi Sauce", None, (
            OptionItem("Eel Sauce", 50, 75),
            OptionItem("Spicy Mayo", 50, 75),
            OptionItem("Ponzu Sauce", 50, 75),
            OptionItem("Extra Wasabi and Ginger", 0, 50),
        )),
        OptionGroup("Roll Add-ons", None, (
            OptionItem("Avocado", 125, 175),
            OptionItem("Tempura Crunch", 75, 100),
            OptionItem("Tobiko", 150, 225),
        )),
    ),
    "asian": (
        OptionGroup("Spice Level", "spice", (
            OptionItem("Mild", 0, 0),
            OptionItem("Medium", 0, 0),
            OptionItem("Spicy", 0, 0),
            OptionItem("Extra Spicy", 25, 75),
        )),
        OptionGroup("Protein Add-on", None, (
            OptionItem("Extra Chicken", 225, 300),
            OptionItem("Sliced Beef", 275, 350),
            OptionItem("Crispy Tofu", 150, 225),
            OptionItem("Tiger Shrimp", 300, 400),
        )),
        OptionGroup("Extras", None, (
            OptionItem("Steamed Rice", 175, 250),
            OptionItem("Soft-Boiled Egg", 150, 200),
            OptionItem("Garlic Chili Oil", 50, 100),
            OptionItem("No Cilantro", 0, 0),
        )),
    ),
    "pasta": (
        OptionGroup("Pasta Shape", "pasta_shape", (
            OptionItem("Spaghetti", 0, 0),
            OptionItem("Penne", 0, 0),
            OptionItem("Fettuccine", 0, 50),
            OptionItem("Gluten-Free Penne", 175, 250),
        )),
        OptionGroup("Add-ons", None, (
            OptionItem("Grilled Chicken", 275, 375),
            OptionItem("House Meatballs", 300, 400),
            OptionItem("Sauteed Shrimp", 350, 450),
            OptionItem("Shaved Parmesan", 75, 150),
        )),
        OptionGroup("Sides", None, (
            OptionItem("Garlic Bread", 200, 300),
            OptionItem("Extra Marinara Sauce", 100, 150),
        )),
    ),
    "salad": (
        OptionGroup("Dressing", "dressing", (
            OptionItem("Caesar Dressing", 0, 0),
            OptionItem("Ranch Dressing", 0, 0),
            OptionItem("Balsamic Vinaigrette", 0, 0),
            OptionItem("Lemon Herb Vinaigrette", 0, 0),
        )),
        OptionGroup("Add-ons", None, (
            OptionItem("Grilled Chicken", 275, 375),
            OptionItem("Avocado", 150, 225),
            OptionItem("Feta Cheese", 100, 150),
            OptionItem("Garlic Croutons", 50, 100),
        )),
        OptionGroup("Preparation", None, (
            OptionItem("Dressing on the Side", 0, 0),
            OptionItem("Light Dressing", 0, 0),
            OptionItem("No Onions", 0, 0),
        )),
    ),
    "breakfast": (
        OptionGroup("Egg Style", "egg_prep", (
            OptionItem("Scrambled", 0, 0),
            OptionItem("Over Easy", 0, 0),
            OptionItem("Sunny-Side Up", 0, 0),
            OptionItem("Egg Whites", 75, 150),
        )),
        OptionGroup("Breakfast Sides", None, (
            OptionItem("Hash Browns", 175, 250),
            OptionItem("Bacon Strips", 200, 275),
            OptionItem("Sourdough Toast", 125, 200),
            OptionItem("Fresh Fruit", 225, 300),
        )),
    ),
    "steak_bbq": (
        OptionGroup("Cooking Temp", "steak_temp", (
            OptionItem("Rare", 0, 0),
            OptionItem("Medium Rare", 0, 0),
            OptionItem("Medium", 0, 0),
            OptionItem("Medium Well", 0, 0),
            OptionItem("Well Done", 0, 0),
        )),
        OptionGroup("Sauce or Glaze", None, (
            OptionItem("Garlic Herb Butter", 100, 175),
            OptionItem("Chimichurri Sauce", 100, 150),
            OptionItem("Hickory BBQ Glaze", 50, 100),
        )),
        OptionGroup("Sides", None, (
            OptionItem("Baked Potato", 275, 350),
            OptionItem("Garlic Mashed Potatoes", 250, 325),
            OptionItem("Grilled Asparagus", 300, 375),
        )),
    ),
    "dessert": (
        OptionGroup("Serving Temp", "temp", (
            OptionItem("Warmed Up", 0, 0),
            OptionItem("Room Temperature", 0, 0),
        )),
        OptionGroup("Sweet Toppings", None, (
            OptionItem("Vanilla Ice Cream Scoop", 175, 250),
            OptionItem("Hot Fudge", 75, 125),
            OptionItem("Salted Caramel", 75, 125),
            OptionItem("Whipped Cream", 50, 100),
            OptionItem("Fresh Strawberries", 100, 175),
        )),
    ),
    "side_snack": (
        OptionGroup("Portion Size", "size", (
            OptionItem("Regular", 0, 0),
            OptionItem("Large", 150, 250),
        )),
        OptionGroup("Dipping Sauce", None, (
            OptionItem("House Ranch", 50, 75),
            OptionItem("Spicy Mayo", 50, 75),
            OptionItem("BBQ Sauce", 50, 75),
            OptionItem("Honey Mustard", 50, 75),
        )),
    ),
    "other_entree": (
        OptionGroup("Portion Size", "size", (
            OptionItem("Regular Portion", 0, 0),
            OptionItem("Large Portion", 200, 325),
        )),
        OptionGroup("Preparation", None, (
            OptionItem("Sauce on the Side", 0, 0),
            OptionItem("Extra Crispy", 0, 50),
            OptionItem("Include Utensils", 0, 0),
        )),
        OptionGroup("Side Add-on", None, (
            OptionItem("Steamed Vegetables", 200, 300),
            OptionItem("House Side Salad", 250, 325),
            OptionItem("French Fries", 225, 300),
        )),
    ),
}


# =============================================================================
# 4. Cleaning & Formatting Helpers
# =============================================================================

def normalize_to_ascii(value: str | None) -> str:
    """Decode HTML entities, strip accents/NUL bytes, and replace '&' with ' and '."""
    if not value:
        return ""
    decoded = html.unescape(value).replace("\x00", "")
    ascii_only = unicodedata.normalize("NFKD", decoded).encode("ascii", "ignore").decode("ascii")
    return ascii_only.replace("&", " and ")


def clean_name(value: str | None, max_len: int) -> str:
    """Clean a name or category to plain English letters, digits, and basic punctuation."""
    text = NON_NAME_CHAR_RE.sub(" ", normalize_to_ascii(value))
    text = EMPTY_PARENS_RE.sub("", text)
    text = WHITESPACE_RE.sub(" ", text).strip(" -'")
    if len(text) > max_len:
        text = text[:max_len].strip(" -'")
    return text if HAS_LETTER_RE.search(text) else ""


def clean_description(value: str | None) -> str:
    """Clean address or description text while keeping commas and periods."""
    text = NON_TEXT_CHAR_RE.sub(" ", normalize_to_ascii(value))
    text = EMPTY_PARENS_RE.sub("", text)
    return WHITESPACE_RE.sub(" ", text).strip()


def parse_usd_price(raw_price: str | None) -> Decimal | None:
    """Parse '<amount> USD' into a non-negative NUMERIC(12, 2) value, or None if invalid."""
    match = PRICE_RE.match((raw_price or "").strip())
    if not match:
        return None
    try:
        amount = Decimal(match.group(1)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    except InvalidOperation:
        return None
    if Decimal("0.00") <= amount <= MAX_PRICE:
        return amount
    return None


def sample_extra_price(min_cents: int, max_cents: int, rng: random.Random) -> str:
    """Sample a price in $0.25 increments between min_cents and max_cents."""
    if min_cents >= max_cents:
        cents = min_cents
    else:
        steps = (max_cents - min_cents) // 25
        cents = min_cents + rng.randint(0, steps) * 25
    return f"{cents / 100:.2f}"


def enforce_null_mix(values: list[str], keep_ratio: float, rng: random.Random) -> list[str]:
    """Keep ~keep_ratio non-empty values and ensure nullable columns have both NULL and values."""
    total = len(values)
    if total < 2:
        return values

    result = list(values)
    non_empty_indices = [i for i, val in enumerate(result) if val]
    target_non_empty = max(1, min(total - 1, round(total * keep_ratio)))

    if len(non_empty_indices) > target_non_empty:
        num_to_drop = len(non_empty_indices) - target_non_empty
        for index in rng.sample(non_empty_indices, k=num_to_drop):
            result[index] = ""
    return result


def generate_phone_number(rng: random.Random) -> str:
    area = rng.choice(AREA_CODES)
    prefix = rng.randint(200, 989)
    line = rng.randint(1000, 9999)
    return f"({area}) {prefix}-{line}"[:MAX_RESTAURANT_PHONE_LEN]


def generate_business_hours(raw_category: str, rng: random.Random) -> str:
    category_lower = raw_category.lower()
    if any(word in category_lower for word in ("coffee", "tea", "breakfast", "brunch", "bakery")):
        return rng.choice(HOURS_CAFE)
    if any(word in category_lower for word in ("fast food", "pizza", "wings", "bar")):
        return rng.choice(HOURS_LATE_NIGHT)
    return rng.choice(HOURS_STANDARD)


def write_csv(path: Path, header: list[str], rows: list[list[object]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


# =============================================================================
# 5. Filtering & Option Generation
# =============================================================================

def is_food_restaurant(name: str, raw_category: str) -> bool:
    if NON_FOOD_RESTAURANT_RE.search(name) or NON_FOOD_RESTAURANT_RE.search(raw_category):
        return False
    return bool(FOOD_RESTAURANT_CATEGORY_RE.search(raw_category))


def classify_dish(category: str, name: str) -> str:
    combined = f"{category} {name}"
    for dish_type, pattern in DISH_PATTERNS:
        if pattern.search(combined):
            return dish_type
    return "other_entree"


def get_valid_option_groups(item: MenuItemRecord) -> list[tuple[str, list[OptionItem]]]:
    """Return option groups compatible with the dish type, qualifiers, and diet labels."""
    dish_type = classify_dish(item.full_category, item.name)
    combined_text = f"{item.raw_category} {item.raw_name} {item.full_category} {item.name}"
    name_lower = item.name.lower()

    is_vegan = bool(VEGAN_RE.search(combined_text))
    is_vegetarian = is_vegan or bool(VEGETARIAN_RE.search(combined_text))

    valid_groups: list[tuple[str, list[OptionItem]]] = []
    for group in OPTION_POOLS[dish_type]:
        if group.conflict_tag and CONFLICT_PATTERNS[group.conflict_tag].search(combined_text):
            continue

        compatible_options: list[OptionItem] = []
        for option in group.options:
            if is_vegetarian and MEAT_OPTION_RE.search(option.name):
                continue
            if is_vegan and DAIRY_EGG_OPTION_RE.search(option.name):
                continue
            if option.name.lower() in name_lower:
                continue
            compatible_options.append(option)

        if compatible_options:
            valid_groups.append((group.category, compatible_options))

    return valid_groups


def load_food_restaurants(path: Path) -> dict[str, RestaurantRecord]:
    restaurants: dict[str, RestaurantRecord] = {}
    with path.open("r", newline="", encoding="utf-8", errors="replace") as file:
        for row in csv.DictReader(file):
            raw_id = (row.get("id") or "").strip()
            raw_category = clean_description(row.get("category"))
            name = clean_name(row.get("name"), MAX_RESTAURANT_NAME_LEN)

            if not raw_id.isdigit() or not name or raw_id in restaurants:
                continue
            if not is_food_restaurant(name, raw_category):
                continue

            restaurants[raw_id] = RestaurantRecord(
                orig_id=raw_id,
                name=name,
                address=clean_description(row.get("full_address")),
                raw_category=raw_category,
            )
    return restaurants


def load_menus_for_restaurants(
    path: Path,
    allowed_ids: set[str],
) -> dict[str, list[MenuItemRecord]]:
    menus: dict[str, list[MenuItemRecord]] = {rid: [] for rid in allowed_ids}
    seen_names: dict[str, set[str]] = {rid: set() for rid in allowed_ids}

    with path.open("r", newline="", encoding="utf-8", errors="replace") as file:
        for row in csv.DictReader(file):
            rid = (row.get("restaurant_id") or "").strip()
            if rid not in allowed_ids:
                continue

            raw_name = html.unescape(row.get("name") or "")
            raw_category = html.unescape(row.get("category") or "")
            name = clean_name(raw_name, MAX_ITEM_NAME_LEN)
            category = clean_name(raw_category, MAX_ITEM_CATEGORY_LEN)

            if not name or NON_FOOD_ITEM_RE.search(f"{category} {name}"):
                continue
            if name.lower() in seen_names[rid]:
                continue

            price = parse_usd_price(row.get("price"))
            if price is None:
                continue

            seen_names[rid].add(name.lower())
            menus[rid].append(
                MenuItemRecord(
                    raw_category=raw_category,
                    raw_name=raw_name,
                    full_category=category,
                    category=category,
                    name=name,
                    description=clean_description(row.get("description")),
                    price=f"{price:.2f}",
                )
            )
    return menus


def select_restaurants(
    qualified_ids: list[str],
    menus: dict[str, list[MenuItemRecord]],
    desired_count: int,
    target_total_items: int,
    rng: random.Random,
) -> list[str]:
    """Randomly pick desired_count restaurants with enough total menu capacity."""
    for _ in range(20):
        candidate_ids = rng.sample(qualified_ids, k=desired_count)
        capacity = sum(min(len(menus[rid]), MAX_ITEMS_PER_RESTAURANT) for rid in candidate_ids)
        if capacity >= target_total_items:
            return sorted(candidate_ids, key=int)
    raise RuntimeError("Could not sample enough food restaurants meeting menu capacity.")


def allocate_item_quotas(
    restaurant_ids: list[str],
    menus: dict[str, list[MenuItemRecord]],
    target_total_items: int,
    rng: random.Random,
) -> dict[str, int]:
    """Assign 3..50 items per restaurant so the total matches target_total_items."""
    quotas = {rid: MIN_ITEMS_PER_RESTAURANT for rid in restaurant_ids}
    remaining = target_total_items - sum(quotas.values())

    while remaining > 0:
        expandable = [
            rid
            for rid in restaurant_ids
            if quotas[rid] < min(len(menus[rid]), MAX_ITEMS_PER_RESTAURANT)
        ]
        if not expandable:
            break

        rid = rng.choice(expandable)
        available_room = min(len(menus[rid]), MAX_ITEMS_PER_RESTAURANT) - quotas[rid]
        add_count = rng.randint(1, min(5, available_room, remaining))
        quotas[rid] += add_count
        remaining -= add_count

    return quotas


def pick_options_for_item(
    valid_groups: list[tuple[str, list[OptionItem]]],
    used_option_names: set[str],
    max_options_to_add: int,
    rng: random.Random,
) -> list[tuple[str, OptionItem]]:
    """Pick 1-2 coherent option groups and 2-3 options per group without duplicates."""
    picked: list[tuple[str, OptionItem]] = []
    num_groups = 1 if (len(valid_groups) == 1 or rng.random() < 0.65) else 2

    for group_category, options_pool in rng.sample(valid_groups, k=num_groups):
        available_options = [opt for opt in options_pool if opt.name not in used_option_names]
        if not available_options or len(picked) >= max_options_to_add:
            continue

        remaining_room = max_options_to_add - len(picked)
        max_take = min(3, len(available_options), remaining_room)
        min_take = min(2, max_take)

        for option in rng.sample(available_options, k=rng.randint(min_take, max_take)):
            used_option_names.add(option.name)
            picked.append((group_category, option))

    return picked


def generate_option_rows(
    items: list[MenuItemRecord],
    min_total: int,
    max_total: int,
    target_total: int,
    rng: random.Random,
) -> list[list[object]]:
    """Generate 0..6 semantically valid options per item within [min_total, max_total]."""
    eligible_items: list[tuple[int, list[tuple[str, list[OptionItem]]]]] = []
    for item in items:
        valid_groups = get_valid_option_groups(item)
        if valid_groups:
            eligible_items.append((item.menu_item_id, valid_groups))

    rng.shuffle(eligible_items)
    chosen_by_item: dict[int, list[tuple[str, OptionItem]]] = {}
    total_selected = 0

    # Pass 1: give ~65% of eligible items 1-2 option groups
    for item_id, valid_groups in eligible_items:
        if total_selected >= target_total:
            break
        if rng.random() > 0.65:
            continue
        max_add = min(MAX_OPTIONS_PER_ITEM, max_total - total_selected)
        picked = pick_options_for_item(valid_groups, set(), max_add, rng)
        if picked:
            chosen_by_item[item_id] = picked
            total_selected += len(picked)

    # Pass 2: if still below min_total, add options to items that have spare capacity
    if total_selected < min_total:
        for item_id, valid_groups in eligible_items:
            if total_selected >= target_total:
                break
            existing = chosen_by_item.get(item_id, [])
            remaining_room = min(MAX_OPTIONS_PER_ITEM - len(existing), max_total - total_selected)
            if remaining_room <= 0:
                continue
            used_names = {opt.name for _, opt in existing}
            picked = pick_options_for_item(valid_groups, used_names, remaining_room, rng)
            if picked:
                chosen_by_item[item_id] = existing + picked
                total_selected += len(picked)

    rows: list[list[object]] = []
    next_option_id = 1
    for item_id in sorted(chosen_by_item):
        for group_category, option in chosen_by_item[item_id]:
            rows.append([
                next_option_id,
                item_id,
                clean_name(group_category, MAX_OPTION_CATEGORY_LEN),
                clean_name(option.name, MAX_OPTION_NAME_LEN),
                sample_extra_price(option.min_extra_cents, option.max_extra_cents, rng),
            ])
            next_option_id += 1

    option_categories = enforce_null_mix([str(row[2]) for row in rows], OPTION_CATEGORY_KEEP_RATIO, rng)
    for row, category in zip(rows, option_categories):
        row[2] = category

    return rows


# =============================================================================
# 6. Main Entrypoint
# =============================================================================

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Prepare schema-aligned UberEats CSV files.")
    parser.add_argument(
        "--restaurants",
        type=int,
        choices=(20, 100),
        default=100,
        help="Number of food restaurants to prepare: 20 or 100 (default: 100).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    rng = random.Random(SEED)

    scale = args.restaurants // BASE_RESTAURANTS  # 1x for 20, 5x for 100
    items_min = BASE_TOTAL_ITEMS_MIN * scale
    items_max = BASE_TOTAL_ITEMS_MAX * scale
    options_min = BASE_TOTAL_OPTIONS_MIN * scale
    options_max = BASE_TOTAL_OPTIONS_MAX * scale

    dataset_dir = Path(__file__).resolve().parent.parent / "dataset"

    # 1. Load food-only restaurants and sample menus
    food_restaurants = load_food_restaurants(dataset_dir / "restaurants.csv")
    all_ids = sorted(food_restaurants, key=int)
    candidate_ids = rng.sample(all_ids, k=min(len(all_ids), args.restaurants * 3))
    menus = load_menus_for_restaurants(dataset_dir / "restaurant-menus.csv", set(candidate_ids))
    qualified_ids = [rid for rid in candidate_ids if len(menus[rid]) >= MIN_ITEMS_PER_RESTAURANT]

    target_items = rng.randint(items_min + 30 * scale, items_max - 20 * scale)
    selected_ids = select_restaurants(qualified_ids, menus, args.restaurants, target_items, rng)
    quotas = allocate_item_quotas(selected_ids, menus, target_items, rng)

    # 2. Build and write seed_restaurants.csv
    id_map: dict[str, int] = {}
    restaurant_created_at: dict[int, datetime] = {}

    phones = enforce_null_mix([generate_phone_number(rng) for _ in selected_ids], PHONE_KEEP_RATIO, rng)
    addresses = enforce_null_mix([food_restaurants[rid].address for rid in selected_ids], ADDRESS_KEEP_RATIO, rng)
    hours = enforce_null_mix(
        [generate_business_hours(food_restaurants[rid].raw_category, rng) for rid in selected_ids],
        BUSINESS_HOURS_KEEP_RATIO,
        rng,
    )

    restaurant_rows: list[list[object]] = []
    for new_id, orig_id, phone, address, biz_hours in zip(
        range(1, len(selected_ids) + 1), selected_ids, phones, addresses, hours
    ):
        created_at = CATALOG_START + timedelta(seconds=rng.randint(0, CATALOG_SPAN_SECONDS))
        id_map[orig_id] = new_id
        restaurant_created_at[new_id] = created_at
        restaurant_rows.append([
            new_id,
            food_restaurants[orig_id].name,
            phone,
            address,
            biz_hours,
            created_at.isoformat(),
        ])

    write_csv(
        dataset_dir / "seed_restaurants.csv",
        ["restaurant_id", "name", "phone_number", "address", "business_hours", "created_at"],
        restaurant_rows,
    )

    # 3. Build and write seed_menu_items.csv (80% category kept, 20% NULL)
    selected_items: list[MenuItemRecord] = []
    next_item_id = 1
    for orig_id in selected_ids:
        new_rest_id = id_map[orig_id]
        for item in rng.sample(menus[orig_id], k=quotas[orig_id]):
            item.menu_item_id = next_item_id
            item.restaurant_id = new_rest_id
            item.is_available = "true" if rng.random() < ITEM_AVAILABLE_RATIO else "false"
            item.created_at = (
                restaurant_created_at[new_rest_id]
                + timedelta(seconds=rng.randint(0, MAX_MENU_ITEM_DELAY_SECONDS))
            ).isoformat()
            selected_items.append(item)
            next_item_id += 1

    categories = enforce_null_mix([item.category for item in selected_items], ITEM_CATEGORY_KEEP_RATIO, rng)
    for item, category in zip(selected_items, categories):
        item.category = category

    if all(item.description for item in selected_items):
        descriptions = enforce_null_mix([item.description for item in selected_items], 0.72, rng)
        for item, desc in zip(selected_items, descriptions):
            item.description = desc

    item_rows: list[list[object]] = [
        [
            item.menu_item_id,
            item.restaurant_id,
            item.category,
            item.name,
            item.description,
            item.price,
            item.is_available,
            item.created_at,
        ]
        for item in selected_items
    ]
    write_csv(
        dataset_dir / "seed_menu_items.csv",
        ["menu_item_id", "restaurant_id", "category", "name", "description", "price", "is_available", "created_at"],
        item_rows,
    )

    # 4. Build and write seed_menu_options.csv
    target_options = rng.randint(options_min + 100 * scale, options_max - 80 * scale)
    option_rows = generate_option_rows(selected_items, options_min, options_max, target_options, rng)
    write_csv(
        dataset_dir / "seed_menu_options.csv",
        ["menu_option_id", "menu_item_id", "category", "name", "extra_price"],
        option_rows,
    )

    print(f"[done] Wrote seed CSVs to {dataset_dir}")
    print(f"  seed_restaurants.csv  : {len(restaurant_rows)} rows")
    print(f"  seed_menu_items.csv   : {len(item_rows)} rows (target range {items_min}..{items_max})")
    print(f"  seed_menu_options.csv : {len(option_rows)} rows (target range {options_min}..{options_max})")


if __name__ == "__main__":
    main()
