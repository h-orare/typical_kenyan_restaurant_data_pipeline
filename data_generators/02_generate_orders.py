"""
Generate two years of synthetic historical orders for the pipeline.

Input : clean_data/      branches, branch_hours, menu_items, menu_prices, pizza_branches (real)
        synthetic_data/  customers.csv (invented, made by 01_generate_customers.py)
Output: synthetic_data/historical_orders.csv        one row per order  (1,000,000 rows)
        synthetic_data/historical_order_items.csv   one row per item in an order

Run   : python data_generators/02_generate_orders.py      (about a minute)
Needs : Python 3.9 or later, nothing to install.

How it works
  1. Give every branch a demand score for every day (size, weekday, season, payday, growth).
  2. Share the orders of each channel over those branch-days, in proportion to the score.
  3. For each order, pick a time, a customer and a basket that are allowed at that branch.

The branches, opening hours, menu and prices are real. Every number in the settings is an
ASSUMPTION, chosen to look believable. None of it is the restaurant chain's own data.
"""

import csv
import random
from bisect import bisect, bisect_right
from collections import Counter, defaultdict
from datetime import date, timedelta
from itertools import accumulate
from pathlib import Path

# ====================== SETTINGS (all assumptions) ======================

SEED = 2027                          # same seed = same files on every run
FIRST_DAY = date(2024, 12, 26)
LAST_DAY = date(2026, 12, 25)

# ---------- Channels ----------
CHANNEL_ORDERS = {"POS": 750_000, "Glovo": 120_000, "Uber Eats": 90_000, "Bolt Food": 40_000}

# Growth per year. Apps grow faster than the restaurants.
YEARLY_GROWTH = {"POS": 0.05, "Glovo": 0.20, "Uber Eats": 0.20, "Bolt Food": 0.05}

# Towns where each app delivers, based on news reports and app guides. Towns next to
# Nairobi are assumed to be covered. In every other town, all orders go through the POS.
NEAR_NAIROBI = {"Nairobi", "Ruaka", "Ruiru", "Kikuyu"}
APP_TOWNS = {
    "Glovo": NEAR_NAIROBI | {"Thika", "Machakos", "Naivasha", "Nakuru", "Nanyuki", "Eldoret",
                             "Kisumu", "Mombasa", "Diani Beach"},
    "Uber Eats": NEAR_NAIROBI | {"Naivasha", "Nakuru", "Eldoret", "Kisumu", "Mombasa"},
    "Bolt Food": NEAR_NAIROBI | {"Mombasa"},
}
# A rider cannot collect from a departure lounge, and travellers buy at the counter.
NO_APP_LOCATIONS = {"Airport", "Railway station"}

CANCEL_RATE = {"POS": 0.01, "Glovo": 0.05, "Uber Eats": 0.05, "Bolt Food": 0.08}
APP_PICKUP_SHARE = 0.05              # app orders the customer collects; the rest are delivered
APP_CASH_SHARE = 0.12                # cash to the rider; the rest is paid inside the app

POS_PAYMENT = {"M-Pesa": 62, "Card": 26, "Cash": 12}
AIRPORT_PAYMENT = {"M-Pesa": 42, "Card": 47, "Cash": 11}      # more foreign visitors

# ---------- Demand: how busy a branch is ----------
# "size" compares an average branch of each type.
# "week" is Monday to Sunday. "holiday" applies on public holidays.
LOCATION = {
    "Mall":            {"size": 1.20, "holiday": 1.20, "dine_in": 0.80,
                        "week": [0.85, 0.85, 0.90, 0.92, 1.10, 1.30, 1.25]},
    "Street or town":  {"size": 1.10, "holiday": 0.65, "dine_in": 0.70,
                        "week": [1.08, 1.10, 1.10, 1.10, 1.15, 0.85, 0.60]},
    "Petrol station":  {"size": 0.85, "holiday": 1.10, "dine_in": 0.55,
                        "week": [0.95, 0.92, 0.94, 0.96, 1.12, 1.10, 1.02]},
    "Hospital":        {"size": 0.80, "holiday": 0.70, "dine_in": 0.60,
                        "week": [1.18, 1.15, 1.12, 1.10, 1.05, 0.78, 0.62]},
    "Airport":         {"size": 1.25, "holiday": 1.10, "dine_in": 0.60,
                        "week": [1.00, 0.92, 0.92, 1.00, 1.15, 0.95, 1.10]},
    "Railway station": {"size": 0.90, "holiday": 1.25, "dine_in": 0.35,
                        "week": [0.95, 0.85, 0.85, 0.95, 1.25, 1.05, 1.15]},
}
EXPRESS_SIZE = 0.60                  # an Express cafe is smaller than a full restaurant
BRANCH_SIZE_SPREAD = 0.30            # how much branches of the same type differ
APP_WEEK = [0.88, 0.88, 0.92, 0.95, 1.15, 1.15, 1.10]

# January is slow after the holidays, December is the peak. January to December:
MONTHS = [0.86, 0.94, 0.98, 1.02, 0.97, 0.98, 1.00, 1.05, 0.98, 1.00, 1.03, 1.18]
TRAVEL_DECEMBER = 1.12               # extra December demand at airports, the station and coast
COAST_TOWNS = {"Mombasa", "Diani Beach"}

PAYDAY_BOOST = 1.14                  # from the 28th to the 3rd
BEFORE_PAYDAY = 0.94                 # from the 20th to the 27th
CHRISTMAS_DAY = 0.55                 # open, but most people eat at home

NEW_BRANCH_START = 0.50              # a new branch starts at half its normal demand
NEW_BRANCH_DAYS = 120                # and needs this many days to reach it

CHAIN_DAY_NOISE = 0.04               # good and bad days for the whole chain
BRANCH_DAY_NOISE = 0.10              # and for one branch

# Public holidays in Kenya, including Eid dates and the national mourning day for
# Raila Odinga (2025-10-17), as declared by the government. A holiday on a Sunday
# moves to Monday. 25 December is handled by CHRISTMAS_DAY.
HOLIDAYS = {date.fromisoformat(day) for day in """
    2024-12-26
    2025-01-01 2025-03-31 2025-04-18 2025-04-21 2025-05-01 2025-06-02 2025-06-06
    2025-10-10 2025-10-17 2025-10-20 2025-12-12 2025-12-26
    2026-01-01 2026-03-20 2026-04-03 2026-04-06 2026-05-01 2026-05-27 2026-06-01
    2026-10-10 2026-10-20 2026-12-12
""".split()}

# ---------- Time of day ----------
# How busy each hour is, from 06:00 to 21:00. Closed hours are removed per branch.
#                     6  7  8  9 10 11 12 13 14 15 16 17 18 19 20 21
HOURS = {
    "Mall":          [1, 2, 4, 6, 7, 8,12,14,11, 8, 8, 8, 9,10, 6, 3],
    "Street or town":[3, 9,11, 9, 7, 7,14,15, 8, 5, 6, 8, 7, 5, 3, 1],
    "Petrol station":[4, 9,10, 8, 7, 7, 9,10, 8, 7, 8,10,10, 8, 5, 2],
    "Hospital":      [3, 8,10,10,10, 9,12,12, 9, 8, 7, 6, 5, 4, 2, 1],
    "Airport":       [8,11,10, 8, 7, 7, 8, 8, 7, 7, 8, 9, 9, 8, 6, 3],
    "Railway station":[9,14, 8, 5, 4, 6,10,12,12, 6, 4, 5, 7,10, 9, 4],
}
WEEKEND_HOURS = {                    # people get up later, and brunch is popular
    "Mall":          [0, 1, 3, 7,10,11,13,14,12,10, 9, 9, 9, 9, 6, 3],
    "Street or town":[1, 3, 7,10,11,10,12,13,10, 8, 7, 6, 6, 5, 3, 1],
    "Petrol station":[2, 5, 8,10,11,10,10,11,10, 9, 9,10, 9, 7, 4, 2],
}
APP_HOURS =          [0, 1, 3, 4, 4, 7,14,14, 7, 5, 5, 7,12,14, 9, 4]
LAST_ORDER_MINUTES = 15              # the last order is taken this long before closing

# ---------- Customers ----------
HOME_SHARE = {"Airport": 0.45, "Railway station": 0.55}   # orders made by people living there
DEFAULT_HOME_SHARE = 0.88                                 # everywhere else
FAVOURITE_BRANCH_SHARE = 0.60        # of those, how many are at the customer's usual branch
CUSTOMER_FREQUENCY_SPREAD = 0.80     # some people come every week, others twice a year
MAX_CUSTOMER_FREQUENCY = 4           # nobody comes more than 4 times as often as is typical
MONTHLY_LAPSE = 0.01                 # customers who stop coming for good, each month
# A town with few customers, such as one with a new branch, cannot fill the branch alone.
# Above this many orders per local per day, the other orders come from visitors.
MAX_ORDERS_PER_LOCAL = 0.10

# ---------- Baskets ----------
PEOPLE_PER_ORDER = {
    "Dine-in":  {1: 50, 2: 34, 3: 10, 4: 6},
    "Takeaway": {1: 80, 2: 16, 3: 4},
    "Delivery": {1: 60, 2: 27, 3: 8, 4: 5},
}
# Why people come, by time of day. "until" is the hour at which the period ends.
OCCASIONS = [
    {"until": 11, "coffee": 40, "breakfast": 43, "meal": 5,  "snack": 12},
    {"until": 15, "coffee": 13, "breakfast": 5,  "meal": 67, "snack": 15},
    {"until": 18, "coffee": 42, "breakfast": 2,  "meal": 28, "snack": 28},
    {"until": 24, "coffee": 15, "breakfast": 1,  "meal": 72, "snack": 12},
]
COFFEE_BOOST = {"Airport": 1.6, "Railway station": 1.4, "Hospital": 1.3, "Petrol station": 1.2}
APP_COFFEE = 0.35                    # few people have a hot coffee delivered

MEAL_MIX = {"Main Dishes": 28, "Burgers": 24, "Sandwiches & Wraps": 18, "Pizza": 13,
            "Salads & Soups": 10, "Tex-Mex": 7}

CHANCE = {
    "coffee is a cold drink": 0.22, "coffee with a cake": 0.36, "coffee and cake deal": 0.06,
    "breakfast with a drink": 0.62, "breakfast side": 0.12,
    "meal with a cold drink": 0.38, "meal with a cold drink (app)": 0.28,
    "meal with a hot drink": 0.24, "meal side": 0.13, "dessert": 0.05,
    "snack with a drink": 0.45,
    "take-home product": 0.015, "take-home product (airport)": 0.07,
}
ADD_ON_CHANCE = {"Drink": 0.07, "Cake": 0.06, "Omelette": 0.35, "Salad": 0.18,
                 "Sandwich": 0.14, "Pizza": 0.22}

# Best sellers. An item not listed here scores about 1, with some random difference.
POPULARITY = {
    "Cappuccino": 12, "Caffe Latte": 7, "House Coffee": 6, "Americano": 3, "Mocha": 2.5,
    "Peppermint Mocha": 0.5, "Masala Tea": 6, "Regular Tea": 5, "Classic Dawa": 4,
    "Hot Chocolate": 3, "Mango Juice": 5, "Passion Juice": 5, "Tropical Juice": 4, "Soda": 7,
    "Mineral Water (Still)": 8, "Vanilla Shake": 3, "Chocolate Shake": 3, "Classic Lemonade": 3,
    "Full House Breakfast Combo": 4, "Two Eggs with Toast and Sausage or Bacon": 4,
    "Spanish Omelette": 3, "Classic Pancakes": 3, "Hungry Man's Breakfast": 2,
    "Beef Burger": 4, "Cheese Burger": 5, "Crunchy Chicken Burger": 4, "Double-Double Burger": 1.5,
    "Chicken Quesadilla": 3, "Chicken Burrito": 2.5,
    "1/4 Chicken and Chips or Wedges": 6, "Roast Half Chicken": 3, "Grilled Fish": 2.5,
    "Butter Chicken Korma": 3, "Saucy Sizzle Stir Fry (Beef)": 2.5, "Pork Spare Ribs": 1.5,
    "The Plot Chickens Pizza": 3, "Margherita Pizza": 2, "California Chicken Wrap": 3,
    "House Club Sandwich": 3, "Chicken & Cheese Sandwich": 3,
    "Giant Samosa": 9, "Chicken Pie": 6, "Sausage Roll": 5, "Steak Pie": 4, "Chips": 6,
    "Chips Masala": 5, "Chicken Wings": 4,
    "Carrot Cake": 4, "Chocolate Fudge Cake": 4, "Assorted Muffins": 4, "Plain Croissant": 3,
    "Ice Cream Party Tub": 0.1, "Thermal Mug": 0.4, "Kenya AA Coffee Beans": 3,
}
ITEM_SPREAD = 0.40

# Any size not listed here scores 1.
SIZE_POPULARITY = {"Single": 1.0, "Double": 1.4, "Triple": 0.4, "Small": 1.3, "Large": 1.0,
                   "1000ml": 0.35, "10 Pieces": 0.25, "500g": 0.5, "750ml": 0.3, "4L": 0.2,
                   "Triple Dish": 0.4}

# ---------- Which item suits which part of the meal ----------
BREAKFAST_SIDES = {"One Egg", "Toast", "Sausage", "Bacon", "Homefries", "Baked Beans", "Avocado"}
SNACKS = {"Giant Samosa", "Chicken Pie", "Steak Pie", "Sausage Roll", "Chicken Wings", "Chips",
          "Potato Wedges", "Parsley Potato Wedges", "Chips Masala", "Mushroom Chips",
          "Chips or Wedges & Sausage", "Loaded Fries"}
COFFEE_AND_CAKE_DEAL = "Single Hot Beverage + Pastry"

# Add-ons. The menu name ends in "(Drink Extra)", "(Pizza Extra)" and so on.
MILKS = {"Lactose Free Milk (Drink Extra)", "Almond Milk (Drink Extra)",
         "Soy Milk (Drink Extra)", "Oat Milk (Drink Extra)"}
MILKY_DRINKS = {"Macchiato", "Cappuccino", "Caffe Latte", "Vanilla Latte", "Mocha",
                "Peppermint Mocha", "Malindi Macchiato", "Caramel Macchiato", "Regular Tea",
                "Masala Tea", "Malindi Chai Latte", "Hot Chocolate", "Iced Latte",
                "Iced Vanilla Latte", "Iced Mocha", "Iced Malindi Macchiato",
                "Iced Caramel Macchiato", "Iced Peppermint Mocha"}
COFFEE_DRINKS = (MILKY_DRINKS - {"Regular Tea", "Masala Tea", "Malindi Chai Latte",
                                 "Hot Chocolate"}) | {"House Coffee", "Americano", "Iced Coffee"}
CAKES = {"House Biscoff Cake", "Chocolate Fudge Cake", "Carrot Cake", "Salted Caramel Cake",
         "Seasonal Special Cake", "Brownie"}
OMELETTES = {"Plain Omelette", "Spanish Omelette", "Mushroom, Basil & Cheese Omelette",
             "Denver Omelette"}
SOUPS = {"Creamy Chicken and Veg Soup", "Roasted Garlic and Tomato Soup"}
SALAD_BASE = "Build Your Own Salad (Base)"      # nobody orders the base with nothing on it

# ====================== END OF SETTINGS ======================

# Paths start from this file, so the script works from any folder and on any computer.
PROJECT_FOLDER = Path(__file__).resolve().parent.parent
CLEAN = PROJECT_FOLDER / "clean_data"
SYNTHETIC = PROJECT_FOLDER / "synthetic_data"
ORDERS_FILE = SYNTHETIC / "historical_orders.csv"
ITEMS_FILE = SYNTHETIC / "historical_order_items.csv"

ORDER_COLUMNS = ["order_id", "channel", "channel_order_id", "restaurant_id", "customer_id",
                 "order_timestamp", "order_type", "payment_method", "order_status", "total_amount"]
ITEM_COLUMNS = ["order_id", "line_number", "item_id", "size", "quantity", "unit_price",
                "line_total"]

EXPRESS_VENUE = "Coffee Shop & Express Cafe"
TOWN_FIXES = {"Nairobi / Machakos County": "Nairobi"}      # same rule as the customer script
DAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


# ---------- Small helpers ----------

def read_csv(path):
    with open(path, encoding="utf-8-sig", newline="") as file:
        return list(csv.DictReader(file))


def minutes(clock):
    """'06:30' -> 390"""
    hour, minute = clock.split(":")
    return int(hour) * 60 + int(minute)


def opening_day(text):
    """'2024-10' or '1999' -> a date, or None if unknown. Same rule as the customer script:
    a month counts from its first day, a year alone from 1 July."""
    parts = text.split("-")
    if not parts[0].isdigit():
        return None
    return date(int(parts[0]), int(parts[1]) if len(parts) > 1 else 7, 1)


class Picker:
    """Weighted random choice. Faster than random.choices when used millions of times."""

    def __init__(self, weights):
        self.values = [value for value, weight in weights.items() if weight > 0]
        self.steps = list(accumulate(w for w in weights.values() if w > 0))

    def pick(self, rng):
        return self.values[bisect(self.steps, rng.random() * self.steps[-1])]


# ---------- Branches and demand ----------

def load_branches(rng):
    hours = defaultdict(dict)
    for row in read_csv(CLEAN / "branch_hours.csv"):
        day = DAY_NAMES.index(row["day_of_week"])
        hours[row["restaurant_id"]][day] = (minutes(row["open_time"]), minutes(row["close_time"]))
    pizza = {row["restaurant_id"] for row in read_csv(CLEAN / "pizza_branches_anonymized.csv")}

    branches = []
    for row in read_csv(CLEAN / "branches_anonymized.csv"):
        express = row["venue_type"] == EXPRESS_VENUE
        size = LOCATION[row["location_type"]]["size"] * rng.lognormvariate(0, BRANCH_SIZE_SPREAD)
        branches.append({
            "id": row["restaurant_id"],
            "town": TOWN_FIXES.get(row["city_town"], row["city_town"]),
            "type": row["location_type"],
            "express": express,
            "menu": "express" if express else "pizza" if row["restaurant_id"] in pizza else "full",
            "opened": opening_day(row["opening_date"]),
            "hours": hours[row["restaurant_id"]],
            "size": size * (EXPRESS_SIZE if express else 1),
        })
    return branches


def day_score(day, channel):
    """Everything about a day that is the same for all branches."""
    years = (day - FIRST_DAY).days / 365
    score = (1 + YEARLY_GROWTH[channel]) ** years * MONTHS[day.month - 1]
    if day.day >= 28 or day.day <= 3:
        score *= PAYDAY_BOOST
    elif day.day >= 20:
        score *= BEFORE_PAYDAY
    if (day.month, day.day) == (12, 25):
        score *= CHRISTMAS_DAY
    return score


def branch_score(branch, day, channel):
    """How many orders to expect at this branch on this day, compared with the others."""
    if branch["opened"] and day < branch["opened"]:
        return 0
    if channel != "POS" and (branch["type"] in NO_APP_LOCATIONS
                             or branch["town"] not in APP_TOWNS[channel]):
        return 0

    place = LOCATION[branch["type"]]
    score = branch["size"]
    if channel == "POS":
        score *= place["week"][day.weekday()]
        if day in HOLIDAYS:
            score *= place["holiday"]
    else:
        score *= APP_WEEK[day.weekday()]
    if day.month == 12 and (branch["type"] in NO_APP_LOCATIONS or branch["town"] in COAST_TOWNS):
        score *= TRAVEL_DECEMBER
    if branch["opened"]:
        age = (day - branch["opened"]).days
        score *= min(1, NEW_BRANCH_START + (1 - NEW_BRANCH_START) * age / NEW_BRANCH_DAYS)
    return score


def plan_orders(rng, branches, days, first_visits):
    """Decide how many orders each branch gets per day and channel.
    Returns {(day, branch number): {channel: count}}. The channel totals are exact."""
    chain_noise = {day: rng.lognormvariate(0, CHAIN_DAY_NOISE) for day in days}
    branch_noise = {(day, b): rng.lognormvariate(0, BRANCH_DAY_NOISE)
                    for day in days for b in range(len(branches))}
    plan = defaultdict(Counter)
    for channel, total in CHANNEL_ORDERS.items():
        cells, scores = [], []
        for day in days:
            shared = day_score(day, channel) * chain_noise[day]
            for b, branch in enumerate(branches):
                score = branch_score(branch, day, channel)
                if score:
                    cells.append((day, b))
                    scores.append(score * shared * branch_noise[day, b])
        # First visits of new customers are already placed, and they count as POS orders.
        if channel == "POS":
            for cell, customers in first_visits.items():
                plan[cell]["POS"] += len(customers)
                total -= len(customers)
        for cell in rng.choices(cells, cum_weights=list(accumulate(scores)), k=total):
            plan[cell][channel] += 1
    return plan


# ---------- Time of day ----------

def make_time_picker(branch_type, weekend, is_app, opens, closes):
    """Choose between 15-minute slots inside opening hours."""
    if is_app:
        profile = APP_HOURS
    elif weekend:
        profile = WEEKEND_HOURS.get(branch_type, HOURS[branch_type])
    else:
        profile = HOURS[branch_type]
    slots = range(opens, closes - LAST_ORDER_MINUTES, 15)
    # +0.2 keeps a quiet hour possible instead of impossible
    return Picker({slot: profile[slot // 60 - 6] + 0.2 for slot in slots})


# ---------- Customers ----------

class CustomerPool:
    """A group of customers, sorted by join date, so that people who have not joined yet
    can be left out by looking only at the first part of the list."""

    def __init__(self, customers):
        self.customers = sorted(customers, key=lambda c: (c["joined"], c["id"]))
        self.join_days = [c["joined"] for c in self.customers]
        self.steps = list(accumulate(c["frequency"] for c in self.customers))

    def joined_by(self, day):
        return bisect_right(self.join_days, day)

    def pick(self, rng, day, already_ordered):
        known = self.joined_by(day)
        if not known:
            return None
        for _ in range(25):
            customer = self.customers[bisect(self.steps, rng.random() * self.steps[known - 1])]
            if customer["last_day"] >= day and customer["id"] not in already_ordered:
                return customer
        return None                                  # the caller tries a larger group


def load_customers(rng, branches):
    """Give each customer habits: a usual branch, how often they come, and when they stop."""
    usual_branches = {}
    for town in {b["town"] for b in branches}:
        local = {n: b["size"] for n, b in enumerate(branches)
                 if b["town"] == town and b["type"] not in NO_APP_LOCATIONS}
        usual_branches[town] = Picker(local)

    customers = []
    for row in read_csv(SYNTHETIC / "customers.csv"):
        joined = date.fromisoformat(row["join_date"])
        months_active = rng.expovariate(MONTHLY_LAPSE)
        customers.append({
            "id": row["customer_id"],
            "town": row["home_town"],
            "joined": joined,
            "last_day": joined + timedelta(days=int(months_active * 30.4)),
            "frequency": min(MAX_CUSTOMER_FREQUENCY,
                             rng.lognormvariate(0, CUSTOMER_FREQUENCY_SPREAD)),
            "favourite": usual_branches[row["home_town"]].pick(rng),
        })
    return customers


def place_first_visits(rng, customers, branches):
    """A customer who joins during the two years orders on the join date, because that is the
    day a till first recorded them. They go to their usual branch if it is open by then."""
    visits = defaultdict(list)
    for customer in customers:
        day = customer["joined"]
        if not FIRST_DAY <= day <= LAST_DAY:
            continue
        choices = [customer["favourite"]] + rng.sample(range(len(branches)), len(branches))
        for b in choices:
            branch = branches[b]
            if (branch["town"] == customer["town"] and branch["type"] not in NO_APP_LOCATIONS
                    and (branch["opened"] is None or branch["opened"] <= day)):
                visits[day, b].append(customer)
                break
        else:
            raise ValueError(f"No open branch in {customer['town']} on {day}")
    return visits


# ---------- Menu and baskets ----------

def load_menus(rng):
    """Return {"express" | "full" | "pizza": {group: Picker}} and the add-ons of each item.
    Pickers return (item_id, size, price), so a price can never be wrong."""
    items = {row["item_id"]: row for row in read_csv(CLEAN / "menu_items_anonymized.csv")}
    names = {row["item_name"] for row in items.values()}
    used_names = (set(POPULARITY) | BREAKFAST_SIDES | SNACKS | MILKS | MILKY_DRINKS | COFFEE_DRINKS
                  | CAKES | OMELETTES | SOUPS | {SALAD_BASE, COFFEE_AND_CAKE_DEAL})
    if used_names - names:
        raise ValueError(f"Not on the menu: {used_names - names}")

    score = {item_id: POPULARITY.get(row["item_name"], rng.lognormvariate(0, ITEM_SPREAD))
             for item_id, row in items.items()}

    prices = defaultdict(list)
    for row in read_csv(CLEAN / "menu_prices.csv"):
        prices[row["item_id"]].append(
            (row["size"], int(row["price_kes"]), row["on_express_menu"] == "true"))

    def group_of(item):
        """The part of a basket that an item belongs to."""
        name, category = item["item_name"], item["category"]
        if name == COFFEE_AND_CAKE_DEAL:
            return "deal"
        if category in ("Coffee", "Tea & Chocolate"):
            return "hot drink"
        if category == "Snacks & Sides":
            return ("snack" if name in SNACKS
                    else "breakfast side" if name in BREAKFAST_SIDES else "meal side")
        return category

    def add_ons_for(item):
        """Return the kind of add-on that fits this item, and the names of the add-ons."""
        name, category = item["item_name"], item["category"]
        if name in MILKY_DRINKS | COFFEE_DRINKS:
            fitting = set(MILKS) if name in MILKY_DRINKS else set()
            if name in COFFEE_DRINKS:
                fitting |= {"Espresso Shot (Drink Extra)", "Flavored Syrup Shot (Drink Extra)"}
            return "Drink", fitting
        kind = ("Cake" if name in CAKES else "Omelette" if name in OMELETTES
                else "Salad" if category == "Salads & Soups" and name not in SOUPS
                else "Sandwich" if category == "Sandwiches & Wraps"
                else "Pizza" if category == "Pizza" else None)
        return kind, {n for n in names if n.endswith(f"({kind} Extra)")}

    menus, add_ons = {}, {}
    for menu in ("express", "full", "pizza"):
        def options(item_id):
            sizes = [(size, price) for size, price, on_express in prices[item_id]
                     if on_express or menu != "express"]
            total = sum(SIZE_POPULARITY.get(size, 1) for size, _ in sizes)
            return {(item_id, size, price): score[item_id] * SIZE_POPULARITY.get(size, 1) / total
                    for size, price in sizes}

        groups = defaultdict(dict)
        for item_id, item in items.items():
            if item["category"] != "Add-ons" and (item["category"] != "Pizza" or menu == "pizza"):
                groups[group_of(item)].update(options(item_id))
        menus[menu] = {group: Picker(choices) for group, choices in groups.items() if choices}
        menus[menu]["meal type"] = Picker(
            {category: share for category, share in MEAL_MIX.items() if groups.get(category)})

        for item_id, item in items.items():
            kind, fitting = add_ons_for(item)
            choices = {}
            for other_id, other in items.items():
                if other["item_name"] in fitting:
                    choices.update(options(other_id))
            if choices:
                add_ons[menu, item_id] = (kind, Picker(choices))

    salad_base = next(i for i, row in items.items() if row["item_name"] == SALAD_BASE)
    combos = {i for i, row in items.items() if row["is_combo"] == "true"}
    return menus, add_ons, combos, salad_base


def make_basket(rng, menu, add_ons, menu_name, combos, salad_base, occasion_picker, people,
                is_app, is_airport):
    """Return {(item_id, size, price): quantity}. The same item twice is one line, quantity 2."""
    basket = Counter()
    chance = rng.random

    def add(group):
        if group not in menu:                        # not sold here, such as desserts at Express
            return None
        choice = menu[group].pick(rng)
        basket[choice] += 1
        return choice[0]

    for _ in range(people):
        occasion = occasion_picker.pick(rng)
        if occasion == "coffee":
            if chance() < CHANCE["coffee and cake deal"]:
                add("deal")
            else:
                cold = chance() < CHANCE["coffee is a cold drink"]
                add("Cold Drinks" if cold else "hot drink")
                if chance() < CHANCE["coffee with a cake"]:
                    add("Cakes & Pastries")
        elif occasion == "breakfast":
            if add("Breakfast & Brunch") not in combos:     # a combo already includes a drink
                if chance() < CHANCE["breakfast with a drink"]:
                    add("hot drink")
            if chance() < CHANCE["breakfast side"]:
                add("breakfast side")
        elif occasion == "meal":
            if add(menu["meal type"].pick(rng)) not in combos:
                if chance() < CHANCE["meal with a cold drink (app)" if is_app
                                     else "meal with a cold drink"]:
                    add("Cold Drinks")
                elif chance() < CHANCE["meal with a hot drink"]:
                    add("hot drink")
            if chance() < CHANCE["meal side"]:
                add("meal side")
            if chance() < CHANCE["dessert"]:
                add("Desserts & Ice Cream")
        else:
            add("snack")
            if chance() < CHANCE["snack with a drink"]:
                add("Cold Drinks" if chance() < 0.5 else "hot drink")

    if chance() < CHANCE["take-home product (airport)" if is_airport else "take-home product"]:
        add("Take-home Products")

    # Add-ons come last, because each one must fit something already in the basket.
    for item_id, _, _ in list(basket):
        if (menu_name, item_id) in add_ons:
            kind, picker = add_ons[menu_name, item_id]
            if item_id == salad_base:
                for _ in range(rng.randint(2, 4)):
                    basket[picker.pick(rng)] += 1
            elif chance() < ADD_ON_CHANCE[kind]:
                basket[picker.pick(rng)] += 1
    return basket


# ---------- Putting it together ----------

def make_app_references(rng):
    """Each app numbers orders its own way. These formats are invented."""
    count = CHANNEL_ORDERS
    glovo = rng.sample(range(10**8, 10**9), count["Glovo"])          # sample() never repeats
    uber = rng.sample(range(16**7, 16**8), count["Uber Eats"])
    bolt = rng.sample(range(10**6, 10**7), count["Bolt Food"])
    return {"Glovo": iter([f"GLV-{n}" for n in glovo]),
            "Uber Eats": iter([f"UE-{n:08X}" for n in uber]),
            "Bolt Food": iter([f"BLT-{n}" for n in bolt])}


def make_occasion_pickers():
    """One picker per location type, app or not, and hour."""
    pickers = {}
    for place in LOCATION:
        for is_app in (False, True):
            boost = APP_COFFEE if is_app else COFFEE_BOOST.get(place, 1)
            for hour in range(24):
                period = next(p for p in OCCASIONS if hour < p["until"])
                weights = {name: share for name, share in period.items() if name != "until"}
                weights["coffee"] *= boost
                pickers[place, is_app, hour] = Picker(weights)
    return pickers


def main():
    rng = random.Random(SEED)
    days = [FIRST_DAY + timedelta(days=n) for n in range((LAST_DAY - FIRST_DAY).days + 1)]

    branches = load_branches(rng)
    customers = load_customers(rng, branches)
    menus, add_ons, combos, salad_base = load_menus(rng)
    first_visits = place_first_visits(rng, customers, branches)
    plan = plan_orders(rng, branches, days, first_visits)

    everyone = CustomerPool(customers)
    by_town = {town: CustomerPool([c for c in customers if c["town"] == town])
               for town in {b["town"] for b in branches}}
    visitors = {town: CustomerPool([c for c in customers if c["town"] != town])
                for town in by_town}
    by_favourite = [CustomerPool([c for c in customers if c["favourite"] == n])
                    for n in range(len(branches))]

    references = make_app_references(rng)
    occasions = make_occasion_pickers()
    people_pickers = {kind: Picker(shares) for kind, shares in PEOPLE_PER_ORDER.items()}
    pos_payment, airport_payment = Picker(POS_PAYMENT), Picker(AIRPORT_PAYMENT)
    time_pickers = {}

    order_count = line_count = 0
    channel_totals, month_totals = Counter(), Counter()

    with open(ORDERS_FILE, "w", encoding="utf-8", newline="") as orders_out, \
         open(ITEMS_FILE, "w", encoding="utf-8", newline="") as items_out:
        orders_csv = csv.writer(orders_out, lineterminator="\n")
        items_csv = csv.writer(items_out, lineterminator="\n")
        orders_csv.writerow(ORDER_COLUMNS)
        items_csv.writerow(ITEM_COLUMNS)

        for day in days:
            weekend = day.weekday() >= 5 or day in HOLIDAYS

            # Step 1: the time, branch and channel of today's orders, in time order.
            # Sorting first means a lower order_id is always an earlier order.
            todays_orders = []
            for b, branch in enumerate(branches):
                opens, closes = branch["hours"][day.weekday()]
                first_timers = list(first_visits.get((day, b), []))
                for channel, count in plan.get((day, b), {}).items():
                    key = (branch["type"], weekend, channel != "POS", opens, closes)
                    if key not in time_pickers:
                        time_pickers[key] = make_time_picker(*key)
                    for _ in range(count):
                        second = time_pickers[key].pick(rng) * 60 + rng.randrange(15 * 60)
                        new = first_timers.pop() if channel == "POS" and first_timers else None
                        todays_orders.append((second, b, channel, new))
            todays_orders.sort(key=lambda order: order[:3])

            # One order per customer per day. This also stops one person from
            # buying in Mombasa and Nairobi within the same hour.
            already_ordered = {new["id"] for *_, new in todays_orders if new}
            orders_per_branch = Counter(b for _, b, _, _ in todays_orders)

            order_rows, item_rows = [], []
            for second, b, channel, customer in todays_orders:
                branch = branches[b]
                town, place = branch["town"], branch["type"]
                is_app = channel != "POS"

                # Step 2: the customer. Try the most likely group first, then larger ones.
                if customer is None:
                    locals_limit = (MAX_ORDERS_PER_LOCAL * by_town[town].joined_by(day)
                                    / orders_per_branch[b])
                    if rng.random() < min(HOME_SHARE.get(place, DEFAULT_HOME_SHARE), locals_limit):
                        pools = [by_town[town], visitors[town], everyone]
                        if rng.random() < FAVOURITE_BRANCH_SHARE:
                            pools.insert(0, by_favourite[b])
                    else:
                        pools = [visitors[town], everyone]
                    for pool in pools:
                        customer = pool.pick(rng, day, already_ordered)
                        if customer:
                            break
                    else:
                        raise ValueError(f"No customer available on {day}")
                    already_ordered.add(customer["id"])

                # Step 3: how it was ordered and paid.
                if is_app:
                    order_type = "Takeaway" if rng.random() < APP_PICKUP_SHARE else "Delivery"
                    payment = "Cash" if rng.random() < APP_CASH_SHARE else "In-app"
                    reference = next(references[channel])
                else:
                    dine_in = LOCATION[place]["dine_in"] * (0.7 if branch["express"] else 1)
                    order_type = "Dine-in" if rng.random() < dine_in else "Takeaway"
                    payment = (airport_payment if place == "Airport" else pos_payment).pick(rng)
                    reference = ""
                status = "Cancelled" if rng.random() < CANCEL_RATE[channel] else "Completed"

                # Step 4: the basket.
                basket = make_basket(
                    rng, menus[branch["menu"]], add_ons, branch["menu"], combos, salad_base,
                    occasions[place, is_app, second // 3600], people_pickers[order_type].pick(rng),
                    is_app, place == "Airport")

                order_count += 1
                order_id = f"JO-{order_count:07d}"
                total = 0
                for line, ((item_id, size, price), quantity) in enumerate(basket.items(), start=1):
                    total += price * quantity
                    item_rows.append((order_id, line, item_id, size, quantity, price,
                                      price * quantity))
                clock = f"{second // 3600:02d}:{second // 60 % 60:02d}:{second % 60:02d}"
                order_rows.append((order_id, channel, reference, branch["id"], customer["id"],
                                   f"{day} {clock}", order_type, payment, status, total))
                channel_totals[channel] += 1

            # Save day by day, so the computer never holds two years of orders in memory.
            orders_csv.writerows(order_rows)
            items_csv.writerows(item_rows)
            line_count += len(item_rows)
            month_totals[f"{day:%Y-%m}"] += len(order_rows)

    if channel_totals != Counter(CHANNEL_ORDERS):
        raise ValueError(f"Wrong channel totals: {channel_totals}")

    print(f"Saved {order_count:,} orders and {line_count:,} order lines to {SYNTHETIC}")
    for channel, count in channel_totals.items():
        print(f"  {channel:<10} {count:>8,}  {count / order_count:.1%}")
    print("Orders per month:")
    for month, count in month_totals.items():
        print(f"  {month}  {count:>7,}")


if __name__ == "__main__":
    main()
