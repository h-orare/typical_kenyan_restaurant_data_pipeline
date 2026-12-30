"""
Generate synthetic customer reviews for the pipeline.

Input : clean_data/      menu_items_anonymized.csv (real)
        synthetic_data/  historical_orders.csv and historical_order_items.csv (invented)
        review_phrases.py, the phrases the texts are built from
Output: synthetic_data/reviews_anonymized.csv             one row per review (5,000 rows)
        answer_key/reviews_answer_key.csv      NOT AN INPUT TO THE PIPELINE

Run   : python data_generators/03_generate_reviews.py      (under a minute)
Needs : Python 3.9 or later, nothing to install.

How it works
  1. Choose the orders that get a review. An order gets one review at most.
  2. Give each review a rating, then decide what it praises and what it complains about.
  3. Build the text from phrases that fit the order: its dishes, order type and total.

The answer key records what each text was MEANT to say. The AI in Databricks reads only
review_text, and its answers are compared with the key to measure how accurate it is.
Every number in the settings is an ASSUMPTION, not the restaurant chain's own data.
"""

import csv
import random
import re
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path

from review_phrases import AND, BUT, CANCELLED, CLOSERS, NEUTRAL, OPENERS, PHRASES, TIMES

# ====================== SETTINGS (all assumptions) ======================

SEED = 2028                          # same seed = same files on every run
PERIOD_END = datetime(2026, 12, 25, 23, 59, 59)
LAST_ORDER = datetime(2026, 12, 25, 18, 0)     # later orders leave no time for a review

# How many reviews come from each group of orders. App users are asked to rate every order,
# so they write more reviews than restaurant guests.
REVIEWS = {("POS", "Completed"): 2_200, ("App", "Completed"): 2_680, ("Any", "Cancelled"): 120}
LANGUAGES = {"English": 4_250, "Swahili": 350, "Sheng": 400}   # Sheng includes mixed language

RATINGS = {5: 38, 4: 25, 3: 14, 2: 10, 1: 13}
CANCELLED_RATINGS = {1: 75, 2: 25}
# Positive: only praise. Negative: only complaints. Mixed: both. Neutral: no strong opinion.
SENTIMENT = {5: {"positive": 100}, 4: {"positive": 82, "mixed": 18},
             3: {"mixed": 55, "neutral": 45}, 2: {"negative": 78, "mixed": 22},
             1: {"negative": 100}}

# What people write about, by order type.
TOPICS = {
    "Dine-in":  {"food quality": 36, "service": 34, "pricing": 16, "portion size": 14},
    "Takeaway": {"food quality": 38, "service": 28, "pricing": 18, "portion size": 16},
    "Delivery": {"food quality": 29, "delivery": 36, "service": 7, "pricing": 14,
                 "portion size": 14},
}
TOPIC_COUNT = {1: 45, 2: 42, 3: 13}  # how many topics a praising or complaining review has

OPENER_CHANCE = 0.30
CLOSER_CHANCE = 0.45
ALL_LOWERCASE = 0.20                 # people type quickly on a phone
NO_FULL_STOP = 0.25
EXCLAMATION = 0.15                   # 5 star and 1 star reviews only

# Time between the order and the review: usually hours, sometimes days.
MINIMUM_WAIT = 45                    # minutes
MINIMUM_WAIT_AFTER_DELAY = 150       # if the review complains about waiting, it must have happened
TYPICAL_WAIT = 300
WAIT_SPREAD = 1.3
MAXIMUM_WAIT = 14 * 24 * 60
REVIEW_HOURS = range(6, 24)          # nobody writes at 3 in the morning

# ---------- What people call a dish ----------
SPOKEN_NAMES = {
    "1/4 Chicken and Chips or Wedges": "quarter chicken",
    "Roast Half Chicken": "half chicken",
    "Bacon, Lettuce and Tomato (BLT) Sandwich": "BLT sandwich",
    "Mushroom, Basil & Cheese Omelette": "mushroom omelette",
    "Two Eggs with Toast": "eggs and toast",
    "Two Eggs with Toast and Chips or Homefries": "eggs and toast",
    "Two Eggs with Toast and Sausage or Bacon": "eggs and toast",
    "Egg & Cheese Breakfast Sandwich with Sausage or Bacon": "breakfast sandwich",
    "Egg & Cheese Breakfast Sandwich": "breakfast sandwich",
    "Egg and Cheese Breakfast Burrito": "breakfast burrito",
    "Sausage and Egg Breakfast Burrito": "breakfast burrito",
    "Grilled Chicken & Sundried Tomato Sandwich": "chicken and sundried tomato sandwich",
    "Apple, Carrot & Roasted Cashew Salad": "apple and carrot salad",
    "Caesar Salad with Grilled Chicken": "chicken Caesar salad",
    "Saucy Sizzle Stir Fry (Chicken)": "chicken stir fry",
    "Saucy Sizzle Stir Fry (Beef)": "beef stir fry",
    "Single Fluffy Homemade Pancake": "pancake",
    "A la Carte Sweet Crepes": "sweet crepes",
    "Crepe with a Scoop of Ice Cream": "crepe with ice cream",
    "Assorted Muffins": "muffin",
    "Chips or Wedges & Sausage": "chips and sausage",
    "The Plot Chickens Pizza": "Plot Chickens pizza",
    "The Morning Burst Combo": "Morning Burst combo",
}
KEEP_CAPITALS = {"BBQ", "Spanish", "Denver", "Swahili", "California", "Hawaiian",
                 "Hawaiian-Twist", "Caesar", "Malindi", "Ben's", "Shirley", "Temple", "Margherita"}
PLURAL_NAMES = {"eggs and toast", "sweet crepes", "chips and sausage", "chips", "chicken wings",
                "loaded fries", "potato wedges", "parsley potato wedges", "mushroom chips",
                "classic pancakes", "cinnamon rolls", "tea cakes", "grilled chicken fajitas",
                "sticky chicken tenders", "grilled pork chops", "pork spare ribs"}

# Items nobody reviews by name, or that the phrases would not fit.
NOT_NAMED = {"Soda", "Diet Soda", "Mineral Water (Still)", "Mineral Water (Sparkling)", "Fruit Salad",
             "Fruit Salad with Yogurt, Honey and Nuts", "Hot Oatmeal Porridge", "Homemade Granola",
             "Creamy Chicken and Veg Soup", "Roasted Garlic and Tomato Soup",
             "Build Your Own Salad (Base)", "Single Hot Beverage + Pastry", "Ice Cream Party Tub"}
NAMED_SNACKS = {"Giant Samosa", "Chicken Pie", "Steak Pie", "Sausage Roll", "Chicken Wings",
                "Potato Wedges", "Parsley Potato Wedges", "Chips", "Chips Masala", "Mushroom Chips",
                "Chips or Wedges & Sausage", "Loaded Fries"}
SOFT_SNACKS = {"Chips Masala", "Loaded Fries"}                 # eaten with sauce, never crisp
GRILLS = {"Grilled Fish", "Pan Fried Fish Fillet", "1/4 Chicken and Chips or Wedges",
          "Grilled Chicken Breast", "Roast Half Chicken", "Barbecue Roast Chicken",
          "Grilled Steak", "Pepper Steak", "Mushroom Steak", "Grilled Pork Chops", "Pork Spare Ribs"}
SWEET_BREAKFASTS = {"A la Carte Sweet Crepes", "Sweet Crepes Combo", "Classic Pancakes",
                    "Single Fluffy Homemade Pancake", "Pancakes Combo"}

# ====================== END OF SETTINGS ======================

# Paths start from this file, so the script works from any folder and on any computer.
PROJECT_FOLDER = Path(__file__).resolve().parent.parent
MENU_FILE = PROJECT_FOLDER / "clean_data" / "menu_items_anonymized.csv"
ORDERS_FILE = PROJECT_FOLDER / "synthetic_data" / "historical_orders.csv"
ITEMS_FILE = PROJECT_FOLDER / "synthetic_data" / "historical_order_items.csv"
REVIEWS_FILE = PROJECT_FOLDER / "synthetic_data" / "reviews_anonymized.csv"
# In a folder of its own, so that loading synthetic_data can never pick it up by accident.
ANSWER_KEY_FILE = PROJECT_FOLDER / "answer_key" / "reviews_answer_key.csv"

REVIEW_COLUMNS = ["review_id", "order_id", "rating", "review_text", "review_timestamp"]
ANSWER_COLUMNS = ["review_id", "language", "intended_sentiment", "intended_praise",
                  "intended_issues"]


# ---------- Small helpers ----------

def read_csv(path):
    """Yield one row at a time, so the large order files never fill the memory."""
    with open(path, encoding="utf-8-sig", newline="") as file:
        yield from csv.DictReader(file)


def write_csv(path, columns, rows):
    path.parent.mkdir(exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(columns)
        writer.writerows(rows)


def pick(rng, weights):
    """{'a': 3, 'b': 1} -> 'a' three times out of four"""
    return rng.choices(list(weights), weights=list(weights.values()))[0]


def expand(rng, phrase):
    """'(great|good) food' -> 'great food' or 'good food'"""
    text = re.sub(r"\(([^()]*\|[^()]*)\)", lambda match: rng.choice(match[1].split("|")), phrase)
    return re.sub(r" +", " ", text).replace(" ,", ",").strip()


# ---------- Dishes ----------

def spoken_name(item_name):
    if item_name in SPOKEN_NAMES:
        return SPOKEN_NAMES[item_name]
    # "Cheese Quesadilla" -> "cheese quesadilla", "Masala Tea Pot" -> "masala tea"
    words = item_name.replace("&", "and").replace(" Tea Pot", " Tea").split()
    return " ".join(word if word in KEEP_CAPITALS else word.lower() for word in words)


def dish_kinds(item):
    """Which phrases suit a dish. An empty set means the dish is never named."""
    name, category = item["item_name"], item["category"]
    if name in NOT_NAMED or category in ("Add-ons", "Take-home Products"):
        return set()
    if category in ("Coffee", "Tea & Chocolate"):
        return {"hot drink", "drink"}
    if category == "Cold Drinks":
        return {"cold drink", "drink"}
    if category in ("Cakes & Pastries", "Desserts & Ice Cream"):
        return {"sweet"}
    if name in SWEET_BREAKFASTS:
        return {"sweet"}
    if category == "Salads & Soups":
        return {"salad"}
    if category == "Snacks & Sides":
        if name not in NAMED_SNACKS:
            return set()
        return {"meal"} if name in SOFT_SNACKS else {"meal", "crisp"}
    if category == "Pizza" or name.startswith("Crunchy"):
        return {"meal", "crisp"}
    return {"meal", "grill"} if name in GRILLS else {"meal"}


# ---------- Step 1: which orders get a review ----------

def choose_orders(rng, menu):
    """Return the reviewed orders. Each has at least one dish that a review can name."""
    groups = defaultdict(list)
    for order in read_csv(ORDERS_FILE):
        if order["order_timestamp"] < str(LAST_ORDER):
            channel = "POS" if order["channel"] == "POS" else "App"
            status = order["order_status"]
            groups["Any" if status == "Cancelled" else channel, status].append(
                (order["order_id"], order["order_timestamp"], order["order_type"],
                 status, order["total_amount"]))

    # Take twice as many as needed, because some orders only have water or coffee beans.
    candidates = {group: rng.sample(groups[group], count * 2) for group, count in REVIEWS.items()}
    baskets = {order[0]: [] for orders in candidates.values() for order in orders}
    for line in read_csv(ITEMS_FILE):
        if line["order_id"] in baskets:
            baskets[line["order_id"]].append((menu[line["item_id"]], int(line["quantity"])))

    chosen = []
    for group, count in REVIEWS.items():
        usable = []
        for order_id, ordered_at, order_type, status, total in candidates[group]:
            dishes = [item for item, _ in baskets[order_id] if dish_kinds(item)]
            if dishes:
                usable.append({"id": order_id, "time": datetime.fromisoformat(ordered_at),
                               "type": order_type, "status": status, "total": int(total),
                               "dishes": dishes,
                               "pieces": sum(quantity for _, quantity in baskets[order_id])})
        if len(usable) < count:
            raise ValueError(f"Only {len(usable)} usable orders for {group}")
        chosen += usable[:count]
    return chosen


# ---------- Steps 2 and 3: what a review says ----------

def choose_topics(rng, order_type, count):
    """Different topics, the likely ones first."""
    weights, topics = dict(TOPICS[order_type]), []
    for _ in range(count):
        topic = pick(rng, weights)
        topics.append(topic)
        del weights[topic]
    return topics


def plan_review(rng, order, rating):
    """Return the sentiment, the topics praised and the topics complained about."""
    if order["status"] == "Cancelled":
        return "negative", [], ["delivery" if order["type"] == "Delivery" else "service"]
    sentiment = pick(rng, SENTIMENT[rating])
    if sentiment == "neutral":
        return sentiment, [], []
    if sentiment == "mixed":
        # 2 stars leans to complaints, so it sometimes has a second one.
        topics = choose_topics(rng, order["type"], rng.randint(2, 3) if rating == 2 else 2)
        return sentiment, topics[:1], topics[1:]
    topics = choose_topics(rng, order["type"], pick(rng, TOPIC_COUNT))
    return (sentiment, topics, []) if sentiment == "positive" else (sentiment, [], topics)


def fitting(options, situations):
    """All phrases whose situation is true for this order."""
    return [phrase for situation, phrases in options.items() if situation in situations
            for phrase in phrases]


def join_clauses(rng, clauses, language):
    """['a', 'b', 'c'] -> 'a and b. c' or 'a. b. c' or 'a, b. c'"""
    text = clauses[0]
    for clause in clauses[1:]:
        and_word = AND[language]
        separators = [". ", ". ", ", "]
        if and_word not in text and and_word not in clause:
            separators += [and_word, and_word]
        text += rng.choice(separators) + clause
    return text


def write_text(rng, order, item, language, rating, sentiment, praised, issues):
    kinds = dish_kinds(item)
    situations = kinds | {order["type"], "any"}
    if "meal" in kinds:
        situations.add("food")

    def say(topic, mood):
        return expand(rng, rng.choice(fitting(PHRASES[language][topic][mood], situations)))

    if order["status"] == "Cancelled":
        options = CANCELLED[language]["Delivery" if order["type"] == "Delivery" else "other"]
        text = expand(rng, rng.choice(options))
    elif sentiment == "neutral":
        text = expand(rng, rng.choice(fitting(NEUTRAL[language], situations)))
    elif sentiment == "mixed":
        good = join_clauses(rng, [say(topic, "good") for topic in praised], language)
        bad = join_clauses(rng, [say(topic, "bad") for topic in issues], language)
        parts = [bad, good] if rng.random() < 0.3 else [good, bad]
        # "but" joins two parts; "my only problem" fits only if one complaint comes last
        links = [link for link in BUT[language]
                 if ("problem" not in link and "shida" not in link)
                 or (parts[1] is bad and len(issues) == 1)]
        text = rng.choice(links).join(parts)
    else:
        mood, topics = ("good", praised) if praised else ("bad", issues)
        text = join_clauses(rng, [say(topic, mood) for topic in topics], language)

    if order["status"] != "Cancelled" and rng.random() < OPENER_CHANCE:
        style = "ordered in" if order["type"] == "Delivery" else "visit"
        text = expand(rng, rng.choice(OPENERS[language][style])) + ". " + text
    if rating != 3 and rng.random() < CLOSER_CHANCE:
        text += ". " + expand(rng, rng.choice(CLOSERS[language][rating]))
    return text


def fill_in(text, order, item, language):
    """Replace {dish}, {total} and the other placeholders."""
    dish = spoken_name(item["item_name"])
    plural = dish in PLURAL_NAMES
    several = order["pieces"] >= 4       # enough for two people, so "we" makes sense
    hour = order["time"].hour
    values = {
        "dish": dish, "total": f"{order['total']:,}",
        "was": "were" if plural else "was", "it": "they" if plural else "it",
        "we": "we" if several else "I", "us": "us" if several else "me",
        "our": "our" if several else "my",
        "ili": "zilikuwa" if plural else "ilikuwa", "haiku": "hazikuwa" if plural else "haikuwa",
        "time": TIMES[language][0 if hour < 12 else 1 if hour < 17 else 2],
    }
    return text.format(**values)


def tidy(rng, text, rating):
    """Capital letters and full stops, or the lack of them."""
    text = re.sub(r"(^|[.] )([a-z])", lambda match: match[1] + match[2].upper(), text)
    if rng.random() < ALL_LOWERCASE:
        text = text.lower()
    if rating in (1, 5) and rng.random() < EXCLAMATION:
        return text + "!"
    return text if rng.random() < NO_FULL_STOP else text + "."


def make_text(rng, order, used_texts, **review):
    """Try until the text is new and names a dish at most once."""
    for _ in range(500):
        item = rng.choice(order["dishes"])
        text = write_text(rng, order, item, **review)
        if text.count("{dish}") > 1:
            continue
        text = tidy(rng, fill_in(text, order, item, review["language"]), review["rating"])
        same = re.sub(r"\W+", " ", text.lower()).strip()
        if same not in used_texts:
            used_texts.add(same)
            return text
    raise ValueError(f"No new text for {order['id']}: add phrases for {review}")


def praise_in_key(text, praised):
    """The praised topics, as a reader sees them. Only changes the answer key, never a text.

    "My drink was made exactly how I asked" is written as a food phrase, but it praises the
    staff for following a request, so the key calls it service (Sling, 2026-12-28).
    """
    if "made exactly how i asked" in text.lower():
        return (set(praised) - {"food quality"}) | {"service"}
    return praised


def review_time(rng, order, issues):
    waited = order["status"] == "Cancelled" or {"service", "delivery"} & set(issues)
    minimum = MINIMUM_WAIT_AFTER_DELAY if waited else MINIMUM_WAIT
    while True:
        minutes = minimum + rng.lognormvariate(0, WAIT_SPREAD) * TYPICAL_WAIT
        moment = order["time"] + timedelta(seconds=int(minutes * 60))
        if minutes <= MAXIMUM_WAIT and moment <= PERIOD_END and moment.hour in REVIEW_HOURS:
            return moment


# ---------- Putting it together ----------

def main():
    rng = random.Random(SEED)
    menu = {row["item_id"]: row for row in read_csv(MENU_FILE)}
    unknown = ((set(SPOKEN_NAMES) | NOT_NAMED | NAMED_SNACKS | GRILLS | SWEET_BREAKFASTS)
               - {item["item_name"] for item in menu.values()})
    if unknown:
        raise ValueError(f"Not on the menu: {unknown}")

    orders = choose_orders(rng, menu)
    languages = [language for language, count in LANGUAGES.items() for _ in range(count)]
    rng.shuffle(languages)

    reviews, used_texts = [], set()
    for order, language in zip(orders, languages):
        cancelled = order["status"] == "Cancelled"
        rating = pick(rng, CANCELLED_RATINGS if cancelled else RATINGS)
        sentiment, praised, issues = plan_review(rng, order, rating)
        text = make_text(rng, order, used_texts, language=language, rating=rating,
                         sentiment=sentiment, praised=praised, issues=issues)
        reviews.append((review_time(rng, order, issues), order["id"], rating, text,
                        language, sentiment,
                        "; ".join(sorted(praise_in_key(text, praised))) or "none",
                        "; ".join(sorted(issues)) or "none"))

    # Sort by time, so a lower review_id is always an earlier review.
    reviews.sort()
    review_rows, answer_rows = [], []
    for number, review in enumerate(reviews, 1):
        moment, order_id, rating, text, language, sentiment, praise, issues = review
        review_id = f"JR-{number:05d}"
        review_rows.append((review_id, order_id, rating, text, moment))
        answer_rows.append((review_id, language, sentiment, praise, issues))
    write_csv(REVIEWS_FILE, REVIEW_COLUMNS, review_rows)
    write_csv(ANSWER_KEY_FILE, ANSWER_COLUMNS, answer_rows)

    print(f"Saved {len(review_rows):,} reviews to {REVIEWS_FILE}")
    for label, column in (("Rating", 2), ("Language", 4), ("Sentiment", 5)):
        print(label, dict(sorted(Counter(row[column] for row in reviews).items())))


if __name__ == "__main__":
    main()
