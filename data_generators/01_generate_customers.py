
import csv
import random
from collections import Counter
from datetime import date, timedelta
from pathlib import Path

# ---------- Settings ----------

SEED = 2026                 # same seed = same file on every run
CUSTOMER_COUNT = 20_000

# A join date is the day a till or an app first recorded the customer.
# The orders cover two years, 2024-12-26 to 2026-12-25. Starting four years before them
# means about 62% of customers are already known when the orders begin.
FIRST_JOIN_DATE = date(2021, 1, 1)
LAST_JOIN_DATE = date(2026, 12, 25)

# The first version of this file started in 2024. The random draws below still use that start,
# so every customer keeps the same ID, name, phone number and town. Only join_date is moved.
FIRST_VERSION_START = date(2024, 1, 1)

# Paths start from this file, so the script works from any folder and on any computer.
PROJECT_FOLDER = Path(__file__).resolve().parent.parent
BRANCHES_FILE = PROJECT_FOLDER / "clean_data" / "branches_anonymized.csv"
CUSTOMERS_FILE = PROJECT_FOLDER / "synthetic_data" / "customers.csv"

COLUMNS = ["customer_id", "customer_name", "phone_number", "home_town", "join_date"]

# One branch sits on the county border. Its customers are counted as Nairobi.
TOWN_FIXES = {"Nairobi / Machakos County": "Nairobi"}

# ---------- Names ----------
# Three groups, so that first names and surnames fit together.
# "share" is an assumption about the customer mix, not a statistic.

NAME_GROUPS = [
    {
        "share": 90,
        "first_names": """
            Agnes Alice Ann Beatrice Brenda Caroline Catherine Christine Cynthia Diana
            Dorcas Doreen Elizabeth Emily Esther Eunice Faith Florence Grace Hellen
            Irene Jackline Jane Janet Joan Joyce Judith Lilian Linda Lucy
            Lydia Margaret Mary Maureen Mercy Naomi Nancy Pauline Purity Rose
            Ruth Sarah Sharon Stella Susan Tabitha Violet Winnie
            Allan Andrew Anthony Benard Brian Charles Collins Daniel David Dennis
            Dominic Edwin Elijah Emmanuel Felix Francis Fredrick Geoffrey George Gideon
            Henry Isaac Jackson James John Joseph Joshua Josphat Kelvin Kennedy
            Kevin Lawrence Martin Michael Moses Nicholas Patrick Paul Peter Philip
            Robert Samuel Simon Stephen Thomas Victor Vincent Wycliffe
        """.split(),
        # Surnames from many communities, chosen to suit both men and women.
        "surnames": """
            Gichuki Gitau Githinji Irungu Kamau Karanja Kariuki Kimani Kinyua Macharia
            Maina Mbugua Mwangi Nderitu Njoroge Wachira Waweru
            Gitonga Kirimi Mugambi Muriuki Murithi Mutuma
            Kilonzo Kioko Makau Mulwa Musyoka Mutiso Mutua Nzioka Wambua
            Ochieng Odhiambo Oduor Ogutu Okello Okoth Omondi Onyango Opiyo Otieno Ouma Owino
            Barasa Makokha Mukhwana Shikuku Simiyu Wafula Wamalwa Wekesa
            Bett Kiptoo Kirui Koech Langat Mutai Ngetich Rotich Sang
            Makori Mokaya Momanyi Nyakundi Nyambane Ombati Omwenga
            Lemayian Parsitau Sankale
            Charo Kahindi Katana Kazungu Mwachiro Mwadime Mwakio
        """.split(),
    },
    {
        "share": 7,
        "first_names": """
            Abdi Abdullahi Ahmed Asha Bakari Fatuma Habiba Halima Hamisi Hassan
            Ibrahim Ismail Khadija Mariam Mohamed Mwanaisha Rashid Salma Yusuf Zainab
        """.split(),
        "surnames": """
            Abdalla Abdi Adan Ali Bakari Farah Hassan Hussein Issack Juma
            Mohamed Mwinyi Noor Rashid Said Salim
        """.split(),
    },
    {
        "share": 3,
        "first_names": """
            Amit Anita Deepa Hitesh Kavita Kiran Meera Neha Nikhil Priya
            Rajesh Sanjay Sunita Vikram
        """.split(),
        "surnames": "Bhatt Desai Joshi Mehta Panchal Patel Shah Sharma Singh Varma".split(),
    },
]


# ---------- Reading the branches ----------

def opening_day(text):
    """Turn '1999', '2024-10' or 'Not publicly listed' into a date, or None if unknown.

    A month counts from its first day. A year alone counts from 1 July, a middle guess.
    """
    parts = text.split("-")
    if not parts[0].isdigit():
        return None
    year = int(parts[0])
    month = int(parts[1]) if len(parts) > 1 else 7
    return date(year, month, 1)


def read_towns(earliest_date=FIRST_JOIN_DATE):
    """Return {town: number of branches} and {town: first possible join date}."""
    openings = {}
    with open(BRANCHES_FILE, encoding="utf-8-sig", newline="") as file:
        for branch in csv.DictReader(file):
            town = TOWN_FIXES.get(branch["city_town"], branch["city_town"])
            openings.setdefault(town, []).append(opening_day(branch["opening_date"]))

    branch_counts = {town: len(days) for town, days in openings.items()}

    # Nobody joins before their town had a branch. This only applies when every opening
    # date in the town is known: one unknown date could belong to an older branch.
    join_starts = {}
    for town, days in openings.items():
        town_opened = earliest_date if None in days else min(days)
        join_starts[town] = max(earliest_date, town_opened)

    return branch_counts, join_starts


# ---------- Making the customers ----------

def make_name(rng):
    """Repeated names are expected, as in real life. That is why the phone number matters."""
    group = rng.choices(NAME_GROUPS, weights=[g["share"] for g in NAME_GROUPS])[0]
    first_name = rng.choice(group["first_names"])
    # Skip a surname equal to the first name, such as "Hassan Hassan".
    surname = rng.choice([s for s in group["surnames"] if s != first_name])
    return f"{first_name} {surname}"


def make_phone_numbers(rng, count):
    """Unique numbers that cannot belong to anyone.

    After +254, a real Kenyan mobile number starts with 7 or 1, and no number starts with 0.
    The spaces stop Excel and Spark from reading the value as a number and dropping the "+".
    """
    endings = rng.sample(range(1_000_000), count)      # sample() never repeats a value
    return [f"+254 000 {ending:06d}" for ending in endings]


def move_join_date(drawn_date, old_start, new_start):
    """Stretch the old join period over the new one, for example 50% through stays 50% through."""
    share = (drawn_date - old_start) / (LAST_JOIN_DATE - old_start)
    return new_start + timedelta(days=round(share * (LAST_JOIN_DATE - new_start).days))


def make_customers():
    rng = random.Random(SEED)
    branch_counts, old_starts = read_towns(FIRST_VERSION_START)
    _, join_starts = read_towns()

    # More branches in a town means more customers from that town.
    home_towns = rng.choices(
        list(branch_counts), weights=list(branch_counts.values()), k=CUSTOMER_COUNT
    )

    people = []
    for home_town in home_towns:
        first_day = old_starts[home_town]
        days_available = (LAST_JOIN_DATE - first_day).days
        drawn_date = first_day + timedelta(days=rng.randint(0, days_available))
        people.append((drawn_date, make_name(rng), home_town))

    # IDs follow the drawn date. After the move, a lower ID usually means an earlier customer,
    # but not in towns with a late first branch. To sort by age, use join_date, never the ID.
    people.sort(key=lambda person: person[0])
    phone_numbers = make_phone_numbers(rng, CUSTOMER_COUNT)

    return [
        {
            "customer_id": f"JC-{number:05d}",
            "customer_name": name,
            "phone_number": phone,
            "home_town": home_town,
            "join_date": move_join_date(
                drawn_date, old_starts[home_town], join_starts[home_town]
            ).isoformat(),
        }
        for number, ((drawn_date, name, home_town), phone)
        in enumerate(zip(people, phone_numbers), start=1)
    ]


# ---------- Checking and saving ----------

def check_customers(customers):
    """Stop before saving if a rule is broken. Bad test data would mislead every later step."""
    branch_counts, join_starts = read_towns()

    def require(rule_holds, message):
        if not rule_holds:
            raise ValueError(message)

    require(len(customers) == CUSTOMER_COUNT, "Wrong number of customers")
    for column in ("customer_id", "phone_number"):
        require(len({c[column] for c in customers}) == CUSTOMER_COUNT, f"Repeated {column}")

    for c in customers:
        require(all(c[column].strip() for column in COLUMNS), f"Blank value: {c}")
        require(c["phone_number"].startswith("+254 000 "), f"Phone could be real: {c}")
        require(c["home_town"] in branch_counts, f"Unknown town: {c}")
        joined = date.fromisoformat(c["join_date"])
        require(join_starts[c["home_town"]] <= joined <= LAST_JOIN_DATE, f"Bad join date: {c}")


def save_customers(customers):
    CUSTOMERS_FILE.parent.mkdir(exist_ok=True)
    with open(CUSTOMERS_FILE, "w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(customers)


def main():
    customers = make_customers()
    check_customers(customers)
    save_customers(customers)

    print(f"Saved {len(customers):,} customers to {CUSTOMERS_FILE}")
    for town, count in Counter(c["home_town"] for c in customers).most_common():
        print(f"  {town:<12} {count:>6,}  {count / len(customers):.1%}")


if __name__ == "__main__":
    main()
