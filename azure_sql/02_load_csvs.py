"""Load the six batch CSV files into Azure SQL, schema restaurant.

Run from the project folder:
    python azure_sql/02_load_csvs.py

Safe to run again. For each table:
    empty            -> load it
    complete         -> skip it
    partly loaded    -> clear it and load it again
    more rows than
    the CSV          -> stop and change nothing

After a CSV has changed, name the tables to clear and load again:
    python azure_sql/02_load_csvs.py --reload branches menu_items reviews
    python azure_sql/02_load_csvs.py --reload          (all six tables)

branches, menu_items and reviews are loaded from anonymized files.

commission_rates is filled by 01_create_tables.sql and is not touched here.
last_updated is not in the CSVs, so the database fills it in.
"""

import argparse
import csv
import sys
import time
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import mssql_python
from dotenv import dotenv_values

PROJECT = Path(__file__).resolve().parent.parent
SCHEMA = "restaurant"
WAKE_UP_MINUTES = 5


# ---------- How each CSV column becomes a database value ----------

def text(value):
    return value


def text_or_null(value):
    return value or None


def true_false(value):
    return {"true": True, "false": False}[value.lower()]


# table: (CSV file, {column: converter}), in the CSV's column order
TABLES = {
    "branches": ("clean_data/branches_anonymized.csv", {
        "restaurant_id": text,
        "branch_name": text,
        "city_town": text,
        "area": text,
        "location_type": text,
        "venue_type": text,
        "opening_date": text_or_null,       # stays text: "1999", "Not publicly listed"
    }),
    "menu_items": ("clean_data/menu_items_anonymized.csv", {
        "item_id": text,
        "item_name": text,
        "category": text,
        "is_combo": true_false,
    }),
    "customers": ("synthetic_data/customers.csv", {
        "customer_id": text,
        "customer_name": text,
        "phone_number": text_or_null,
        "home_town": text_or_null,
        "join_date": date.fromisoformat,
    }),
    "historical_orders": ("synthetic_data/historical_orders.csv", {
        "order_id": text,
        "channel": text,
        "channel_order_id": text_or_null,   # empty for POS
        "restaurant_id": text,
        "customer_id": text,
        "order_timestamp": datetime.fromisoformat,
        "order_type": text,
        "payment_method": text,
        "order_status": text,
        "total_amount": Decimal,
    }),
    "historical_order_items": ("synthetic_data/historical_order_items.csv", {
        "order_id": text,
        "line_number": int,
        "item_id": text,
        "size": text_or_null,
        "quantity": int,
        "unit_price": Decimal,
        "line_total": Decimal,
    }),
    "reviews": ("synthetic_data/reviews_anonymized.csv", {
        "review_id": text,
        "order_id": text,
        "rating": int,
        "review_text": text,
        "review_timestamp": datetime.fromisoformat,
    }),
}


# ---------- Connecting ----------

def connection_string():
    env_file = PROJECT / ".env"
    if not env_file.exists():
        sys.exit("No .env file found. Copy .env.example to .env and fill in the user and password.")

    env = dotenv_values(env_file, interpolate=False)
    names = ["SQL_SERVER", "SQL_DATABASE", "SQL_USER", "SQL_PASSWORD"]
    missing = [name for name in names if not env.get(name)]
    if missing:
        sys.exit(f"Fill in {', '.join(missing)} in the .env file.")

    # Braces protect special characters such as ; in the password
    server, database, user, password = ("{" + env[name].replace("}", "}}") + "}" for name in names)
    return (f"Server={server};Database={database};UID={user};PWD={password};"
            "Encrypt=yes;TrustServerCertificate=no;")


def connect():
    """Connect, waiting for the serverless database to wake up if it is paused."""
    conn_str = connection_string()
    deadline = time.monotonic() + WAKE_UP_MINUTES * 60
    while True:
        try:
            return mssql_python.connect(conn_str, autocommit=True)
        except mssql_python.Error as error:
            message = str(error)
            if "Login failed" in message:
                sys.exit("Login failed. Check SQL_USER and SQL_PASSWORD in the .env file.")
            if "is not allowed to access the server" in message:
                sys.exit(f"{message}\n\nThe server's firewall is blocking this PC. In Azure, open the "
                         "database, choose 'Set server firewall', then 'Add your client IPv4 address' and Save.")
            if time.monotonic() > deadline:
                sys.exit(f"Could not connect after {WAKE_UP_MINUTES} minutes. Last error:\n{message}")
            print(f"  Not connected yet, trying again in 15 seconds. The database may be waking up.\n    {message}")
            time.sleep(15)


def one_row(cursor, sql):
    cursor.execute(sql)
    return cursor.fetchone()


# ---------- Loading ----------

def csv_rows(table):
    """Yield each CSV row as a tuple of converted values."""
    file_name, columns = TABLES[table]
    with open(PROJECT / file_name, encoding="utf-8-sig", newline="") as file:
        reader = csv.reader(file)
        header = next(reader)
        if header != list(columns):
            raise ValueError(f"{file_name}: expected columns {list(columns)}, found {header}")
        converters = list(columns.values())
        for row in reader:
            yield tuple(convert(value) for convert, value in zip(converters, row, strict=True))


def with_progress(rows, total):
    for number, row in enumerate(rows, start=1):
        yield row
        if number % 250_000 == 0:
            print(f"    {number:>9,} of {total:,} rows sent")


def count_csv_rows(table):
    with open(PROJECT / TABLES[table][0], encoding="utf-8-sig", newline="") as file:
        return sum(1 for _ in csv.reader(file)) - 1


def load(cursor, table, expected, reload):
    full_name = f"{SCHEMA}.{table}"
    existing = one_row(cursor, f"SELECT COUNT_BIG(*) FROM {full_name}")[0]

    if existing == expected and not reload:
        print(f"  {table}: already complete, skipped")
        return
    if existing > expected and not reload:
        sys.exit(f"{full_name} has {existing:,} rows but the CSV has {expected:,}. Nothing was changed "
                 f"in it. Look at the table first; --reload {table} clears it and loads it again.")
    if existing:
        print(f"  {table}: clearing {existing:,} old rows")
        cursor.execute(f"TRUNCATE TABLE {full_name}")

    print(f"  {table}: loading {expected:,} rows")
    start = time.monotonic()
    cursor.bulkcopy(
        full_name,
        with_progress(csv_rows(table), expected),
        batch_size=50_000,
        timeout=3600,
        column_mappings=list(TABLES[table][1]),   # last_updated is left out, so its default fills it
        check_constraints=True,
        table_lock=True,
    )
    print(f"  {table}: done in {time.monotonic() - start:.0f} seconds")


# ---------- Checking ----------

def check(cursor, expected_rows):
    """Compare the database with the CSV files. Return True if everything matches."""
    results = []

    def compare(name, found, expected):
        results.append(found == expected)
        print(f"  {'OK  ' if found == expected else 'FAIL'} {name}: {found:,}"
              + ("" if found == expected else f" (expected {expected:,})"))

    for table, expected in expected_rows.items():
        compare(f"{table} rows", one_row(cursor, f"SELECT COUNT_BIG(*) FROM {SCHEMA}.{table}")[0], expected)

    # Revenue per status, added up from the CSV and from the database
    status, amount = (list(TABLES["historical_orders"][1]).index(c) for c in ("order_status", "total_amount"))
    csv_revenue = {}
    for row in csv_rows("historical_orders"):
        csv_revenue[row[status]] = csv_revenue.get(row[status], 0) + row[amount]
    cursor.execute(f"SELECT order_status, SUM(total_amount) FROM {SCHEMA}.historical_orders GROUP BY order_status")
    db_revenue = {row[0]: row[1] for row in cursor.fetchall()}
    for name in sorted(csv_revenue.keys() | db_revenue.keys()):
        compare(f"{name} orders, KES", db_revenue.get(name, 0), csv_revenue.get(name, 0))

    compare("orders whose lines don't add up to the total", one_row(cursor, f"""
        SELECT COUNT_BIG(*)
        FROM {SCHEMA}.historical_orders o
        LEFT JOIN (SELECT order_id, SUM(line_total) AS lines_total
                   FROM {SCHEMA}.historical_order_items GROUP BY order_id) i ON i.order_id = o.order_id
        WHERE i.lines_total IS NULL OR i.lines_total <> o.total_amount""")[0], 0)

    links = [
        ("historical_order_items", "order_id", "historical_orders"),
        ("historical_order_items", "item_id", "menu_items"),
        ("historical_orders", "restaurant_id", "branches"),
        ("historical_orders", "customer_id", "customers"),
        ("reviews", "order_id", "historical_orders"),
    ]
    for child, key, parent in links:
        compare(f"{child} rows with an unknown {key}", one_row(cursor, f"""
            SELECT COUNT_BIG(*) FROM {SCHEMA}.{child} c
            WHERE NOT EXISTS (SELECT 1 FROM {SCHEMA}.{parent} p WHERE p.{key} = c.{key})""")[0], 0)

    return all(results)


def main():
    parser = argparse.ArgumentParser(description="Load the batch CSV files into Azure SQL.")
    parser.add_argument("--reload", nargs="*", choices=list(TABLES), metavar="TABLE",
                        help="clear these tables and load them again; without names, all six")
    args = parser.parse_args()
    if args.reload is None:
        reload = set()
    else:
        reload = set(args.reload) or set(TABLES)

    print("1. Reading the CSV files")
    expected_rows = {table: count_csv_rows(table) for table in TABLES}

    print("2. Connecting to Azure SQL")
    connection = connect()
    cursor = connection.cursor()

    print("3. Loading")
    for table, expected in expected_rows.items():
        try:
            load(cursor, table, expected, table in reload)
        except Exception as error:
            sys.exit(f"\n{table} stopped before it finished:\n{error}\n\n"
                     "Run the script again: finished tables are skipped and this one starts over.")

    print("4. Checking the database against the CSV files")
    everything_ok = check(cursor, expected_rows)
    connection.close()

    if not everything_ok:
        sys.exit("\nSome checks failed. Look at the FAIL lines above.")
    print("\nAll checks passed. The batch data is in Azure SQL.")


if __name__ == "__main__":
    main()
