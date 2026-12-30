"""Send simulated live orders to Azure Event Hubs, hub live-orders.

Run from the project folder:
    python live_orders/01_send_live_orders.py --dry-run --clock 12:00 --hours 1 --speed 60
    python live_orders/01_send_live_orders.py --clock 12:00 --hours 2 --speed 60
    python live_orders/01_send_live_orders.py --clock 12:00 --hours 2 --speed 60 --rush JH-047
    python live_orders/01_send_live_orders.py --clock 12:00 --hours 2 --speed 15 --silent Glovo 13:00
    python live_orders/01_send_live_orders.py                 (real time, stop with Ctrl+C)

    --clock 12:00   pretend it is 12:00. Without it, the real time in Kenya is used.
                    The date is today, or yesterday if that time has not passed yet today.
    --hours 2       take new orders for 2 hours on the simulated clock, then finish them
    --speed 60      the clock runs 60 times faster: 1 hour passes in 1 minute.
                    Needs --clock and --hours, or orders would run ahead of the real time.
    --rush JH-047   this branch gets RUSH_TIMES its normal orders
    --silent Glovo 13:00
                    from 13:00 on the simulated clock, this app takes no new orders, as if its
                    connection had failed. Orders it took before are still finished.
                    Write a name with a space in quotes: --silent "Uber Eats" 13:00
    --dry-run       print the messages and send nothing. Needs no key.

Needs : EVENTHUB_SEND_CONNECTION in .env (the hub's Send policy)
        pip install -r requirements.txt

Every order sends two messages: a full one when it is placed, and later a short one that says
completed or cancelled. Both carry the same order number, which is also the partition key, so
they land in the same partition, in order. The channel is a label on the message, outside
the JSON.

The four JSON shapes are INVENTED. They are not the real formats of the apps or of any till.

Branches, customers, baskets, prices and demand come from data_generators/02_generate_orders.py,
with the same seed. So a branch that is busy in the history is also busy here.
"""

import argparse
import csv
import heapq
import json
import random
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from importlib import import_module
from itertools import count
from pathlib import Path

PROJECT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT / "data_generators"))
history = import_module("02_generate_orders")

# ====================== SETTINGS (all assumptions) ======================

HUB = "live-orders"
KENYA = timezone(timedelta(hours=3))         # no daylight saving, so a fixed offset is enough

RUSH_TIMES = 10                              # --rush: ten times the branch's normal orders
MAX_SPEED = 60                               # faster, and sending could not keep up

# Minutes from placed to the second message: shortest, longest.
MINUTES_TO_COMPLETE = {"POS": (5, 25), "Glovo": (25, 60), "Uber Eats": (25, 60),
                       "Bolt Food": (25, 60)}
MINUTES_TO_CANCEL = (2, 12)

PROBLEM_SHARE = 0.02                         # orders with a planted problem
PROBLEMS = ["sent twice", "unknown item", "unknown branch", "wrong total"]
UNKNOWN_ITEM, UNKNOWN_BRANCH = "JM-999", "JH-999"

# What was planted, to check silver against later. Never an input to the pipeline.
ANSWER_KEY = PROJECT / "answer_key" / "live_orders_planted.csv"

# ====================== END OF SETTINGS ======================


# ---------- The four JSON shapes ----------
# "order" is our own neutral version. Each function turns it into what that source would send.

def pos_message(order, status, when):
    message = {"receipt_no": order["number"], "status": status,
               "time": f"{when:%Y-%m-%d %H:%M:%S}"}                  # Kenyan time, no zone given
    if status == "placed":
        message |= {
            "branch": order["branch"],
            "customer_id": order["customer"],
            "order_type": order["order_type"],
            "payment_method": order["payment"],
            "items": [{"item_id": item, "size": size, "qty": quantity, "price": price,
                       "amount": price * quantity}
                      for item, size, quantity, price in order["lines"]],
            "total": order["total"],
        }
    return message


def glovo_message(order, status, when):
    message = {"order_code": order["number"], "state": status,
               "updated_at": f"{when.astimezone(timezone.utc):%Y-%m-%dT%H:%M:%SZ}"}        # UTC
    if status == "placed":
        message |= {
            "store_code": order["branch"],
            "customer_id": order["customer"],
            "handling": order["order_type"],
            "payment": order["payment"],
            "products": [{"product_code": item, "size": size, "quantity": quantity,
                          "unit_price": price, "subtotal": price * quantity}
                         for item, size, quantity, price in order["lines"]],
            "order_amount": order["total"],
        }
    return message


def uber_message(order, status, when):
    message = {"id": order["number"], "event": status,
               "event_time": when.isoformat(timespec="seconds")}                       # +03:00
    if status == "placed":
        message |= {
            "store": {"external_id": order["branch"]},
            "customer_id": order["customer"],
            "fulfillment": order["order_type"],
            "payment": order["payment"],
            "cart": [{"item_id": item, "size": size, "quantity": quantity,
                      "unit_price_cents": price * 100, "line_total_cents": price * quantity * 100}
                     for item, size, quantity, price in order["lines"]],
            "total_cents": order["total"] * 100,
        }
    return message


def bolt_message(order, status, when):
    message = {"order_ref": order["number"], "order_status": status,
               "timestamp": int(when.timestamp())}                         # seconds since 1970
    if status == "placed":
        message |= {
            "venue_id": order["branch"],
            "customer_id": order["customer"],
            "type": order["order_type"],
            "payment": order["payment"],
            "basket": [{"product": {"id": item, "size": size}, "count": quantity,
                        "price": {"unit": price, "line": price * quantity}}
                       for item, size, quantity, price in order["lines"]],
            "price": {"amount": order["total"], "currency": "KES"},
        }
    return message


SHAPES = {"POS": pos_message, "Glovo": glovo_message, "Uber Eats": uber_message,
          "Bolt Food": bolt_message}


def order_number(rng, channel, branch_id):
    """A number that will not repeat, also not in another run. The history's app numbers are
    shorter, so the two can't be mixed up. A receipt starts with its branch code, because two
    tills could otherwise print the same number."""
    if channel == "Uber Eats":
        return f"{rng.getrandbits(48):012X}"
    digits = rng.randrange(10**9, 10**10)
    return f"{branch_id.replace('-', '')}-{digits}" if channel == "POS" else str(digits)


# ---------- The chain, rebuilt exactly as the history had it ----------

class Chain:
    """Makes orders that follow the same rules as the history."""

    def __init__(self):
        # Same seed and same order of calls as in 02_generate_orders.py. So every branch keeps its
        # size, every customer their habits, and every dish its popularity.
        rng = random.Random(history.SEED)
        self.branches = history.load_branches(rng)
        customers = history.load_customers(rng, self.branches)
        self.menus, self.add_ons, self.combos, self.salad_base = history.load_menus(rng)

        self.everyone = history.CustomerPool(customers)
        towns = {branch["town"] for branch in self.branches}
        self.by_town = {town: history.CustomerPool([c for c in customers if c["town"] == town])
                        for town in towns}
        self.visitors = {town: history.CustomerPool([c for c in customers if c["town"] != town])
                         for town in towns}
        self.by_favourite = [history.CustomerPool([c for c in customers if c["favourite"] == n])
                             for n in range(len(self.branches))]

        self.occasions = history.make_occasion_pickers()
        self.people = {kind: history.Picker(shares)
                       for kind, shares in history.PEOPLE_PER_ORDER.items()}
        self.pos_payment = history.Picker(history.POS_PAYMENT)
        self.airport_payment = history.Picker(history.AIRPORT_PAYMENT)

        self.orders_per_point = self.measure_history()
        self.ordered_today = {}                      # day -> customers who already ordered

    def measure_history(self):
        """How many orders one point of demand score gave in the history, per channel."""
        days = [history.FIRST_DAY + timedelta(days=n)
                for n in range((history.LAST_DAY - history.FIRST_DAY).days + 1)]
        return {channel: total / sum(self.score(branch, day, channel)
                                     for day in days for branch in self.branches)
                for channel, total in history.CHANNEL_ORDERS.items()}

    @staticmethod
    def score(branch, day, channel):
        return history.branch_score(branch, day, channel) * history.day_score(day, channel)

    def expected_orders(self, day, slot, rush_branch=None):
        """Yield (branch number, channel, orders to expect) for the 15 minutes from slot."""
        weekend = day.weekday() >= 5 or day in history.HOLIDAYS
        for number, branch in enumerate(self.branches):
            opens, closes = branch["hours"][day.weekday()]
            for channel in history.CHANNEL_ORDERS:
                times = history.make_time_picker(branch["type"], weekend, channel != "POS",
                                                 opens, closes)
                if slot not in times.values:
                    continue
                place = times.values.index(slot)
                share = times.steps[place] - (times.steps[place - 1] if place else 0)
                expected = (self.score(branch, day, channel) * self.orders_per_point[channel]
                            * share / times.steps[-1])
                if branch["id"] == rush_branch:
                    expected *= RUSH_TIMES
                if expected:
                    yield number, channel, expected

    def pick_customer(self, rng, number, day, busy):
        """The same choice as in the history: mostly locals, and one order per person per day."""
        branch = self.branches[number]
        town = branch["town"]
        already_ordered = self.ordered_today.setdefault(day, set())
        home_share = history.HOME_SHARE.get(branch["type"], history.DEFAULT_HOME_SHARE)
        locals_limit = history.MAX_ORDERS_PER_LOCAL * self.by_town[town].joined_by(day) / busy
        if rng.random() < min(home_share, locals_limit):
            pools = [self.by_town[town], self.visitors[town], self.everyone]
            if rng.random() < history.FAVOURITE_BRANCH_SHARE:
                pools.insert(0, self.by_favourite[number])
        else:
            pools = [self.visitors[town], self.everyone]
        for pool in pools:
            customer = pool.pick(rng, day, already_ordered)
            if customer:
                already_ordered.add(customer["id"])
                return customer["id"]
        raise ValueError(f"No customer available on {day}")

    def make_order(self, rng, number, channel, when, busy):
        branch = self.branches[number]
        is_app = channel != "POS"
        is_airport = branch["type"] == "Airport"
        if is_app:
            order_type = "Takeaway" if rng.random() < history.APP_PICKUP_SHARE else "Delivery"
            payment = "Cash" if rng.random() < history.APP_CASH_SHARE else "In-app"
        else:
            dine_in = (history.LOCATION[branch["type"]]["dine_in"]
                       * (0.7 if branch["express"] else 1))
            order_type = "Dine-in" if rng.random() < dine_in else "Takeaway"
            payment = (self.airport_payment if is_airport else self.pos_payment).pick(rng)

        basket = history.make_basket(
            rng, self.menus[branch["menu"]], self.add_ons, branch["menu"], self.combos,
            self.salad_base, self.occasions[branch["type"], is_app, when.hour],
            self.people[order_type].pick(rng), is_app, is_airport)
        lines = [(item, size, quantity, price)
                 for (item, size, price), quantity in basket.items()]
        return {
            "channel": channel,
            "number": order_number(rng, channel, branch["id"]),
            "branch": branch["id"],
            "customer": self.pick_customer(rng, number, when.date(), busy),
            "order_type": order_type,
            "payment": payment,
            "lines": lines,
            "total": sum(quantity * price for _, _, quantity, price in lines),
        }


# ---------- From orders to messages ----------

def plant_problem(rng, order):
    """Break about 2% of the orders on purpose. Return the kind of problem, or None."""
    if rng.random() >= PROBLEM_SHARE:
        return None
    problem = rng.choice(PROBLEMS)
    if problem == "unknown item":
        _, *rest = order["lines"][0]
        order["lines"][0] = (UNKNOWN_ITEM, *rest)
    elif problem == "unknown branch":
        order["branch"] = UNKNOWN_BRANCH
    elif problem == "wrong total":
        order["total"] += rng.choice([-100, 50, 100, 500])
    return problem


def order_messages(rng, order, placed_at):
    """Return [(time, order, status, problem)] with everything this order will send."""
    channel = order["channel"]
    problem = plant_problem(rng, order)
    cancelled = rng.random() < history.CANCEL_RATE[channel]
    shortest, longest = MINUTES_TO_CANCEL if cancelled else MINUTES_TO_COMPLETE[channel]
    finished_at = placed_at + timedelta(seconds=rng.randint(shortest * 60, longest * 60))

    messages = [(placed_at, order, "placed", problem),
                (finished_at, order, "cancelled" if cancelled else "completed", None)]
    if problem == "sent twice":                      # the same text again, seconds later
        messages.append((placed_at + timedelta(seconds=rng.randint(5, 60)), order, "placed",
                         problem))
    return messages


def to_json(order, status, when):
    return json.dumps(SHAPES[order["channel"]](order, status, when))


def new_orders(rng, chain, slot_start, first, last, rush_branch, silent_app, silent_from):
    """The orders placed in the 15 minutes from slot_start, between first and last."""
    slot = slot_start.hour * 60 + slot_start.minute
    for number, channel, expected in chain.expected_orders(slot_start.date(), slot, rush_branch):
        # Random gaps with the right average, as when customers don't know about each other.
        minute = rng.expovariate(expected / 15)
        while minute < 15:
            when = (slot_start + timedelta(minutes=minute)).replace(microsecond=0)
            silent = channel == silent_app and when >= silent_from
            if first <= when < last and not silent:
                # 40 quarter-hours is a normal day, for the limit on orders per local.
                yield when, chain.make_order(rng, number, channel, when, max(1, expected * 40))
            minute += rng.expovariate(expected / 15)


# ---------- Sending ----------

def connect():
    """Open the connection to the hub, or stop with a message that says what to fix."""
    try:
        from azure.eventhub import EventHubProducerClient
        from dotenv import dotenv_values
    except ImportError as error:
        sys.exit(f"{error}. Run: pip install -r requirements.txt")
    connection = dotenv_values(PROJECT / ".env").get("EVENTHUB_SEND_CONNECTION") or ""
    connection = connection.strip()
    if not connection:
        sys.exit("EVENTHUB_SEND_CONNECTION is missing in .env. Copy the connection string of the "
                 f"Send policy that you made inside the hub {HUB}.")
    # A policy made inside a hub names that hub. This stops orders going to the wrong one.
    if f"EntityPath={HUB}" not in connection.split(";"):
        sys.exit(f"The connection string must end with EntityPath={HUB}. Copy it from a policy "
                 "made inside that hub, not from the namespace.")
    return EventHubProducerClient.from_connection_string(connection)


def send(producer, order, text):
    from azure.eventhub import EventData
    event = EventData(text)
    event.content_type = "application/json"
    event.properties = {"channel": order["channel"]}         # the label, outside the JSON
    producer.send_event(event, partition_key=order["number"])


def save_answer_key(order, problem):
    is_new = not ANSWER_KEY.exists()
    ANSWER_KEY.parent.mkdir(exist_ok=True)
    with open(ANSWER_KEY, "a", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        if is_new:
            writer.writerow(["channel", "order_number", "problem"])
        writer.writerow([order["channel"], order["number"], problem])


# ---------- Running the clock ----------

def start_time(clock, hours, now):
    """Turn --clock into a date and time that lies in the past, so no order is in the future."""
    if clock is None:
        return now
    hour, minute = clock
    start = now.replace(hour=hour, minute=minute, second=0)
    last_message = start + timedelta(hours=hours + 1 if hours else 0)     # the last orders finish
    if last_message > now:
        start -= timedelta(days=1)
    return start


def run(args, rng, producer):
    print("Loading branches, customers and menu ...")
    chain = Chain()
    if args.rush and args.rush not in {branch["id"] for branch in chain.branches}:
        sys.exit(f"There is no branch {args.rush}.")

    start = start_time(args.clock, args.hours, datetime.now(KENYA).replace(microsecond=0))
    last = start + timedelta(hours=args.hours) if args.hours else datetime.max.replace(tzinfo=KENYA)
    slot_start = start.replace(minute=start.minute // 15 * 15, second=0)
    silent_app, silent_from = None, None
    if args.silent:
        silent_app, (hour, minute) = args.silent
        silent_from = start.replace(hour=hour, minute=minute, second=0)

    next_hour = [slot_start + timedelta(minutes=15 * n) for n in range(4)]
    expected = sum(orders for slot in next_hour for _, _, orders in chain.expected_orders(
        slot.date(), slot.hour * 60 + slot.minute, args.rush))
    if not expected:
        sys.exit(f"No branch takes orders at {start:%H:%M}. Pick a time, such as --clock 12:00.")
    print(f"Simulated time {start:%a %d %b %Y %H:%M}, speed {args.speed:g}x, "
          f"about {expected:.0f} orders in the first hour.")
    if silent_app:
        print(f"{silent_app} takes no new orders from {silent_from:%H:%M}.")
    print("DRY RUN: nothing is sent.\n" if args.dry_run else f"Sending to {HUB}. Ctrl+C stops.\n")

    waiting, tie_breaker = [], count()               # messages to send, earliest first
    messages, orders, problems = Counter(), Counter(), Counter()
    unfinished = set()
    began = time.monotonic()
    try:
        while slot_start < last or waiting:
            if slot_start < last:
                for when, order in new_orders(rng, chain, slot_start, start, last, args.rush,
                                              silent_app, silent_from):
                    for sent_at, *message in order_messages(rng, order, when):
                        heapq.heappush(waiting, (sent_at, next(tie_breaker), *message))
            slot_start += timedelta(minutes=15)

            while waiting and waiting[0][0] < slot_start:
                when, _, order, status, problem = waiting[0]
                due = began + (when - start).total_seconds() / args.speed
                if not args.dry_run:
                    time.sleep(max(0, due - time.monotonic()))
                # The copy of an order sent twice repeats the first message, time included.
                first_copy = order["number"] not in unfinished
                if status == "placed" and first_copy:
                    order["placed_text"] = to_json(order, status, when)
                text = order["placed_text"] if status == "placed" else to_json(order, status, when)
                if producer:
                    send(producer, order, text)
                heapq.heappop(waiting)

                messages[order["channel"]] += 1
                if status != "placed":
                    unfinished.discard(order["number"])
                elif first_copy:
                    unfinished.add(order["number"])
                    orders[order["channel"]] += 1
                    if problem:
                        problems[problem] += 1
                        if producer:
                            save_answer_key(order, problem)
                note = f"   <- planted: {problem}" if problem else ""
                print(f"{when:%H:%M:%S}  {order['channel']:<9}  {status:<9}  "
                      f"{order['number']:<16}  {order['branch']}  KES {order['total']:>6,}{note}")
                if args.dry_run:
                    print(f"          {text}")

            # Quiet times, such as the night, still have to pass.
            if not args.dry_run and (slot_start < last or waiting):
                due = began + (slot_start - start).total_seconds() / args.speed
                time.sleep(max(0, due - time.monotonic()))
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        print(f"\n{'Channel':<10} {'Orders':>7} {'Messages':>9}")
        for channel in history.CHANNEL_ORDERS:
            print(f"{channel:<10} {orders[channel]:>7,} {messages[channel]:>9,}")
        print(f"{'Total':<10} {orders.total():>7,} {messages.total():>9,}")
        print("Planted problems:", ", ".join(f"{name} {problems[name]}" for name in PROBLEMS))
        if unfinished:
            print(f"{len(unfinished)} orders never got their second message, so they stay placed.")


def clock_time(text):
    moment = datetime.strptime(text, "%H:%M")
    return moment.hour, moment.minute


def positive(text):
    number = float(text)
    if number <= 0:
        raise ValueError
    return number


def main():
    parser = argparse.ArgumentParser(description="Send simulated live orders to Event Hubs.")
    parser.add_argument("--clock", type=clock_time, metavar="HH:MM", help="pretend it is this time")
    parser.add_argument("--hours", type=positive, help="simulated hours of new orders")
    parser.add_argument("--speed", type=positive, default=1, help=f"1 to {MAX_SPEED}")
    parser.add_argument("--rush", metavar="BRANCH", help="branch with a rush, such as JH-047")
    parser.add_argument("--silent", nargs=2, metavar=("APP", "HH:MM"),
                        help="app that takes no new orders from this time, such as Glovo 13:00")
    parser.add_argument("--dry-run", action="store_true", help="print only, send nothing")
    args = parser.parse_args()
    if args.speed > MAX_SPEED:
        parser.error(f"--speed can be at most {MAX_SPEED}")
    if args.speed > 1 and not (args.clock and args.hours):
        parser.error("--speed needs --clock and --hours")
    if args.dry_run and not args.hours:
        parser.error("--dry-run needs --hours")
    if args.silent:
        app, silent_time = args.silent
        if app not in history.CHANNEL_ORDERS:
            parser.error(f"--silent knows only {', '.join(history.CHANNEL_ORDERS)}")
        try:
            args.silent = app, clock_time(silent_time)
        except ValueError:
            parser.error("--silent needs a time such as 13:00 after the app")

    producer = None if args.dry_run else connect()
    try:
        run(args, random.Random(), producer)
    finally:
        if producer:
            producer.close()


if __name__ == "__main__":
    main()
