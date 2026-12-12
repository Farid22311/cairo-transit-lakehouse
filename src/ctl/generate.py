"""Synthetic-but-realistic data generator for a Cairo premium commuter-bus service
(modelled on app-based operators like SWVL / Uber Bus).

It writes the *landing zone* exactly as upstream systems would drop it,
including the mess real pipelines have to deal with:

* booking-app events as JSON Lines, with duplicate deliveries, late arrivals,
  mixed timestamp formats, null keys, impossible fares and a schema change
  half-way through the period (new `app_version` / `device_os` fields) and an
  undocumented `experiment_bucket` field appearing later;
* the trip schedule as CSV;
* driver-app stop-arrival events as CSV (used to compute punctuality);
* a full daily users extract from the CRM (CDC-free, so SCD2 is on us);
* static reference data (stops and routes).

Egypt-specific details: the work week is Sunday-Thursday, timestamps are
Africa/Cairo (with the summer-time switch on 30 Oct 2026), fares are in EGP, payment methods include cash and
mobile wallets, and the stops are real Greater Cairo areas.

Usage:
    python -m ctl.generate --start 2026-10-01 --days 60
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import random
import uuid
from collections import defaultdict
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from ctl.config import SEAT_CAPACITY, get_paths

# Egypt reinstated summer time in 2023 (+03:00 until the last Thursday of October),
# so a fixed +02:00 offset would silently be wrong for a third of the year.
CAIRO = ZoneInfo("Africa/Cairo")

# (stop_id, name, area, lat, lon)
STOPS = [
    ("S01", "Abbas El Akkad", "Nasr City", 30.0566, 31.3466),
    ("S02", "City Stars", "Nasr City", 30.0730, 31.3460),
    ("S03", "Merghany", "Heliopolis", 30.0920, 31.3240),
    ("S04", "Korba", "Heliopolis", 30.0896, 31.3226),
    ("S05", "Road 9", "Maadi", 29.9602, 31.2569),
    ("S06", "Degla Square", "Maadi", 29.9590, 31.2810),
    ("S07", "Mohandessin - Gameat El Dewal", "Mohandessin", 30.0561, 31.2001),
    ("S08", "Dokki - Mesaha", "Dokki", 30.0384, 31.2108),
    ("S09", "Tahrir", "Downtown", 30.0444, 31.2357),
    ("S10", "Ramses", "Downtown", 30.0626, 31.2466),
    ("S11", "Fifth Settlement - 90th St", "New Cairo", 30.0283, 31.4700),
    ("S12", "AUC New Cairo", "New Cairo", 30.0199, 31.4996),
    ("S13", "Rehab Gate 13", "Rehab", 30.0590, 31.4920),
    ("S14", "Madinaty Gate 1", "Madinaty", 30.1000, 31.6380),
    ("S15", "Sheikh Zayed - Arkan", "Sheikh Zayed", 30.0190, 30.9800),
    ("S16", "Hosary Square", "6th of October", 29.9738, 30.9400),
    ("S17", "Smart Village", "6th of October", 30.0716, 31.0170),
    ("S18", "Mall of Arabia", "6th of October", 30.0060, 30.9720),
    ("S19", "Shoubra - Rod El Farag", "Shoubra", 30.0830, 31.2450),
    ("S20", "Helwan Metro", "Helwan", 29.8490, 31.3340),
    ("S21", "Obour - Golf City", "Obour", 30.2100, 31.4700),
    ("S22", "New Capital - Gov District", "New Administrative Capital", 30.0200, 31.7600),
    ("S23", "Zamalek - 26 July", "Zamalek", 30.0626, 31.2195),
    ("S24", "Haram - Mariouteya", "Giza", 29.9890, 31.1590),
]

# (route_id, name, stop sequence, base fare EGP, vehicle type, base minutes)
ROUTES = [
    ("R01", "Nasr City -> Smart Village", ["S01", "S02", "S07", "S17"], 75, "bus", 70),
    ("R02", "Maadi -> Smart Village", ["S06", "S05", "S08", "S17"], 80, "bus", 75),
    ("R03", "Heliopolis -> Downtown", ["S03", "S04", "S10", "S09"], 45, "minibus", 45),
    ("R04", "New Cairo -> Downtown", ["S12", "S11", "S01", "S09"], 55, "bus", 60),
    ("R05", "Sheikh Zayed -> Mohandessin", ["S15", "S18", "S24", "S07"], 60, "bus", 60),
    ("R06", "6th of October -> Tahrir", ["S16", "S18", "S24", "S08", "S09"], 55, "coach", 70),
    ("R07", "Madinaty -> New Cairo", ["S14", "S13", "S11", "S12"], 40, "minibus", 40),
    ("R08", "Rehab -> Nasr City", ["S13", "S11", "S01", "S02"], 45, "minibus", 45),
    ("R09", "Shoubra -> Smart Village", ["S19", "S10", "S23", "S07", "S17"], 70, "bus", 75),
    ("R10", "Helwan -> Downtown", ["S20", "S05", "S06", "S09"], 35, "minibus", 55),
    ("R11", "Obour -> Heliopolis", ["S21", "S03", "S04"], 40, "minibus", 45),
    ("R12", "New Capital -> Nasr City", ["S22", "S12", "S11", "S01"], 90, "coach", 75),
    ("R13", "Zamalek -> New Cairo", ["S23", "S09", "S01", "S11", "S12"], 65, "bus", 65),
    ("R14", "Dokki -> 6th of October", ["S08", "S24", "S18", "S16"], 55, "bus", 60),
    ("R15", "Maadi -> New Cairo", ["S05", "S06", "S11", "S12"], 55, "bus", 50),
    ("R16", "Heliopolis -> New Capital", ["S04", "S03", "S11", "S22"], 85, "coach", 70),
]
DEPARTURES = ["06:30", "07:00", "07:30", "08:00", "08:30", "09:00", "16:00", "17:00", "17:30", "18:00"]
FIRST = ["Ahmed", "Mohamed", "Mahmoud", "Omar", "Youssef", "Mostafa", "Karim", "Hassan", "Ali", "Amr",
         "Nour", "Mariam", "Salma", "Farida", "Habiba", "Yasmin", "Aya", "Hana", "Rana", "Laila"]
LAST = ["Hassan", "Ibrahim", "El Sayed", "Abdelrahman", "Mostafa", "Fathy", "Ghoneim", "Shaker",
        "Saleh", "Farouk", "Mansour", "Naguib", "Khalil", "Zaki", "Tawfik", "Hegazy"]
CORPORATES = [None, None, None, "Vodafone Egypt", "CIB", "Valeo", "Orange Egypt", "Fawry", "Instabug"]
PAY = ["cash", "card", "wallet_vodafone_cash", "wallet_instapay", "corporate"]
AREAS = sorted({s[2] for s in STOPS})


def is_workday(d: date) -> bool:
    # Egypt: Friday (4) and Saturday (5) are the weekend.
    return d.weekday() not in (4, 5)


def ts(dt: datetime, rnd: random.Random) -> str:
    """Emit timestamps the way a heterogeneous fleet of app versions does."""
    r = rnd.random()
    if r < 0.85:
        return dt.isoformat(timespec="seconds")                       # 2026-10-01T07:02:11+02:00
    if r < 0.97:
        return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")  # UTC Zulu
    return dt.strftime("%Y-%m-%d %H:%M:%S")                            # naive local (legacy app)


class Generator:
    def __init__(self, start: date, days: int, n_users: int, seed: int):
        self.start, self.days, self.n_users = start, days, n_users
        self.rnd = random.Random(seed)
        self.paths = get_paths()
        self.schema_change_day = start + timedelta(days=days // 2)

    # ---------- reference + users ----------
    def build_users(self):
        rnd = self.rnd
        users = {}
        for i in range(1, self.n_users + 1):
            route = rnd.choice(ROUTES)
            area = next(s[2] for s in STOPS if s[0] == route[2][0])
            users[f"U{i:06d}"] = {
                "user_id": f"U{i:06d}",
                "full_name": f"{rnd.choice(FIRST)} {rnd.choice(LAST)}",
                "phone_hash": uuid.UUID(int=rnd.getrandbits(128)).hex[:16],
                "home_area": area,
                "tier": rnd.choices(["basic", "plus", "corporate"], [0.7, 0.2, 0.1])[0],
                "corporate_account": None,
                "signup_date": (self.start - timedelta(days=rnd.randint(0, 900))).isoformat(),
                "_route": route[0],
                "_loyalty": rnd.betavariate(2, 3),  # P(commute on a given workday)
                "_active_from": self.start + timedelta(days=rnd.randint(0, self.days - 1))
                if rnd.random() < 0.15 else self.start,
            }
            if users[f"U{i:06d}"]["tier"] == "corporate":
                users[f"U{i:06d}"]["corporate_account"] = rnd.choice([c for c in CORPORATES if c])
        for u in users.values():
            if u["_active_from"] > self.start:
                u["signup_date"] = u["_active_from"].isoformat()
        return users

    def write_reference(self):
        ref = f"{self.paths.landing}/reference"
        os.makedirs(ref, exist_ok=True)
        with open(f"{ref}/stops.csv", "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["stop_id", "stop_name", "area", "lat", "lon"])
            w.writerows(STOPS)
        with open(f"{ref}/routes.json", "w") as f:
            json.dump([{"route_id": r[0], "route_name": r[1], "stops": r[2], "base_fare_egp": r[3],
                        "vehicle_type": r[4], "base_minutes": r[5]} for r in ROUTES], f, indent=2)

    # ---------- main loop ----------
    def run(self):
        rnd = self.rnd
        self.write_reference()
        users = self.build_users()
        by_route = defaultdict(list)
        for u in users.values():
            by_route[u["_route"]].append(u)

        events_by_landing_day: dict[date, list[dict]] = defaultdict(list)
        weather_bad = {self.start + timedelta(days=d) for d in rnd.sample(range(self.days), k=max(2, self.days // 15))}

        for d_i in range(self.days):
            day = self.start + timedelta(days=d_i)
            self._mutate_users(users, day)
            self._write_users(users, day)
            trips, stop_events = [], []
            if is_workday(day):
                for route in ROUTES:
                    rid, _, seq, base_fare, vtype, base_min = route
                    cap = SEAT_CAPACITY[vtype]
                    riders = [u for u in by_route[rid] if u["_active_from"] <= day]
                    for dep in DEPARTURES:
                        hh, mm = map(int, dep.split(":"))
                        sched = datetime(day.year, day.month, day.day, hh, mm, tzinfo=CAIRO)
                        trip_id = f"T{day:%Y%m%d}{rid}{hh:02d}{mm:02d}"
                        peak = dep in ("07:30", "08:00", "17:00", "17:30")
                        trips.append({"trip_id": trip_id, "route_id": rid, "vehicle_type": vtype,
                                      "driver_id": f"D{rnd.randint(1, 120):04d}",
                                      "scheduled_departure": sched.isoformat(),
                                      "scheduled_arrival": (sched + timedelta(minutes=base_min)).isoformat(),
                                      "seat_capacity": cap})
                        # Punctuality: traffic peaks, rain, random Ring Road incidents.
                        delay = max(-3.0, rnd.gauss(4 if peak else 1.5, 4))
                        if day in weather_bad:
                            delay += rnd.uniform(8, 25)
                        if rnd.random() < 0.03:
                            delay += rnd.uniform(15, 45)
                        cancelled_trip = rnd.random() < 0.01
                        if not cancelled_trip:
                            for k, stop in enumerate(seq):
                                planned = sched + timedelta(minutes=base_min * k / (len(seq) - 1))
                                drift = delay * (0.4 + 0.6 * k / (len(seq) - 1)) + rnd.gauss(0, 1)
                                stop_events.append({"trip_id": trip_id, "stop_id": stop, "stop_sequence": k + 1,
                                                    "arrival_ts": ts(planned + timedelta(minutes=drift), rnd),
                                                    "driver_app": rnd.choice(["captain-android-3.2", "captain-android-3.4"])})
                        # Demand: each rider commutes with p=loyalty and picks a departure.
                        demand = [u for u in riders if rnd.random() < u["_loyalty"] / (len(DEPARTURES) / 2.2)]
                        rnd.shuffle(demand)
                        sold = 0  # the booking app never oversells a seat
                        for u in demand[: int(cap * min(1.0, rnd.uniform(0.45, 1.1)) / 1.07)]:
                            if sold >= cap:
                                break
                            sold += self._booking_events(u, route, trip_id, sched, peak, cancelled_trip, delay,
                                                         events_by_landing_day, max_seats=cap - sold)
            self._write_csv(f"{self.paths.landing}/trips/dt={day}/trips.csv", trips,
                            ["trip_id", "route_id", "vehicle_type", "driver_id", "scheduled_departure",
                             "scheduled_arrival", "seat_capacity"])
            self._write_csv(f"{self.paths.landing}/stop_events/dt={day}/stop_events.csv", stop_events,
                            ["trip_id", "stop_id", "stop_sequence", "arrival_ts", "driver_app"])

        end = self.start + timedelta(days=self.days - 1)
        for landing_day, evs in events_by_landing_day.items():
            if self.start <= landing_day <= end:
                self._write_events(landing_day, evs)

    # ---------- helpers ----------
    def _booking_events(self, u, route, trip_id, sched, peak, cancelled_trip, delay, sink, max_seats=2) -> int:
        rnd = self.rnd
        rid, _, seq, base_fare, *_ = route
        booking_id = f"B{uuid.UUID(int=rnd.getrandbits(128)).hex[:12]}"
        created = sched - timedelta(minutes=rnd.choice([rnd.uniform(10, 120), rnd.uniform(120, 60 * 48)]))
        pickup = rnd.randint(0, len(seq) - 2)
        dropoff = rnd.randint(pickup + 1, len(seq) - 1)
        fare = base_fare * (0.6 + 0.4 * (dropoff - pickup) / (len(seq) - 1)) * (1.15 if peak else 1.0)
        promo = rnd.choice(["FIRST50", "COMMUTE30", "SAVE20"]) if rnd.random() < 0.08 else None
        if promo:
            fare *= 0.8
        base = {"booking_id": booking_id, "user_id": u["user_id"], "trip_id": trip_id, "route_id": rid,
                "pickup_stop_id": seq[pickup], "dropoff_stop_id": seq[dropoff]}

        def emit(etype, when, **extra):
            ev = {"event_id": str(uuid.UUID(int=rnd.getrandbits(128))), "event_type": etype,
                  "event_ts": ts(when, rnd), **base, **extra}
            if when.date() >= self.schema_change_day:  # schema drift: new app release
                ev["app_version"] = rnd.choice(["5.0.1", "5.0.2", "5.1.0"])
                ev["device_os"] = rnd.choice(["android", "android", "ios"])
            if when.date() >= self.start + timedelta(days=int(self.days * 0.75)) and rnd.random() < 0.3:
                ev["experiment_bucket"] = rnd.choice(["pricing_a", "pricing_b"])  # undocumented field
            # --- injected data-quality problems ---
            if rnd.random() < 0.004:
                ev["user_id"] = None
            landing = when.date()
            if rnd.random() < 0.02:
                landing += timedelta(days=1)       # late-arriving event
            sink[landing].append(ev)
            if rnd.random() < 0.015:
                sink[landing].append(dict(ev))     # at-least-once delivery duplicate

        seats = 1 if rnd.random() < 0.93 or max_seats < 2 else 2
        fare_out = round(fare * seats, 2)
        if rnd.random() < 0.002:
            fare_out = -fare_out                    # bad upstream data
        emit("booking_created", created, seats=seats, fare_egp=fare_out,
             payment_method="corporate" if u["tier"] == "corporate" else rnd.choices(PAY[:4], [0.45, 0.2, 0.25, 0.1])[0],
             promo_code=promo)
        if cancelled_trip:
            emit("booking_cancelled", sched - timedelta(minutes=rnd.uniform(5, 40)), cancel_reason="trip_cancelled_by_operator")
            return seats
        if rnd.random() < 0.07:
            emit("booking_cancelled", created + (sched - created) * rnd.random(),
                 cancel_reason=rnd.choice(["changed_plans", "found_alternative", "price", "late_bus"]))
            return seats
        if rnd.random() < 0.04:
            emit("no_show", sched + timedelta(minutes=5))
            return seats
        arrive = sched + timedelta(minutes=route[5] + delay)
        emit("trip_completed", arrive)
        if rnd.random() < 0.35:
            score = max(1, min(5, round(rnd.gauss(4.6 - max(0, delay) / 12, 0.8))))
            emit("rating_submitted", arrive + timedelta(minutes=rnd.uniform(1, 240)), rating=score)
        return seats

    def _mutate_users(self, users, day):
        rnd = self.rnd
        for u in rnd.sample(list(users.values()), k=max(1, len(users) // 400)):
            if rnd.random() < 0.5:
                u["home_area"] = rnd.choice(AREAS)
            else:
                u["tier"] = rnd.choice(["basic", "plus", "corporate"])
                u["corporate_account"] = rnd.choice([c for c in CORPORATES if c]) if u["tier"] == "corporate" else None
            u["_updated"] = day

    def _write_users(self, users, day):
        rows = []
        for u in users.values():
            if u["_active_from"] > day:
                continue
            row = {k: v for k, v in u.items() if not k.startswith("_")}
            upd = u.get("_updated", date.fromisoformat(u["signup_date"]))
            row["updated_at"] = datetime.combine(upd, time(3, 0), CAIRO).isoformat()
            rows.append(row)
        self._write_csv(f"{self.paths.landing}/users/dt={day}/users_full_extract.csv", rows,
                        ["user_id", "full_name", "phone_hash", "home_area", "tier", "corporate_account",
                         "signup_date", "updated_at"])

    def _write_events(self, day, evs):
        out = f"{self.paths.landing}/booking_events/dt={day}"
        os.makedirs(out, exist_ok=True)
        self.rnd.shuffle(evs)
        # Upstream drops micro-batches: several files per day.
        n = 4
        for i in range(n):
            with open(f"{out}/events_{i:02d}.jsonl", "w") as f:
                for ev in evs[i::n]:
                    f.write(json.dumps(ev, ensure_ascii=False) + "\n")

    @staticmethod
    def _write_csv(path, rows, cols):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=cols)
            w.writeheader()
            w.writerows(rows)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--start", default="2026-10-01")
    p.add_argument("--days", type=int, default=60)
    p.add_argument("--users", type=int, default=12000)
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()
    Generator(date.fromisoformat(a.start), a.days, a.users, a.seed).run()
    print(f"landing zone written to {get_paths().landing}")


if __name__ == "__main__":
    main()
