#!/usr/bin/env python3
"""Seed script for Assignment 1: Transactions Pipeline & Data Quality.

Generates messy LLM generation logs + app events for the Parnuan
data-analyst-engineer take-home. Deterministic via seeded RNG, stdlib only.

Usage:
    uv run python seed_data.py --out ./data
"""
from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

SEED = 20260408
N_USERS = 200
N_GENERATIONS = 3000
N_EVENTS = 15000
N_DAYS = 60
START = datetime(2026, 2, 1, tzinfo=timezone.utc)

THAI_ITEMS = [
    "ข้าวมันไก่", "ข้าวผัด", "ก๋วยเตี๋ยว", "ส้มตำ", "น้ำเปล่า", "กาแฟ",
    "ชานมไข่มุก", "ข้าวเหนียวหมูปิ้ง", "ผัดไทย", "ข้าวกะเพรา", "แกงเขียวหวาน",
    "ขนมปัง", "นมสด", "ไข่ไก่", "ผลไม้", "เสื้อยืด", "กางเกง", "รองเท้า",
    "ค่าแท็กซี่", "ค่า BTS", "ค่าน้ำมัน", "ค่าไฟ", "ค่าน้ำ", " กาแฟ ",
]
ENG_ITEMS = [
    "coffee", "lunch", "groceries", "uber", "netflix", "gym",
    "book", "t-shirt", "sneakers", "bubble tea",
]
GREETINGS = [
    "สวัสดีครับ", "ขอบคุณครับ", "hello", "thanks",
    "วันนี้อากาศดี", "how are you", "ทดสอบ",
]
MODELS = [("gpt-4o-mini", 0.70), ("gpt-4o", 0.20), ("claude-haiku", 0.10)]
EVENT_NAMES = [
    "app_open", "onboarding_start", "onboarding_complete", "home_view",
    "message_sent", "transaction_confirmed", "transaction_edited", "transaction_deleted",
]
PLATFORMS = [("ios", 0.55), ("android", 0.45)]


def weighted_choice(rng: random.Random, choices):
    items, weights = zip(*choices)
    return rng.choices(items, weights=weights, k=1)[0]


def make_message(rng: random.Random):
    """Return (text, transactions_list). Empty list for non-transaction messages."""
    if rng.random() < 0.15:
        return rng.choice(GREETINGS), []
    n = 1 if rng.random() < 0.7 else rng.randint(2, 4)
    txns, parts = [], []
    for _ in range(n):
        item = rng.choice(THAI_ITEMS) if rng.random() < 0.8 else rng.choice(ENG_ITEMS)
        amount = rng.choice([20, 35, 50, 75, 100, 150, 250, 500, 1200])
        txns.append({"amount": amount, "detail": item})
        parts.append(f"{item.strip()} {amount}")
    return " ".join(parts), txns


def corrupt_json(s: str, rng: random.Random) -> str:
    """Return a malformed version of a JSON string — multiple failure modes."""
    strategies = [
        lambda x: x[:-1],                          # truncated
        lambda x: x.replace(":", ";", 1),          # bad separator
        lambda x: x + "{{",                        # trailing garbage
        lambda x: x.replace('"', "'", 2),          # wrong quotes
        lambda x: x[: max(1, len(x) // 2)] + "…",  # hard truncation
    ]
    return rng.choice(strategies)(s)


def generate_generations(rng: random.Random, users: list[str]) -> list[dict]:
    rows: list[dict] = []
    for i in range(N_GENERATIONS):
        gen_id = f"gen_{i + 1:05d}"
        day_offset = rng.randint(0, N_DAYS - 1)
        second_offset = rng.randint(0, 86_400)
        ts_utc = START + timedelta(days=day_offset, seconds=second_offset)

        # ~50% stored as UTC ISO, ~50% as naive Bangkok local (no tz marker).
        # Candidates must decide how to reconcile.
        if rng.random() < 0.5:
            ts_str = ts_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
        else:
            local = ts_utc + timedelta(hours=7)
            ts_str = local.strftime("%Y-%m-%d %H:%M:%S")

        user_id = rng.choice(users)
        if rng.random() < 0.01:
            user_id = ""

        text, txns = make_message(rng)

        # Occasionally inject a negative or absurd amount into a real txn.
        if txns and rng.random() < 0.015:
            txns[0]["amount"] = rng.choice([-50, -100, 9_999_999])

        input_obj = {"messages": [{"role": "user", "content": text}]}
        output_obj = {"transactions": txns}
        input_str = json.dumps(input_obj, ensure_ascii=False)
        output_str = json.dumps(output_obj, ensure_ascii=False)

        # ~3% malformed JSON (split between input and output corruption).
        if rng.random() < 0.03:
            if rng.random() < 0.5:
                input_str = corrupt_json(input_str, rng)
            else:
                output_str = corrupt_json(output_str, rng)

        model = weighted_choice(rng, MODELS)
        input_tokens = rng.randint(20, 200)
        output_tokens = rng.randint(5, 120)
        status = "success" if rng.random() < 0.97 else "error"
        error = "" if status == "success" else rng.choice(
            ["timeout", "rate_limit", "invalid_response"]
        )

        rows.append({
            "id": gen_id,
            "timestamp": ts_str,
            "name": "ner_extraction" if txns else "chat_completion",
            "user_id": user_id,
            "input": input_str,
            "output": output_str,
            "latency": round(rng.uniform(0.3, 3.5), 2),
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "total_tokens": input_tokens + output_tokens,
            "status": status,
            "model": model,
            "error": error,
        })

    # Inject ~30 duplicate IDs with slightly different latency (real duplication pattern).
    for original in rng.sample(rows, 30):
        dup = dict(original)
        dup["latency"] = round(float(dup["latency"]) + rng.uniform(0.01, 0.15), 2)
        rows.append(dup)

    rng.shuffle(rows)
    return rows


def generate_events(rng: random.Random, users: list[str]) -> list[dict]:
    rows: list[dict] = []
    for i in range(N_EVENTS):
        day_offset = rng.randint(0, N_DAYS - 1)
        ts = START + timedelta(days=day_offset, seconds=rng.randint(0, 86_400))
        rows.append({
            "event_id": f"e_{i + 1:06d}",
            "user_id": rng.choice(users),
            "event_name": rng.choice(EVENT_NAMES),
            "timestamp": ts.strftime("%Y-%m-%d %H:%M:%S"),
            "platform": weighted_choice(rng, PLATFORMS),
            "session_id": f"s_{rng.randint(1, 5000):05d}",
            "ab_variant": rng.choice(["control", "treatment"]),
        })
    return rows


def write_csv(path: Path, rows: list[dict]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default="./data", type=Path)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    rng = random.Random(SEED)
    users = [f"user_{i:03d}" for i in range(1, N_USERS + 1)]

    gen_rows = generate_generations(rng, users)
    ev_rows = generate_events(rng, users)

    gen_path = args.out / "generations.csv"
    ev_path = args.out / "events.csv"
    write_csv(gen_path, gen_rows)
    write_csv(ev_path, ev_rows)

    print(f"Wrote {len(gen_rows)} generations → {gen_path}")
    print(f"Wrote {len(ev_rows)} events       → {ev_path}")


if __name__ == "__main__":
    main()
