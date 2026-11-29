"""Synthetic data generator for the FoodTrail platform (stdlib only).

Produces three deliberately messy sources, mimicking notes "scattered across
several places", plus ground truth so tests can assert exact outcomes:

  data/raw/reviews_stream.jsonl   app events (Beam path): bad rows, duplicates,
                                  schema drift, late arrivals, fake PII
  data/raw/reviews_sheet.csv      spreadsheet export (batch path): mixed date and
                                  rating formats, mojibake, near-duplicates, BOM
  data/raw/recipes.jsonl          recipe docs (Spark path): ingredient schema
                                  variants, near-duplicate clusters, personal tweaks
  data/raw/preferences.json       one synthetic preference profile

  data/ground_truth/defects.jsonl         every injected defect, with id and line/row
  data/ground_truth/defect_ledger.json    counts + the numbers a correct pipeline must hit
  data/ground_truth/golden_reviews.jsonl  labeled sample for evaluation
  data/ground_truth/sheet_rows.jsonl      true values behind each messy sheet row

All data is synthetic. Same --seed gives byte-identical output.

Usage:
  python -m generator.generate --out data --seed 42
  python -m generator.generate --out data --stream-reviews 100000 --recipes 200000
"""
from __future__ import annotations

import argparse
import csv
import json
import random
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import vocab as V

AS_OF = datetime(2026, 7, 1, tzinfo=timezone.utc)

# (defect, probability). One roll per row, so defects are mutually exclusive.
STREAM_DEFECTS = [
    ("malformed_json", 0.015),
    ("missing_required", 0.015),
    ("rating_out_of_range", 0.010),
    ("empty_text", 0.010),
    ("future_timestamp", 0.005),
    ("schema_drift_v2", 0.030),   # valid after normalization
    ("pii_in_text", 0.030),       # valid, but must be scrubbed
    ("late_arrival", 0.040),      # valid, arrives at the end of the file
]
DLQ_DEFECTS = {"malformed_json", "missing_required", "rating_out_of_range", "empty_text", "future_timestamp"}
DUPLICATE_RATE = 0.02


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


# --------------------------------------------------------------------------- reviews

def make_places(rng: random.Random) -> dict[str, list[str]]:
    pool = {}
    for city, _country, _cur in V.CITIES:
        names: set[str] = set()
        while len(names) < 6:
            names.add(f"{rng.choice(V.PLACE_PREFIX)} {rng.choice(V.PLACE_SUFFIX)}")
        pool[city] = sorted(names)
    return pool


def review_text(rng, sentiment, dish, place, city) -> str:
    adj = rng.choice(V.ADJ[sentiment])
    opener = rng.choice(V.OPENERS).format(
        dish=dish, place=place, city=city, adj=adj, Adj=adj[0].upper() + adj[1:])
    return f"{opener} {rng.choice(V.DETAIL[sentiment])}"


def make_reviews(rng, n, prefix, start, end, places) -> list[dict]:
    span = (end - start).total_seconds()
    items = []
    for _ in range(n):
        city, country, cur = rng.choice(V.CITIES)
        place = rng.choice(places[city])
        dish = rng.choice(V.DISHES[country])
        sentiment = rng.choices(["positive", "neutral", "negative"], weights=[55, 25, 20])[0]
        rating = {"positive": rng.choice([4, 4.5, 5, 5]),
                  "neutral": rng.choice([3, 3, 3.5]),
                  "negative": rng.choice([1, 1.5, 2, 2.5])}[sentiment]
        lo, hi = V.PRICE_RANGE[cur]
        items.append({
            "event_time": start + timedelta(seconds=rng.random() * span),
            "place": place, "city": city, "country": country, "dish": dish,
            "rating": rating, "text": review_text(rng, sentiment, dish, place, city),
            "price_local": round(rng.uniform(lo, hi), 2), "currency": cur,
            "tags": rng.sample(V.TAGS, rng.randint(1, 3)),
            "_sentiment": sentiment, "_cuisine": V.COUNTRY_CUISINE[country],
        })
    items.sort(key=lambda r: r["event_time"])
    for i, r in enumerate(items, 1):
        r["review_id"] = f"{prefix}-{i:07d}"
    return items


def fake_pii(rng) -> str:
    kind = rng.choice(["email", "phone"])
    if kind == "email":
        return f" Message me at traveler{rng.randint(10, 999)}@example.com for the address."
    return f" Call me on +1-555-01{rng.randint(10, 99)} if you go."


def build_stream(rng, reviews):
    """Return (list of entries, expected-numbers dict). Entry = {line, id, defect}."""
    main, late = [], []
    for r in reviews:
        p = {"schema_version": 1, "review_id": r["review_id"], "event_time": iso(r["event_time"]),
             "place": r["place"], "city": r["city"], "country": r["country"], "dish": r["dish"],
             "rating": r["rating"], "text": r["text"], "price_local": r["price_local"],
             "currency": r["currency"], "tags": r["tags"], "source": "app"}
        roll, cum, defect = rng.random(), 0.0, None
        for name, prob in STREAM_DEFECTS:
            cum += prob
            if roll < cum:
                defect = name
                break

        if defect == "malformed_json":
            full = json.dumps(p, ensure_ascii=False)
            line = full[: rng.randint(20, len(full) - 5)]
        elif defect == "missing_required":
            p.pop(rng.choice(["review_id", "text", "event_time"]))
            line = json.dumps(p, ensure_ascii=False)
        elif defect == "rating_out_of_range":
            p["rating"] = rng.choice([0, 6, 7, 11, -1, "five"])
            line = json.dumps(p, ensure_ascii=False)
        elif defect == "empty_text":
            p["text"] = rng.choice(["", "   "])
            line = json.dumps(p, ensure_ascii=False)
        elif defect == "future_timestamp":
            p["event_time"] = iso(AS_OF + timedelta(days=rng.randint(30, 400)))
            line = json.dumps(p, ensure_ascii=False)
        elif defect == "schema_drift_v2":
            p["schema_version"] = 2
            p["restaurant"] = p.pop("place")
            p["stars"] = p.pop("rating")
            p["ts"] = int(r["event_time"].timestamp())
            p.pop("event_time")
            line = json.dumps(p, ensure_ascii=False)
        elif defect == "pii_in_text":
            p["text"] += fake_pii(rng)
            line = json.dumps(p, ensure_ascii=False)
        else:  # clean or late_arrival
            line = json.dumps(p, ensure_ascii=False)

        entry = {"line": line, "id": r["review_id"], "defect": defect}
        if defect == "late_arrival":
            late.append(entry)
            continue
        main.append(entry)
        if defect is None and rng.random() < DUPLICATE_RATE:
            main.append({"line": line, "id": r["review_id"], "defect": "duplicate_exact"})
    return main + late


def write_stream(path: Path, entries, defects: list) -> dict:
    with path.open("w", encoding="utf-8", newline="\n") as f:
        for lineno, e in enumerate(entries, 1):
            f.write(e["line"] + "\n")
            if e["defect"]:
                defects.append({"source": "stream", "defect": e["defect"], "id": e["id"], "line": lineno})
    counts = Counter(e["defect"] for e in entries if e["defect"])
    n_reviews = len({e["id"] for e in entries})
    dlq = sum(counts[d] for d in DLQ_DEFECTS)
    return {"total_lines": len(entries), "reviews": n_reviews, "defect_counts": dict(counts),
            "expected": {"dlq_rows": dlq, "duplicates_removed": counts["duplicate_exact"],
                         "valid_unique_reviews": n_reviews - dlq,
                         "pii_rows_to_scrub": counts["pii_in_text"],
                         "schema_v2_rows_to_normalize": counts["schema_drift_v2"]}}


# --------------------------------------------------------------------------- sheet

DATE_FORMATS = {"iso": "%Y-%m-%d", "us_slash": "%m/%d/%Y", "dmy_short": "%d %b %Y", "long": "%B %d, %Y"}
CURRENCY_SYMBOL = {"EUR": "€", "CAD": "$", "JPY": "¥"}


def fmt_rating(rng, rating):
    style = rng.choice(["plain", "out_of_5", "stars", "out_of_10"])
    if style == "plain":
        return style, f"{rating:g}"
    if style == "out_of_5":
        return style, f"{rating:g}/5"
    if style == "stars":
        return style, "★" * int(rating) + ("½" if rating % 1 else "")
    return style, f"{rating * 2:g}/10"


def build_sheet(rng, reviews, defects):
    header = ["Place", "City", "Date", "Rating", "Dish", "Notes", "Spent"]
    rows, truth = [], []
    fmt_counts = Counter()
    rating_counts = Counter()
    defect_counts = Counter()

    def emit(r, defect_tag=None, dup=False):
        date_key = rng.choice(list(DATE_FORMATS))
        fmt_counts[date_key] += 1
        rstyle, rtext = fmt_rating(rng, r["rating"])
        rating_counts[rstyle] += 1
        missing = (not dup) and rng.random() < 0.02
        if missing:
            rtext = ""
        place, city, dish, notes = r["place"], r["city"], r["dish"], r["text"]
        if rng.random() < 0.08:
            place = f"  {place} "
        roll = rng.random()
        if roll < 0.04:
            city = city.upper()
        elif roll < 0.08:
            city = city.lower()
        moji = False
        if (not dup) and rng.random() < 0.40 and any(ord(c) > 127 for c in notes):
            notes = notes.encode("utf-8").decode("latin-1")
            moji = True
        spent = ""
        if rng.random() > 0.10:
            spent = f"{r['price_local']:,.2f} {r['currency']}" if rng.random() < 0.6 else f"{r['currency']} {r['price_local']:,.0f}"
        if dup:
            notes += " "
        rows.append([place, city, r["event_time"].strftime(DATE_FORMATS[date_key]), rtext, dish, notes, spent])
        rownum = len(rows)
        truth.append({"row": rownum, "review_id": r["review_id"], "true_date": r["event_time"].strftime("%Y-%m-%d"),
                      "true_rating": r["rating"], "true_place": r["place"], "true_city": r["city"],
                      "true_notes": r["text"]})
        for tag, hit in (("missing_rating", missing), ("mojibake", moji), ("near_duplicate", dup)):
            if hit:
                defect_counts[tag] += 1
                defects.append({"source": "sheet", "defect": tag, "id": r["review_id"], "row": rownum})

    for r in reviews:
        emit(r)
        if rng.random() < 0.02:
            emit(r, dup=True)
    return header, rows, truth, {
        "rows": len(rows), "reviews": len(reviews), "defect_counts": dict(defect_counts),
        "date_format_counts": dict(fmt_counts), "rating_format_counts": dict(rating_counts),
        "csv_has_bom": True,
        "expected": {"unique_reviews_after_dedupe": len(reviews),
                     "rows_with_missing_rating": defect_counts["missing_rating"]},
    }


# --------------------------------------------------------------------------- recipes

def round_qty(q, unit):
    if unit in ("g", "ml"):
        return max(5, int(round(q / 5) * 5))
    if unit in ("piece", "pinch"):          # countable: whole numbers only
        return max(1, int(round(q)))
    return max(0.25, round(q * 4) / 4)


def fmt_qty(q):
    fractions = {0.25: "1/4", 0.5: "1/2", 0.75: "3/4"}
    whole, frac = int(q), round(q - int(q), 2)
    if frac == 0:
        return str(whole)
    if frac not in fractions:
        return f"{q:g}"
    return fractions[frac] if whole == 0 else f"{whole} {fractions[frac]}"


def fmt_ingredient(rng, qty, unit, name):
    q = fmt_qty(qty)
    u = rng.choice(V.UNIT_STYLES[unit])
    if u.startswith("a "):                   # "a pinch of salt": no numeric quantity
        return f"{u} {name}"
    style = rng.randint(0, 2)
    if style == 0 or not u:
        return " ".join(x for x in (q, u, name) if x)
    if style == 1:
        return f"{name}, {q} {u}".strip()
    return f"{q}{u} {name}" if unit in ("g", "ml") else f"{q} {u} {name}"


def make_recipe(rng, idx):
    base = rng.choice(V.BASE_RECIPES)
    servings = rng.choice([1, 2, 3, 4, 6])
    factor = servings / base["servings"]
    ingredients = [(round_qty(q * factor * rng.choice([0.75, 1, 1, 1, 1.25]), u), u, n)
                   for q, u, n in base["ingredients"]]
    if rng.random() < 0.5:
        q, u, n = rng.choice(V.EXTRAS)
        ingredients.append((q, u, n))
    tweaks = rng.sample(V.TWEAKS, rng.randint(0, 2))
    return {
        "recipe_id": f"rc-{idx:07d}",
        "title": base["title"] + rng.choice(V.TITLE_SUFFIX),
        "cuisine": base["cuisine"],
        "source": rng.choice(V.SOURCES),
        "servings": servings,
        "_ingredients": ingredients,
        "steps": list(base["steps"]),
        "personal_notes": ("Personal tweaks: " + "; ".join(tweaks) + ".") if tweaks else "",
        "tags": rng.sample(["weeknight", "spicy", "comfort", "quick", "meal-prep", "travel-inspired"], rng.randint(1, 3)),
        "created": (datetime(2023, 1, 1) + timedelta(days=rng.randint(0, 1200))).strftime("%Y-%m-%d"),
    }


def near_duplicate(rng, rec, new_id):
    dup = dict(rec)
    dup["recipe_id"] = new_id
    ing = list(rec["_ingredients"])
    rng.shuffle(ing)
    if rng.random() < 0.5:
        i = rng.randrange(len(ing))
        q, u, n = ing[i]
        ing[i] = (round_qty(q * 1.25, u), u, n)
    dup["_ingredients"] = ing
    dup["title"] = rec["title"].replace("(my version)", "").strip() + rng.choice(["", " ", " v2", " (copy)"])
    return dup


def build_recipes(rng, n, defects):
    recs, clusters = [], []
    idx = 0
    while len(recs) < n:
        idx += 1
        rec = make_recipe(rng, idx)
        recs.append(rec)
        if rng.random() < 0.08 and len(recs) < n:
            members = [rec["recipe_id"]]
            for _ in range(rng.randint(1, 2)):
                if len(recs) >= n:
                    break
                idx += 1
                dup = near_duplicate(rng, rec, f"rc-{idx:07d}")
                recs.append(dup)
                members.append(dup["recipe_id"])
            clusters.append({"cluster_id": f"c-{len(clusters) + 1:05d}", "members": members})

    lines, counts = [], Counter()
    for lineno, rec in enumerate(recs, 1):
        out = {k: v for k, v in rec.items() if not k.startswith("_")}
        strs = [fmt_ingredient(rng, *t) for t in rec["_ingredients"]]
        if rng.random() < 0.25:
            out["ingredients_text"] = "\n".join(f"- {s}" for s in strs)   # blob variant
            counts["ingredients_as_text_blob"] += 1
            defects.append({"source": "recipes", "defect": "ingredients_as_text_blob", "id": rec["recipe_id"], "line": lineno})
        else:
            out["ingredients"] = strs
        roll = rng.random()
        if roll < 0.02:
            out.pop("steps")
            counts["missing_steps"] += 1
            defects.append({"source": "recipes", "defect": "missing_steps", "id": rec["recipe_id"], "line": lineno})
        elif roll < 0.03:
            out["title"] = ""
            counts["empty_title"] += 1
            defects.append({"source": "recipes", "defect": "empty_title", "id": rec["recipe_id"], "line": lineno})
        if rng.random() < 0.10:
            out["servings"] = f"{rec['servings']} servings"
            counts["servings_as_string"] += 1
            defects.append({"source": "recipes", "defect": "servings_as_string", "id": rec["recipe_id"], "line": lineno})
        lines.append(json.dumps(out, ensure_ascii=False))

    dup_members = sum(len(c["members"]) - 1 for c in clusters)
    return lines, clusters, {
        "recipes": len(recs), "defect_counts": dict(counts), "near_duplicate_clusters": len(clusters),
        "expected": {"near_duplicates_to_collapse": dup_members, "unique_recipes_after_dedupe": len(recs) - dup_members},
    }


# --------------------------------------------------------------------------- main

PROFILE = {
    "profile_id": "synthetic-user-001",
    "note": "Fully synthetic preference profile; not a real person.",
    "likes": ["chili heat", "acidity", "garlic", "fresh herbs"],
    "dislikes": ["cilantro", "overly sweet sauces"],
    "spice_level": "medium-high",
}


def main(argv=None) -> dict:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="data")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--stream-reviews", type=int, default=5000)
    ap.add_argument("--sheet-reviews", type=int, default=1500)
    ap.add_argument("--recipes", type=int, default=800)
    ap.add_argument("--golden-size", type=int, default=200)
    args = ap.parse_args(argv)

    rng = random.Random(args.seed)
    out = Path(args.out)
    raw, truth_dir = out / "raw", out / "ground_truth"
    raw.mkdir(parents=True, exist_ok=True)
    truth_dir.mkdir(parents=True, exist_ok=True)

    places = make_places(rng)
    defects: list[dict] = []

    stream_reviews = make_reviews(rng, args.stream_reviews, "r", datetime(2025, 1, 1, tzinfo=timezone.utc),
                                  datetime(2026, 6, 30, tzinfo=timezone.utc), places)
    entries = build_stream(rng, stream_reviews)
    stream_info = write_stream(raw / "reviews_stream.jsonl", entries, defects)

    sheet_reviews = make_reviews(rng, args.sheet_reviews, "s", datetime(2022, 1, 1, tzinfo=timezone.utc),
                                 datetime(2024, 12, 31, tzinfo=timezone.utc), places)
    header, rows, sheet_truth, sheet_info = build_sheet(rng, sheet_reviews, defects)
    with (raw / "reviews_sheet.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    with (truth_dir / "sheet_rows.jsonl").open("w", encoding="utf-8", newline="\n") as f:
        for t in sheet_truth:
            f.write(json.dumps(t, ensure_ascii=False) + "\n")

    recipe_lines, clusters, recipe_info = build_recipes(rng, args.recipes, defects)
    (raw / "recipes.jsonl").write_text("\n".join(recipe_lines) + "\n", encoding="utf-8")
    recipe_info["clusters"] = clusters
    (raw / "preferences.json").write_text(json.dumps(PROFILE, indent=2) + "\n", encoding="utf-8")

    clean_ids = {e["id"] for e in entries if e["defect"] is None}
    golden = [r for r in stream_reviews if r["review_id"] in clean_ids][: args.golden_size]
    with (truth_dir / "golden_reviews.jsonl").open("w", encoding="utf-8", newline="\n") as f:
        for r in golden:
            f.write(json.dumps({"review_id": r["review_id"], "sentiment": r["_sentiment"],
                                "cuisine": r["_cuisine"]}) + "\n")

    with (truth_dir / "defects.jsonl").open("w", encoding="utf-8", newline="\n") as f:
        for d in defects:
            f.write(json.dumps(d) + "\n")

    ledger = {"seed": args.seed, "as_of": iso(AS_OF), "all_data_is_synthetic": True,
              "stream": stream_info, "sheet": sheet_info, "recipes": recipe_info}
    (truth_dir / "defect_ledger.json").write_text(json.dumps(ledger, indent=2) + "\n", encoding="utf-8")

    print(f"stream : {stream_info['total_lines']} lines, expected DLQ rows = {stream_info['expected']['dlq_rows']}")
    print(f"sheet  : {sheet_info['rows']} rows ({sheet_info['reviews']} unique reviews)")
    print(f"recipes: {recipe_info['recipes']} recipes, {recipe_info['near_duplicate_clusters']} near-duplicate clusters")
    print(f"wrote  : {out.resolve()}")
    return ledger


if __name__ == "__main__":
    main()
