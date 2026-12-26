"""Generate the synthetic campaign catalog that the ad server loads at startup.

Writes 100 campaigns with 2 ads each (200 ads) to
ad-server/src/main/resources/data/campaigns.json. The output is deterministic
for a given --seed, so the committed file can be regenerated exactly.

    python generate_campaigns.py
"""

from __future__ import annotations

import argparse
import json
import random
from pathlib import Path

from vocab import AGE_BUCKETS, CATEGORIES, COUNTRIES, DEVICE_TYPES

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUT = REPO_ROOT / "ad-server/src/main/resources/data/campaigns.json"

ADVERTISER_WORDS = [
    "Acme", "Northwind", "Blue Harbor", "Summit", "Pixel", "Evergreen", "Orbit",
    "Lumen", "Cobalt", "Sierra", "Maple", "Atlas", "Nimbus", "Vertex", "Harbor",
    "Juniper", "Quartz", "Redwood", "Solstice", "Tidal",
]

HEADLINES = {
    "gaming": ["Play free tonight", "New season is live"],
    "retail": ["Spring sale: 30% off", "Free shipping today"],
    "finance": ["Zero-fee checking", "Invest from $1"],
    "travel": ["Weekend getaways", "Flights from $99"],
    "news": ["Breaking stories, ad-free", "Your morning briefing"],
    "food": ["Dinner in 20 minutes", "First delivery free"],
    "fitness": ["30-day workout plan", "Track every run"],
    "education": ["Learn a language", "Code in 10 minutes a day"],
    "entertainment": ["Stream the new series", "Live concerts near you"],
    "auto": ["Test drive this week", "Compare car insurance"],
}


def pick_subset(rng: random.Random, values: list[str], lo: int, hi: int, any_prob: float) -> list[str]:
    """An empty list means "no restriction" on that dimension."""
    if rng.random() < any_prob:
        return []
    k = rng.randint(lo, min(hi, len(values)))
    return sorted(rng.sample(values, k), key=values.index)


def generate(seed: int, num_campaigns: int, ads_per_campaign: int) -> list[dict]:
    rng = random.Random(seed)
    campaigns = []
    for i in range(1, num_campaigns + 1):
        category = CATEGORIES[(i - 1) % len(CATEGORIES)]
        advertiser = f"{rng.choice(ADVERTISER_WORDS)} {category.title()}"
        campaign_id = f"cmp-{i:03d}"
        ads = []
        for j in range(ads_per_campaign):
            ads.append({
                "id": f"ad-{i:03d}-{'abcdefgh'[j]}",
                "title": HEADLINES[category][j % len(HEADLINES[category])],
                # Cost per click in USD.
                "bidCpc": round(rng.uniform(0.20, 3.00), 2),
            })
        campaigns.append({
            "id": campaign_id,
            "advertiser": advertiser,
            "name": f"{advertiser} - {category} #{i}",
            "category": category,
            "dailyBudget": float(rng.choice([25, 50, 100, 250, 500, 1000])),
            "targeting": {
                "deviceTypes": pick_subset(rng, DEVICE_TYPES, 1, 2, any_prob=0.5),
                "countries": pick_subset(rng, COUNTRIES, 2, 6, any_prob=0.4),
                "ageBuckets": pick_subset(rng, AGE_BUCKETS, 2, 4, any_prob=0.4),
            },
            "ads": ads,
        })
    return campaigns


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--campaigns", type=int, default=100)
    parser.add_argument("--ads-per-campaign", type=int, default=2)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args()

    campaigns = generate(args.seed, args.campaigns, args.ads_per_campaign)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps({"campaigns": campaigns}, indent=2) + "\n")
    num_ads = sum(len(c["ads"]) for c in campaigns)
    print(f"wrote {len(campaigns)} campaigns / {num_ads} ads to {args.out}")


if __name__ == "__main__":
    main()
