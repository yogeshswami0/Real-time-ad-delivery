"""Train the CTR model the ad server uses for ranking, and export it as JSON.

1. Simulates a click log: random request contexts, each shown a random eligible
   ad from campaigns.json, clicked with a hidden "true" probability.
2. Fits a scikit-learn logistic regression on one-hot features plus a few
   feature crosses.
3. Exports the intercept, one weight per feature, and the feature-naming
   convention to ad-server/src/main/resources/model/ctr_model.json. The Java ad
   server rebuilds the same feature names and computes
   sigmoid(intercept + sum(weights)) in-process, so no Python runs at serving time.

    python train_ctr_model.py
"""

from __future__ import annotations

import argparse
import csv
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from sklearn.feature_extraction import DictVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import log_loss, roc_auc_score

from vocab import AGE_BUCKETS, CATEGORIES, COUNTRIES, DEVICE_TYPES, PLACEMENTS

REPO_ROOT = Path(__file__).resolve().parent.parent
CAMPAIGNS = REPO_ROOT / "ad-server/src/main/resources/data/campaigns.json"
MODEL_OUT = REPO_ROOT / "ad-server/src/main/resources/model/ctr_model.json"
LOG_OUT = Path(__file__).resolve().parent / "data/click_log.csv"

# Base features and crosses. The ad server must build exactly these names:
#   "<feature>=<value>"                   e.g. "device=phone"
#   "<a>_x_<b>=<value_a>|<value_b>"       e.g. "category_x_age=gaming|18-24"
FEATURES = ["device", "country", "age", "placement", "category", "ad"]
CROSSES = [("category", "age"), ("category", "device"), ("placement", "device")]


def load_ads() -> list[dict]:
    campaigns = json.loads(CAMPAIGNS.read_text())["campaigns"]
    ads = []
    for c in campaigns:
        t = c["targeting"]
        for ad in c["ads"]:
            ads.append({
                "ad": ad["id"],
                "category": c["category"],
                "devices": set(t["deviceTypes"] or DEVICE_TYPES),
                "countries": set(t["countries"] or COUNTRIES),
                "ages": set(t["ageBuckets"] or AGE_BUCKETS),
            })
    return ads


class HiddenTruth:
    """The click behaviour the model has to learn. Never exported."""

    def __init__(self, rng: np.random.Generator, ad_ids: list[str]):
        def effects(values, scale):
            return dict(zip(values, rng.normal(0.0, scale, len(values))))

        self.base = -3.7  # about 2.4% CTR before effects
        self.device = {"phone": 0.25, "tablet": 0.0, "desktop": -0.35}
        self.placement = {"feed": 0.30, "search": 0.55, "banner": -0.70, "interstitial": 0.10}
        self.country = effects(COUNTRIES, 0.15)
        self.age = effects(AGE_BUCKETS, 0.10)
        self.category = effects(CATEGORIES, 0.30)
        self.ad = effects(ad_ids, 0.40)
        self.cat_age = {(c, a): v for (c, a), v in
                        zip([(c, a) for c in CATEGORIES for a in AGE_BUCKETS],
                            rng.normal(0.0, 0.45, len(CATEGORIES) * len(AGE_BUCKETS)))}
        self.cat_device = {(c, d): v for (c, d), v in
                           zip([(c, d) for c in CATEGORIES for d in DEVICE_TYPES],
                               rng.normal(0.0, 0.30, len(CATEGORIES) * len(DEVICE_TYPES)))}
        self.place_device = {(p, d): v for (p, d), v in
                             zip([(p, d) for p in PLACEMENTS for d in DEVICE_TYPES],
                                 rng.normal(0.0, 0.20, len(PLACEMENTS) * len(DEVICE_TYPES)))}

    def probability(self, row: dict) -> float:
        z = (self.base + self.device[row["device"]] + self.placement[row["placement"]]
             + self.country[row["country"]] + self.age[row["age"]]
             + self.category[row["category"]] + self.ad[row["ad"]]
             + self.cat_age[(row["category"], row["age"])]
             + self.cat_device[(row["category"], row["device"])]
             + self.place_device[(row["placement"], row["device"])])
        return 1.0 / (1.0 + np.exp(-z))


def simulate_log(rows: int, rng: np.random.Generator, ads: list[dict], truth: HiddenTruth) -> list[dict]:
    eligible = {
        (d, c, a): [ad for ad in ads if d in ad["devices"] and c in ad["countries"] and a in ad["ages"]]
        for d in DEVICE_TYPES for c in COUNTRIES for a in AGE_BUCKETS
    }
    log = []
    while len(log) < rows:
        ctx = (rng.choice(DEVICE_TYPES), rng.choice(COUNTRIES), rng.choice(AGE_BUCKETS))
        candidates = eligible[ctx]
        if not candidates:
            continue
        ad = candidates[rng.integers(len(candidates))]
        row = {"device": str(ctx[0]), "country": str(ctx[1]), "age": str(ctx[2]),
               "placement": str(rng.choice(PLACEMENTS)), "category": ad["category"], "ad": ad["ad"]}
        row["true_ctr"] = truth.probability(row)
        row["clicked"] = int(rng.random() < row["true_ctr"])
        log.append(row)
    return log


def to_features(row: dict) -> dict[str, int]:
    feats = {f"{f}={row[f]}": 1 for f in FEATURES}
    for a, b in CROSSES:
        feats[f"{a}_x_{b}={row[a]}|{row[b]}"] = 1
    return feats


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rows", type=int, default=500_000, help="simulated impressions in the click log")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--C", type=float, default=1.0, help="inverse L2 regularisation strength")
    parser.add_argument("--out", type=Path, default=MODEL_OUT)
    args = parser.parse_args()

    rng = np.random.default_rng(args.seed)
    ads = load_ads()
    truth = HiddenTruth(rng, [a["ad"] for a in ads])

    t0 = time.perf_counter()
    log = simulate_log(args.rows, rng, ads, truth)
    LOG_OUT.parent.mkdir(parents=True, exist_ok=True)
    with LOG_OUT.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FEATURES + ["clicked"], extrasaction="ignore")
        writer.writeheader()
        writer.writerows(log)
    clicks = sum(r["clicked"] for r in log)
    print(f"simulated {len(log):,} impressions, {clicks:,} clicks (CTR {clicks / len(log):.3%}) "
          f"in {time.perf_counter() - t0:.1f}s -> {LOG_OUT}")

    split = int(len(log) * 0.8)
    train, test = log[:split], log[split:]
    vec = DictVectorizer(sparse=True)
    x_train = vec.fit_transform(to_features(r) for r in train)
    x_test = vec.transform(to_features(r) for r in test)
    y_train = np.array([r["clicked"] for r in train])
    y_test = np.array([r["clicked"] for r in test])

    t0 = time.perf_counter()
    model = LogisticRegression(C=args.C, max_iter=2000)
    model.fit(x_train, y_train)
    p_test = model.predict_proba(x_test)[:, 1]
    true_test = np.array([r["true_ctr"] for r in test])
    metrics = {
        "auc": round(float(roc_auc_score(y_test, p_test)), 4),
        "logLoss": round(float(log_loss(y_test, p_test)), 5),
        "oracleAuc": round(float(roc_auc_score(y_test, true_test)), 4),
        "observedCtr": round(float(y_test.mean()), 5),
        "meanPredictedCtr": round(float(p_test.mean()), 5),
        "correlationWithTrueCtr": round(float(np.corrcoef(p_test, true_test)[0, 1]), 4),
    }
    print(f"trained on {x_train.shape[0]:,} rows x {x_train.shape[1]} features "
          f"in {time.perf_counter() - t0:.1f}s")
    print("holdout metrics:", json.dumps(metrics))

    weights = {name: round(float(w), 6) for name, w in zip(vec.get_feature_names_out(), model.coef_[0])}
    export = {
        "modelType": "logistic_regression",
        "trainedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "trainingRows": len(train),
        "features": FEATURES,
        "crosses": [list(c) for c in CROSSES],
        "featureNaming": {"base": "<feature>=<value>", "cross": "<a>_x_<b>=<value_a>|<value_b>"},
        "intercept": round(float(model.intercept_[0]), 6),
        "weights": dict(sorted(weights.items())),
        "metrics": metrics,
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(export, indent=1) + "\n")
    print(f"exported {len(weights)} weights to {args.out}")


if __name__ == "__main__":
    main()
