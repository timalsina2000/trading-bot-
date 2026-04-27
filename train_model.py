import math
import os
import pickle
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd
from dotenv import load_dotenv
from pymongo import MongoClient
from sklearn.ensemble import RandomForestClassifier, RandomForestRegressor
from sklearn.metrics import accuracy_score, mean_absolute_error, roc_auc_score
from sklearn.model_selection import train_test_split


load_dotenv()

MONGO_URI = os.getenv("MONGO_URI")
MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "trading_bot")
MODEL_PATH = Path(os.getenv("ML_MODEL_PATH", "models/smc_filter.pkl"))
MIN_TRAIN_ROWS = int(os.getenv("MIN_TRAIN_ROWS", "200"))
TRAIN_RUN_TYPES = [x.strip() for x in os.getenv("TRAIN_RUN_TYPES", "paper,live").split(",") if x.strip()]
TRAIN_SYMBOL = os.getenv("TRAIN_SYMBOL", "BTC/USDT")
TRAIN_STRATEGY = os.getenv("TRAIN_STRATEGY", "all").lower()
STRATEGY_VERSION = os.getenv("STRATEGY_VERSION")

FEATURE_COLUMNS = [
    "side_sign",
    "setup_score",
    "opposite_score",
    "atr_pct",
    "rsi_15m",
    "adx_15m",
    "macd_hist_15m",
    "volume_z",
    "body_ratio",
    "range_atr",
    "mss_aligned",
    "fvg_aligned",
    "pattern_aligned",
    "sweep_aligned",
    "order_block_aligned",
    "premium_discount_aligned",
    "bias_1h_aligned",
    "bias_4h_aligned",
    "support_dist_atr",
    "resistance_dist_atr",
]


def clean_float(value: Any) -> float:
    try:
        out = float(value)
        if math.isnan(out) or math.isinf(out):
            return 0.0
        return out
    except Exception:
        return 0.0


def load_training_rows() -> pd.DataFrame:
    if not MONGO_URI:
        raise RuntimeError("MONGO_URI is not set. Add it to .env or environment variables.")

    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = client[MONGO_DB_NAME]
    query: Dict[str, Any] = {
        "symbol": TRAIN_SYMBOL,
        "run_type": {"$in": TRAIN_RUN_TYPES},
        "features": {"$type": "object"},
        "result": {"$in": ["WIN", "LOSS"]},
    }
    if TRAIN_STRATEGY != "all":
        query["$or"] = [{"strategy": TRAIN_STRATEGY}, {"strategy_name": TRAIN_STRATEGY}]
    if STRATEGY_VERSION:
        query["strategy_version"] = STRATEGY_VERSION

    docs = list(db.trades.find(query, {"features": 1, "result": 1, "r_multiple": 1, "run_type": 1, "run_id": 1, "strategy_name": 1, "timeframe": 1}))
    rows: List[Dict[str, float]] = []
    for doc in docs:
        features = doc.get("features") or {}
        row = {col: clean_float(features.get(col)) for col in FEATURE_COLUMNS}
        row["target_win"] = 1 if doc.get("result") == "WIN" else 0
        row["target_r"] = clean_float(doc.get("r_multiple"))
        rows.append(row)

    return pd.DataFrame(rows)


def train() -> None:
    df = load_training_rows()
    if len(df) < MIN_TRAIN_ROWS:
        raise RuntimeError(f"Need at least {MIN_TRAIN_ROWS} closed SMC trades, found {len(df)}.")
    if df["target_win"].nunique() < 2:
        raise RuntimeError("Training data needs both WIN and LOSS trades.")

    x = df[FEATURE_COLUMNS]
    y_win = df["target_win"]
    y_r = df["target_r"]
    stratify = y_win if y_win.value_counts().min() >= 2 else None
    x_train, x_test, y_win_train, y_win_test, y_r_train, y_r_test = train_test_split(
        x,
        y_win,
        y_r,
        test_size=0.25,
        random_state=42,
        stratify=stratify,
    )

    classifier = RandomForestClassifier(
        n_estimators=250,
        max_depth=7,
        min_samples_leaf=4,
        random_state=42,
        class_weight="balanced",
    )
    regressor = RandomForestRegressor(
        n_estimators=250,
        max_depth=7,
        min_samples_leaf=4,
        random_state=42,
    )

    classifier.fit(x_train, y_win_train)
    regressor.fit(x_train, y_r_train)

    win_pred = classifier.predict(x_test)
    win_prob = classifier.predict_proba(x_test)[:, 1]
    r_pred = regressor.predict(x_test)
    auc = roc_auc_score(y_win_test, win_prob) if y_win_test.nunique() == 2 else 0.0
    accuracy = accuracy_score(y_win_test, win_pred)
    mae_r = mean_absolute_error(y_r_test, r_pred)
    feature_importance = sorted(
        [
            {
                "feature": feature,
                "classifier_importance": round(float(classifier.feature_importances_[idx]), 6),
                "regressor_importance": round(float(regressor.feature_importances_[idx]), 6),
            }
            for idx, feature in enumerate(FEATURE_COLUMNS)
        ],
        key=lambda row: row["classifier_importance"] + row["regressor_importance"],
        reverse=True,
    )

    MODEL_PATH.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "classifier": classifier,
        "regressor": regressor,
        "feature_columns": FEATURE_COLUMNS,
        "metrics": {
            "rows": int(len(df)),
            "train_run_types": TRAIN_RUN_TYPES,
            "train_symbol": TRAIN_SYMBOL,
            "train_strategy": TRAIN_STRATEGY,
            "strategy_version": STRATEGY_VERSION or "any",
            "test_accuracy": round(float(accuracy), 4),
            "test_auc": round(float(auc), 4),
            "test_r_mae": round(float(mae_r), 4),
        },
        "feature_importance": feature_importance,
    }
    with MODEL_PATH.open("wb") as f:
        pickle.dump(payload, f)

    print(f"Saved model to {MODEL_PATH}")
    print(payload["metrics"])
    print("Top feature importances:")
    for row in feature_importance[:10]:
        print(
            f"  {row['feature']}: "
            f"classifier={row['classifier_importance']} regressor={row['regressor_importance']}"
        )


if __name__ == "__main__":
    train()
