# train_toxicity_softlabel_lr.py
import re
import joblib
import numpy as np
import pandas as pd

import argparse
from typing import Optional
from sqlalchemy import create_engine
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

# =========================
# 1) 数据库连接配置（按需修改/用环境变量）
# =========================
DB_USER = "twitch_reader"
DB_PASS = "123456!"
DB_HOST = "127.0.0.1"
DB_PORT = "3306"
DB_NAME = "twitch_chat"

TABLE_NAME = "toxic_text_static"
TEXT_COL = "text"
Y_COL = "y"


def load_from_mysql(limit: Optional[int] = None) -> pd.DataFrame:
    # pip install sqlalchemy pymysql
    engine = create_engine(
        f"mysql+pymysql://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}?charset=utf8mb4"
    )
    sql = f"SELECT {TEXT_COL} AS text, {Y_COL} AS y FROM {TABLE_NAME}"
    if limit is not None and limit > 0:
        sql += f" LIMIT {int(limit)}"
    return pd.read_sql(sql, engine)


def clean_text(s: str) -> str:
    if s is None:
        return ""
    s = str(s)
    s = re.sub(r"[\r\n]+", " ", s)  # 删除回车换行（多行合并）
    s = re.sub(r"\s+", " ", s).strip()
    return s


def make_softlabel_training_set(X_text: np.ndarray, y_prob: np.ndarray):
    """
    对每条样本 x_i:
      - 生成 (x_i, 1) 权重 y_i
      - 生成 (x_i, 0) 权重 (1-y_i)
    """
    n = len(X_text)
    X2 = np.repeat(X_text, 2)  # [x1,x1,x2,x2,...]
    y2 = np.tile(np.array([1, 0], dtype=int), n)  # [1,0,1,0,...]
    w2 = np.empty(2 * n, dtype=float)
    w2[0::2] = y_prob
    w2[1::2] = 1.0 - y_prob
    return X2, y2, w2


def parse_args():
    parser = argparse.ArgumentParser(description="Train toxicity model with optional row limit.")
    parser.add_argument(
        "--max-rows",
        type=int,
        default=None,
        help="Maximum number of rows to load from DB for train/test (use smaller value to speed up).",
    )
    parser.add_argument(
        "--test-size",
        type=float,
        default=0.2,
        help="Proportion for test split (e.g., 0.2).",
    )
    parser.add_argument(
        "--random-state",
        type=int,
        default=42,
        help="Random seed for train/test split.",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    df = load_from_mysql(limit=args.max_rows)
    if df.empty:
        raise RuntimeError("从数据库读到的数据为空，请检查表名/字段名/连接配置。")

    df["text"] = df["text"].apply(clean_text)
    df["y"] = pd.to_numeric(df["y"], errors="coerce")
    df = df.dropna(subset=["text", "y"])
    df = df[df["text"].str.len() > 0].copy()

    # 确保 y 在 [0,1]
    df["y"] = df["y"].clip(0.0, 1.0)

    X = df["text"].to_numpy()
    y = df["y"].to_numpy(dtype=float)

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=args.test_size, random_state=args.random_state
    )

    # 生成“软标签”训练集（只在训练集上扩增）
    X2_train, y2_train, w2_train = make_softlabel_training_set(X_train, y_train)

    # TF-IDF + Logistic Regression
    pipeline = Pipeline(
        steps=[
            (
                "tfidf",
                TfidfVectorizer(
                    ngram_range=(1, 2),
                    min_df=2,
                    max_df=0.95,
                    sublinear_tf=True,
                    lowercase=True,
                ),
            ),
            (
                "clf",
                LogisticRegression(
                    max_iter=2000,
                    solver="liblinear",  # 稳定
                ),
            ),
        ]
    )

    # 注意：sample_weight 要用 clf__sample_weight 传进 Pipeline
    pipeline.fit(X2_train, y2_train, clf__sample_weight=w2_train)

    # 输出 0-1 概率（toxicity_score）
    y_pred = pipeline.predict_proba(X_test)[:, 1]
    y_pred = np.clip(y_pred, 0.0, 1.0)

    # 用回归指标评估“分数拟合”效果
    mae = mean_absolute_error(y_test, y_pred)
    mse = mean_squared_error(y_test, y_pred)
    r2 = r2_score(y_test, y_pred)

    print(f"MAE: {mae:.6f}")
    print(f"MSE: {mse:.6f}")
    print(f"R2 : {r2:.6f}")

    # 保存模型
    out_path = "toxicity_tfidf_softlabel_lr.joblib"
    joblib.dump(
        {
            "pipeline": pipeline,
            "db": DB_NAME,
            "table": TABLE_NAME,
            "text_col": TEXT_COL,
            "y_col": Y_COL,
            "note": "Trained with soft-label weighting: (x,1) weight=y; (x,0) weight=1-y",
        },
        out_path,
    )
    print(f"Saved model to: {out_path}")

    # 展示前 10 条预测
    show_n = min(10, len(X_test))
    demo = pd.DataFrame(
        {
            "text": X_test[:show_n],
            "y_true": y_test[:show_n],
            "toxicity_score": y_pred[:show_n],
        }
    )
    print("\nSample predictions:")
    print(demo.to_string(index=False))


if __name__ == "__main__":
    main()
