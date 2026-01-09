# train_toxicity_softlabel_lr_v2.py
import re
import os
import joblib
import numpy as np
import pandas as pd

import argparse
from typing import Optional, Tuple
from sqlalchemy import create_engine

import matplotlib

matplotlib.use("Agg")  # headless backend for saving figures
import matplotlib.pyplot as plt

from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline, FeatureUnion
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.isotonic import IsotonicRegression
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
    s = re.sub(r"[\r\n]+", " ", s)  # 多行合并
    s = re.sub(r"\s+", " ", s).strip()
    return s


def make_softlabel_training_set(
    X_text: np.ndarray, y_prob: np.ndarray
) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    """
    soft-label 等价训练（交叉熵）：
      (x_i, 1) 权重 = y_i
      (x_i, 0) 权重 = 1 - y_i
    """
    n = len(X_text)
    X2 = np.repeat(X_text, 2)
    y2 = np.tile(np.array([1, 0], dtype=int), n)
    w2 = np.empty(2 * n, dtype=float)
    w2[0::2] = y_prob
    w2[1::2] = 1.0 - y_prob
    return X2, y2, w2


def make_stratify_bins(y: np.ndarray) -> np.ndarray:
    """
    由于 y 大量靠近 0，直接 qcut 可能不稳，这里用固定分桶更稳。
    """
    bins = np.array(
        [0.0, 1e-6, 0.01, 0.03, 0.05, 0.10, 0.20, 0.40, 0.60, 0.80, 1.0000001]
    )
    # 返回 0..len(bins)-2
    return np.clip(np.searchsorted(bins, y, side="right") - 1, 0, len(bins) - 2)


def topk_report(y_true: np.ndarray, y_pred: np.ndarray, k_frac: float = 0.01) -> str:
    n = len(y_true)
    k = max(1, int(round(n * k_frac)))
    idx = np.argpartition(-y_pred, k - 1)[:k]
    return (
        f"Top-{k_frac*100:.1f}% (k={k}) true_y: "
        f"mean={y_true[idx].mean():.4f}, median={np.median(y_true[idx]):.4f}, "
        f"p90={np.quantile(y_true[idx], 0.9):.4f}"
    )


# =========================
# 可视化：保存为 SVG
# =========================
def plot_scatter_true_vs_pred(
    y_true: np.ndarray, y_pred: np.ndarray, out_svg: str, title: str = ""
):
    plt.figure()
    plt.scatter(y_true, y_pred, s=8, alpha=0.35)
    mn = float(min(y_true.min(), y_pred.min()))
    mx = float(max(y_true.max(), y_pred.max()))
    plt.plot([mn, mx], [mn, mx], linestyle="--")
    plt.xlim(mn, mx)
    plt.ylim(mn, mx)
    plt.xlabel("True y")
    plt.ylabel("Pred y")
    plt.title(title or "True vs Pred")
    plt.tight_layout()
    plt.savefig(out_svg, format="svg")
    plt.close()


def plot_calibration_curve(
    y_true: np.ndarray,
    y_pred: np.ndarray,
    out_svg: str,
    n_bins: int = 20,
    title: str = "",
):
    """
    reliability curve：把预测概率分箱，画每个箱里的 mean(pred) vs mean(true)
    """
    y_pred = np.clip(y_pred, 0.0, 1.0)
    bins = np.linspace(0.0, 1.0, n_bins + 1)
    bin_id = np.digitize(y_pred, bins) - 1
    bin_id = np.clip(bin_id, 0, n_bins - 1)

    mean_pred = np.full(n_bins, np.nan)
    mean_true = np.full(n_bins, np.nan)
    count = np.zeros(n_bins, dtype=int)

    for b in range(n_bins):
        m = bin_id == b
        count[b] = int(m.sum())
        if count[b] > 0:
            mean_pred[b] = float(y_pred[m].mean())
            mean_true[b] = float(y_true[m].mean())

    plt.figure()
    plt.plot([0, 1], [0, 1], linestyle="--", label="Ideal")
    plt.plot(mean_pred, mean_true, marker="o", label="Model")
    plt.xlabel("Mean predicted")
    plt.ylabel("Mean true")
    plt.title(title or f"Calibration curve (bins={n_bins})")
    plt.legend()
    plt.tight_layout()
    plt.savefig(out_svg, format="svg")
    plt.close()


def plot_hist_true_pred(
    y_true: np.ndarray,
    y_pred: np.ndarray,
    out_svg: str,
    bins: int = 50,
    title: str = "",
):
    plt.figure()
    plt.hist(y_true, bins=bins, alpha=0.5, label="True y")
    plt.hist(y_pred, bins=bins, alpha=0.5, label="Pred y")
    plt.xlabel("Value")
    plt.ylabel("Count")
    plt.title(title or "Distribution: True vs Pred")
    plt.legend()
    plt.tight_layout()
    plt.savefig(out_svg, format="svg")
    plt.close()


def parse_args():
    p = argparse.ArgumentParser(
        description="Train TF-IDF + soft-label logistic (with optional calibration)."
    )
    p.add_argument("--max-rows", type=int, default=None)
    p.add_argument("--test-size", type=float, default=0.2)
    p.add_argument("--random-state", type=int, default=42)

    p.add_argument(
        "--do-calibration",
        action="store_true",
        help="Enable isotonic calibration (recommended).",
    )
    p.add_argument(
        "--calib-size",
        type=float,
        default=0.15,
        help="Fraction of TRAIN used for calibration split.",
    )

    p.add_argument("--max-features-word", type=int, default=300_000)
    p.add_argument("--max-features-char", type=int, default=200_000)

    p.add_argument(
        "--C",
        type=float,
        default=3.0,
        help="Inverse regularization strength for LogisticRegression.",
    )
    p.add_argument("--max-iter", type=int, default=2000)

    # plotting args
    p.add_argument(
        "--plot-dir", type=str, default="plots", help="Directory to save svg plots."
    )
    p.add_argument(
        "--plot-prefix", type=str, default="toxicity", help="Prefix for svg filenames."
    )
    p.add_argument("--no-plots", action="store_true", help="Disable plotting.")

    return p.parse_args()


def main():
    args = parse_args()

    df = load_from_mysql(limit=args.max_rows)
    if df.empty:
        raise RuntimeError("从数据库读到的数据为空，请检查表名/字段名/连接配置。")

    df["text"] = df["text"].apply(clean_text)
    df["y"] = pd.to_numeric(df["y"], errors="coerce")
    df = df.dropna(subset=["text", "y"])
    df = df[df["text"].str.len() > 0].copy()
    df["y"] = df["y"].clip(0.0, 1.0)

    X = df["text"].to_numpy()
    y = df["y"].to_numpy(dtype=float)

    # 分层切分：按 y 分桶，保证 train/test 分布一致
    strat = make_stratify_bins(y)
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=args.test_size, random_state=args.random_state, stratify=strat
    )

    # 再从训练集里切一块做校准（可选）
    iso = None
    if args.do_calibration:
        strat_tr = make_stratify_bins(y_train)
        X_fit, X_cal, y_fit, y_cal = train_test_split(
            X_train,
            y_train,
            test_size=args.calib_size,
            random_state=args.random_state,
            stratify=strat_tr,
        )
    else:
        X_fit, y_fit = X_train, y_train
        X_cal, y_cal = None, None

    # soft-label 扩增（只对 fit 部分做）
    X2_fit, y2_fit, w2_fit = make_softlabel_training_set(X_fit, y_fit)

    # Word + Char TF-IDF（对毒性变形词、拉丁替换、重复字符很有用）
    tfidf_word = TfidfVectorizer(
        analyzer="word",
        ngram_range=(1, 2),
        min_df=2,
        max_df=0.95,
        sublinear_tf=True,
        lowercase=True,
        strip_accents="unicode",
        max_features=args.max_features_word,
    )
    tfidf_char = TfidfVectorizer(
        analyzer="char_wb",
        ngram_range=(3, 5),
        min_df=3,
        max_df=0.95,
        sublinear_tf=True,
        lowercase=True,
        max_features=args.max_features_char,
    )

    feats = FeatureUnion([("word", tfidf_word), ("char", tfidf_char)])

    lr = LogisticRegression(
        solver="saga",
        penalty="l2",
        C=args.C,
        max_iter=args.max_iter,
        n_jobs=-1,
        verbose=0,
    )

    pipeline = Pipeline([("feats", feats), ("clf", lr)])

    pipeline.fit(X2_fit, y2_fit, clf__sample_weight=w2_fit)

    # 可选：用 IsotonicRegression 做输出校准，让预测分数更贴近 y 的语义
    if args.do_calibration and X_cal is not None and len(X_cal) > 0:
        p_cal_raw = pipeline.predict_proba(X_cal)[:, 1]
        p_cal_raw = np.clip(p_cal_raw, 0.0, 1.0)

        iso = IsotonicRegression(out_of_bounds="clip")
        iso.fit(p_cal_raw, y_cal)

    # 测试集预测
    y_pred_raw = pipeline.predict_proba(X_test)[:, 1]
    y_pred_raw = np.clip(y_pred_raw, 0.0, 1.0)

    if iso is not None:
        y_pred = iso.predict(y_pred_raw)
        y_pred = np.clip(y_pred, 0.0, 1.0)
    else:
        y_pred = y_pred_raw

    # 评估（回归式分数拟合）
    mae = mean_absolute_error(y_test, y_pred)
    rmse = float(np.sqrt(mean_squared_error(y_test, y_pred)))
    r2 = r2_score(y_test, y_pred)

    print(f"MAE : {mae:.6f}")
    print(f"RMSE: {rmse:.6f}")
    print(f"R2  : {r2:.6f}")
    print(topk_report(y_test, y_pred, 0.01))
    print(topk_report(y_test, y_pred, 0.05))

    # ================
    # 可视化并保存为 SVG
    # ================
    if not args.no_plots:
        os.makedirs(args.plot_dir, exist_ok=True)
        prefix = args.plot_prefix

        scatter_path = os.path.join(args.plot_dir, f"{prefix}_scatter.svg")
        calib_path = os.path.join(args.plot_dir, f"{prefix}_calibration.svg")
        hist_path = os.path.join(args.plot_dir, f"{prefix}_hist.svg")

        plot_scatter_true_vs_pred(
            y_test, y_pred, scatter_path, title="True vs Pred (test)"
        )
        plot_calibration_curve(
            y_test, y_pred, calib_path, n_bins=20, title="Calibration curve (test)"
        )
        plot_hist_true_pred(
            y_test, y_pred, hist_path, bins=60, title="Distribution on test"
        )

        print(f"Saved plots:\n  {scatter_path}\n  {calib_path}\n  {hist_path}")

    out_path = "toxicity_tfidf_softlabel_lr_v2.joblib"
    joblib.dump(
        {
            "pipeline": pipeline,
            "isotonic": iso,
            "db": DB_NAME,
            "table": TABLE_NAME,
            "text_col": TEXT_COL,
            "y_col": Y_COL,
            "note": (
                "Soft-label training via duplicated labels with sample_weight; "
                "Features: word+char TF-IDF; Optional isotonic calibration."
            ),
            "params": vars(args),
        },
        out_path,
    )
    print(f"Saved model to: {out_path}")


if __name__ == "__main__":
    main()
