"""
scripts/analysis/fit_passer_share_model.py

Fits the passer share model (scripts/calculate/passer_share_model.py) and writes config/passer_share_model.json.

Target: each passer's measured share of assisted points within one dribble over the league's, from the
play-by-play's dribble words at an average arena (staging pbp_ast__ADJ_PLAIN_PTS / pbp_ast__PTS), in the
seasons where passers' own shares are measured (PASSER_DRIBBLE_FIRST_SEASON on). Weighted least squares,
weight = his assisted points.

  - with_onball: zone mix, shooters' catch-first share, on-ball share; seasons with Synergy.
  - no_onball:   zone mix, shooters' catch-first share; every measured season.

K_MIX (padding of a passer's mix toward the league's) measures how far a passer's own mix can be trusted,
so it's chosen on the mix itself, with every passer counting equally (a test weighted by assisted points
can't see the thin passers it's for): his predicted ratio from his padded mix in odd games against his
predicted ratio from his mix in even games, and the other way round. By the padding rule: among paddings
whose error is within one standard error (resampling players) of the best, the lightest, which keeps the
most variation between passers. The model is then fitted with that padding.

    .venv/Scripts/python -I scripts/analysis/fit_passer_share_model.py
"""

import json
import os
import sys

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate import config as C  # noqa: E402
from scripts.calculate.passer_share_model import (  # noqa: E402
    MODEL_PATH, SYNERGY_LAST_SEASON, ZONE_FEATURES, assisted_shots, pad_features, predict, raw_features)

K_GRID = [0, 25, 50, 100, 200, 400, 800]
LAST = "2025-26"


def seasons():
    y0 = int(C.PASSER_DRIBBLE_FIRST_SEASON[:4])
    return [f"{y}-{str(y + 1)[2:]}" for y in range(y0, int(LAST[:4]) + 1)]


def target(season: str) -> pd.DataFrame:
    st = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
    st = st.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
    pts, plain = st["pbp_ast__PTS"].fillna(0.0), st["pbp_ast__ADJ_PLAIN_PTS"].fillna(0.0)
    keep = pts > 0
    ratio = (plain / pts) / (plain.sum() / pts.sum())
    out = pd.DataFrame({"ratio": ratio[keep], "w": pts[keep]})
    out.index = out.index.astype("int64")
    return out


def fit(d: pd.DataFrame, cols: list[str]) -> np.ndarray:
    X = np.c_[np.ones(len(d)), d[cols].to_numpy(float)]
    W = np.sqrt(d["w"].to_numpy(float))
    return np.linalg.lstsq(X * W[:, None], d["ratio"].to_numpy(float) * W, rcond=None)[0]


def held_out_errors(raw: dict, tgt: dict, ss: list[str], cols: list[str], k: float) -> pd.DataFrame:
    frames = {s: pad_features(raw[s], k).join(tgt[s], how="inner").assign(season=s) for s in ss}
    out = []
    for s in ss:
        tr = pd.concat([frames[x] for x in ss if x != s])
        b = fit(tr, cols)
        te = frames[s]
        pred = np.c_[np.ones(len(te)), te[cols].to_numpy(float)] @ b
        out.append(pd.DataFrame({"PLAYER_ID": te.index, "season": s, "w": te["w"].to_numpy(),
                                 "se": te["w"].to_numpy() * (pred - te["ratio"].to_numpy()) ** 2}))
    return pd.concat(out, ignore_index=True)


def choose_k(raw, tgt, ss, cols, label):
    errs = {k: held_out_errors(raw, tgt, ss, cols, k) for k in K_GRID}
    score = {k: e["se"].sum() / e["w"].sum() for k, e in errs.items()}
    best = min(score, key=score.get)
    pid = errs[best]["PLAYER_ID"].to_numpy()
    u = np.unique(pid)
    idx = {v: np.where(pid == v)[0] for v in u}
    rng = np.random.default_rng(1)
    boots = [np.concatenate([idx[v] for v in rng.choice(u, len(u))]) for _ in range(1000)]
    print(f"{label}: weighted held-out error by padding")
    chosen = best
    for k in K_GRID:
        a, b = errs[k], errs[best]
        gap = score[k] - score[best]
        sd = np.std([(a["se"].to_numpy()[i].sum() - b["se"].to_numpy()[i].sum()) / a["w"].to_numpy()[i].sum()
                     for i in boots])
        ok = gap <= sd
        print(f"  K={k:4d}  error {score[k]:.5f}  gap {gap:+.5f}  uncertainty {sd:.5f}  {'within' if ok else ''}")
        if ok and k < chosen:
            chosen = k
    return chosen, score


def choose_k_split(ss: list[str], coefs_by_season: dict) -> int:
    """Odd/even-game test of how far a passer's mix can be trusted (every passer counts equally)."""
    rows = []
    for s in ss:
        a = assisted_shots(s)
        odd = a["game_id"].astype(str).str[-1].astype(int) % 2 == 1
        fo, fe = raw_features(s, a[odd]), raw_features(s, a[~odd])
        both = fo.index.intersection(fe.index)
        coefs = coefs_by_season[s]
        for k in K_GRID:
            for x, y in ((fo, fe), (fe, fo)):
                px = predict(pad_features(x, k).loc[both], coefs)
                py = predict(y.loc[both].fillna(pad_features(y, 0).loc[both]), coefs)
                rows.append(pd.DataFrame({"season": s, "PLAYER_ID": both, "k": k, "se": ((px - py) ** 2).to_numpy()}))
    d = pd.concat(rows, ignore_index=True)
    score = d.groupby("k")["se"].mean()
    best = int(score.idxmin())
    piv = d.groupby(["k", "season", "PLAYER_ID"])["se"].sum().unstack("k")
    pid = piv.index.get_level_values("PLAYER_ID").to_numpy()
    u = np.unique(pid)
    idx = {v: np.where(pid == v)[0] for v in u}
    rng = np.random.default_rng(1)
    boots = [np.concatenate([idx[v] for v in rng.choice(u, len(u))]) for _ in range(1000)]
    print("padding of a passer's mix, odd/even games, every passer counted equally:")
    chosen = best
    for k in K_GRID:
        diff = (piv[k] - piv[best]).to_numpy()
        sd = np.std([diff[i].mean() for i in boots])
        gap = diff.mean()
        ok = gap <= sd
        print(f"  K={k:4d}  error {score[k]:.5f}  gap {gap:+.5f}  uncertainty {sd:.5f}  {'within' if ok else ''}")
        if ok and k < chosen:
            chosen = k
    return chosen


def main():
    ss = seasons()
    raw = {s: raw_features(s) for s in ss}
    tgt = {s: target(s) for s in ss}
    syn = [s for s in ss if s <= SYNERGY_LAST_SEASON and raw[s]["onball"].notna().any()]
    cols_on = ZONE_FEATURES + ["catch", "onball"]
    cols_no = ZONE_FEATURES + ["catch"]
    # first fit unpadded, choose the mix padding on that model, then refit with it
    k = 0
    for _ in range(2):
        prelim = {}
        for name, cols, fs in (("with_onball", cols_on, syn), ("no_onball", cols_no, ss)):
            d = pd.concat([pad_features(raw[s], k).join(tgt[s], how="inner") for s in fs])
            prelim[name] = dict(zip(["const"] + cols, fit(d, cols)))
        k = choose_k_split(ss, {s: prelim["with_onball" if s in syn else "no_onball"] for s in ss})
    model = {"K_MIX": k, "fit_seasons_with_onball": syn, "fit_seasons_no_onball": ss}
    for name, cols, fs in (("with_onball", cols_on, syn), ("no_onball", cols_no, ss)):
        d = pd.concat([pad_features(raw[s], k).join(tgt[s], how="inner") for s in fs])
        b = fit(d, cols)
        model[name] = {"const": round(float(b[0]), 5), **{c: round(float(x), 5) for c, x in zip(cols, b[1:])}}
        e = held_out_errors(raw, tgt, fs, cols, k)
        m = pd.concat([pad_features(raw[s], k).join(tgt[s], how="inner") for s in fs])
        print(f"{name}: {model[name]}  held-out weighted error {e['se'].sum() / e['w'].sum():.5f}  "
              f"(league value for everyone: {((m['ratio'] - 1) ** 2 * m['w']).sum() / m['w'].sum():.5f})")
    with open(MODEL_PATH, "w", encoding="utf-8") as fh:
        json.dump(model, fh, indent=2)
    print("wrote", MODEL_PATH, "K_MIX", k)


if __name__ == "__main__":
    main()
