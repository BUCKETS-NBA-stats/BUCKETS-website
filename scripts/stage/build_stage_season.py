import argparse
import json
import os
import re
import unicodedata
from datetime import datetime, timezone

import pandas as pd

ALIASES_PATH = os.path.join("mappings", "player_aliases.csv")

PLAY_TYPE_PREFIX_MAP = {
    "Isolation":    "iso",
    "PRBallHandler": "prballhandler",
    "PRRollman":    "prrollman",
    "Postup":       "postup",
    "Spotup":       "spotup",
    "Handoff":      "handoff",
    "Cut":          "cut",
    "OffScreen":    "offscreen",
    "OffRebound":   "offrebound",
    "Misc":         "misc",
    "Transition":   "transition",
}

# Columns to select per play type from the raw long-format parquet.
# The API may return these as-is or with slight name differences (e.g. TOV_POSS_PCT vs TO).
# Only columns that actually exist in the DataFrame will be selected.
PT_STAT_COLS = ["GP", "POSS", "PPP", "PTS", "FGA", "FGM", "TOV_POSS_PCT", "SCORE_POSS_PCT", "PERCENTILE"]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def atomic_write_parquet(df: pd.DataFrame, out_path: str) -> None:
    tmp_path = out_path + ".tmp"
    df.to_parquet(tmp_path, index=False)
    os.replace(tmp_path, out_path)


def prefix_except(df: pd.DataFrame, prefix: str, keep: set[str]) -> pd.DataFrame:
    rename = {}
    for c in df.columns:
        if c in keep:
            continue
        rename[c] = f"{prefix}{c}"
    return df.rename(columns=rename)


_PT_COUNT_COLS = {"POSS", "PTS", "FGM", "FGA", "GP"}
_PT_SCALED_COLS = ["POSS", "PTS", "FGM", "FGA"]
EST_FLAG = "EST"            # row added by estimate_missing_stints


# Share of a team's play-type total that NBA.com lists under no player (players with under 10 plays):
# median of 2016-17 to 2022-23, seasons with complete rows, by stat and play type.
NORMAL_LEFTOVER = {
    "POSS": {"Cut": 0.065, "Handoff": 0.065, "Isolation": 0.053, "Misc": 0.063, "OffRebound": 0.093,
             "OffScreen": 0.077, "PRBallHandler": 0.021, "PRRollman": 0.077, "Postup": 0.060,
             "Spotup": 0.031, "Transition": 0.029},
    "PTS":  {"Cut": 0.061, "Handoff": 0.065, "Isolation": 0.044, "Misc": 0.053, "OffRebound": 0.082,
             "OffScreen": 0.070, "PRBallHandler": 0.018, "PRRollman": 0.069, "Postup": 0.056,
             "Spotup": 0.026, "Transition": 0.027},
    "FGM":  {"Cut": 0.062, "Handoff": 0.066, "Isolation": 0.045, "Misc": 0.051, "OffRebound": 0.081,
             "OffScreen": 0.070, "PRBallHandler": 0.019, "PRRollman": 0.067, "Postup": 0.058,
             "Spotup": 0.027, "Transition": 0.028},
    "FGA":  {"Cut": 0.065, "Handoff": 0.066, "Isolation": 0.052, "Misc": 0.061, "OffRebound": 0.091,
             "OffScreen": 0.077, "PRBallHandler": 0.020, "PRRollman": 0.079, "Postup": 0.060,
             "Spotup": 0.030, "Transition": 0.029},
}


def one_row_play_types(df_pt: pd.DataFrame, key: str, team_games: pd.DataFrame) -> list[str]:
    """Play types where NBA.com returns only one team's row for most traded players: under 20% of
    the traded players with a row have rows for more than one team (29-85% in every play type from
    2013-14 to 2023-24). From 2024-25 on: spot-up and transition (0%), cut, putbacks and misc (0-13%),
    and roll and pop in 2025-26 (14%). Needs at least 5 traded players with a row."""
    traded = team_games.groupby(key).size().loc[lambda n: n > 1].index
    out = []
    for p, sub in df_pt[df_pt[key].isin(traded)].groupby("PLAY_TYPE"):
        rows = sub.groupby(key).size()
        if len(rows) >= 5 and (rows > 1).mean() < 0.2:
            out.append(p)
    return out


def _coverage(team_games: pd.DataFrame, team_tot: pd.DataFrame) -> pd.Series:
    """Share of each team's games that NBA.com's play-type data covers, by (TEAM_ID, PLAY_TYPE):
    the team's play-type GP / its games (about 0.96 since 2025-26, 1.0 before)."""
    team_gp = team_games.drop_duplicates("TEAM_ID").set_index("TEAM_ID")["TEAM_GP"]
    tt = team_tot.set_index(["TEAM_ID", "PLAY_TYPE"])["GP"]
    return (tt / tt.index.get_level_values(0).map(team_gp).values).clip(upper=1.0)


def _covered_games(team_games: pd.DataFrame, cov: pd.Series, key: str, pid, play_type: str,
                   teams=None) -> float:
    """A player's games in NBA.com's play-type data: his games with each team x that team's coverage
    (only the given teams, if any). NBA.com's own GP on a player's row counts only games where he
    had a play-type possession, so it undercounts low-minute players' games."""
    g = team_games[team_games[key] == pid]
    if teams is not None:
        g = g[g["TEAM_ID"].isin(teams)]
    return float(sum(r.GP * cov.get((r.TEAM_ID, play_type), 1.0) for r in g.itertuples()))


def estimate_missing_stints(df_pt: pd.DataFrame, key: str, team_games: pd.DataFrame,
                            team_tot: pd.DataFrame) -> pd.DataFrame:
    """
    Adds an estimated row for each team a traded player has no row for in a one-row play type.

    NBA.com returns the first team's row; if he had under 10 plays there, he has no row at all. A
    player with no row counts only if his first stint was too short to reach 10 plays at the league's
    rate (otherwise he just rarely runs this play type), and only for his later teams. A stint is
    estimated only if it is expected to reach 10 plays (his rate, or the league's for a player with
    no row), since NBA.com drops rows under 10 plays for everyone.
      A. His own rate (when he has a row): his counts per game in the rows NBA.com has, times his
         games for the missing team (games in NBA.com's data, see _covered_games).
      B. The team total: the team's count minus the players NBA.com lists for it, less the normal
         leftover from players under 10 plays (NORMAL_LEFTOVER), split among the team's missing
         players in proportion to A, or, for a player with no row, his minutes there x the league's
         plays per minute in this play type.
    The estimate is the average of A and B, or B alone for a player with no row. Done separately for
    POSS, PTS, FGM and FGA. Rates come from his biggest row, or the league average with no row.
    Backtest (2021-22 and 2022-23, keeping only the first team's row as NBA.com now does): see
    scripts/analysis/playtype_games_check.py --backtest.
    """
    types = one_row_play_types(df_pt, key, team_games)
    if not types:
        return df_pt
    cov = _coverage(team_games, team_tot)
    tt = team_tot.set_index(["TEAM_ID", "PLAY_TYPE"])
    traded = team_games.groupby(key).size().loc[lambda n: n > 1].index
    tg_traded = team_games[team_games[key].isin(traded)]
    rate_cols = [c for c in ("TOV_POSS_PCT", "SCORE_POSS_PCT", "FT_POSS_PCT", "SF_POSS_PCT",
                             "PLUSONE_POSS_PCT", "POSS_PCT") if c in df_pt.columns]

    new_rows = []
    for p in types:
        sub = df_pt[df_pt["PLAY_TYPE"] == p]
        # league plays per covered minute, from players' rows in this play type
        mins = sub.merge(team_games[[key, "TEAM_ID", "MIN"]], on=[key, "TEAM_ID"], how="inner")
        cov_min = (mins["MIN"] * [cov.get((t, p), 1.0) for t in mins["TEAM_ID"]]).sum()
        per_min = sub["POSS"].sum() / cov_min if cov_min > 0 else 0.0
        lg_rates = {c: (sub[c] * sub["POSS"]).sum() / sub["POSS"].sum() for c in rate_cols}

        miss = []
        for pid, g in tg_traded.groupby(key):
            rows = sub[sub[key] == pid]
            if rows.empty:
                # No row at all: count him only if his first stint was too short to reach NBA.com's
                # 10-play cutoff at the league's rate; otherwise he just rarely runs this play type.
                f = g.sort_values("FIRST_GAME_DATE").iloc[0]
                if per_min * f["MIN"] * cov.get((f["TEAM_ID"], p), 1.0) >= 10:
                    continue
                g = g[g["TEAM_ID"] != f["TEAM_ID"]]
            have = set(rows["TEAM_ID"])
            had = _covered_games(team_games, cov, key, pid, p, have) if len(rows) else 0.0
            base = rows.sort_values("POSS", ascending=False).iloc[0] if len(rows) else None
            for t in g[~g["TEAM_ID"].isin(have)].itertuples():
                c_t = cov.get((t.TEAM_ID, p), 1.0)
                r = {key: pid, "TEAM_ID": t.TEAM_ID, "TEAM_ABBREVIATION": t.TEAM_ABBREVIATION,
                     "PLAY_TYPE": p, "GP": t.GP * c_t}
                if base is not None:
                    r.update({c: base[c] for c in rate_cols})
                    r["PLAYER_NAME"] = base.get("PLAYER_NAME")
                    for c in _PT_SCALED_COLS:
                        r[f"A_{c}"] = rows[c].sum() / had * t.GP * c_t if had > 0 else 0.0
                    r["W"] = r["A_POSS"]
                else:
                    r.update(lg_rates)
                    r["W"] = per_min * t.MIN * c_t
                miss.append(r)
        if not miss:
            continue
        m = pd.DataFrame(miss)
        # Only stints expected to reach NBA.com's 10-play cutoff: shorter ones wouldn't have had a
        # row anyway, and the normal leftover already covers them.
        m = m[m["W"] >= 10].copy()
        if m.empty:
            continue
        listed = sub.groupby("TEAM_ID")[_PT_SCALED_COLS].sum()
        tot = tt.xs(p, level="PLAY_TYPE")[_PT_SCALED_COLS]
        left = tot.sub(listed.reindex(tot.index).fillna(0.0))
        w_team = m.groupby("TEAM_ID")["W"].transform("sum")
        for c in _PT_SCALED_COLS:
            pool = (left[c] - NORMAL_LEFTOVER[c].get(p, 0.0) * tot[c]).clip(lower=0.0)
            b = m["TEAM_ID"].map(pool).fillna(0.0) * m["W"] / w_team
            a = m[f"A_{c}"] if f"A_{c}" in m.columns else pd.Series(float("nan"), index=m.index)
            m[c] = ((a + b) / 2).where(a.notna(), b)
        m = m.drop(columns=[c for c in m.columns if c.startswith("A_")] + ["W"])
        m[EST_FLAG] = True
        new_rows.append(m)

    if not new_rows:
        return df_pt
    add = pd.concat(new_rows, ignore_index=True)
    print(f"[INFO] Play-type: estimated {len(add)} missing team stints for {add[key].nunique()} traded "
          f"players in {', '.join(types)} ({add['POSS'].sum():.0f} plays)")
    return pd.concat([df_pt.assign(**{EST_FLAG: False}), add], ignore_index=True)


def scale_playtypes_to_games(df_pt: pd.DataFrame, key: str, team_games: pd.DataFrame,
                             team_tot: pd.DataFrame) -> pd.DataFrame:
    """
    Fills games missing from NBA.com's play-type data (since 2025-26 each team has play-type data
    for 77-80 of its 82 games; before that, all of them).

    For each player x play type: factor = his games / his games in NBA.com's data, where games in
    the data are his games with each team x that team's coverage (_coverage). Applied to POSS, PTS,
    FGM and FGA. Only teams he has a row for count (a traded player's estimated stint is a row), so a
    row is never scaled up to cover another team. GP and rates stay as NBA.com reports them.
    """
    df = df_pt.copy()
    cov = _coverage(team_games, team_tot)
    factors = {}
    for (pid, p), rows in df.groupby([key, "PLAY_TYPE"]):
        teams = set(rows["TEAM_ID"])
        g = team_games[(team_games[key] == pid) & team_games["TEAM_ID"].isin(teams)]
        covered = _covered_games(team_games, cov, key, pid, p, teams)
        if covered > 0:
            factors[(pid, p)] = g["GP"].sum() / covered
    f = pd.Series([factors.get(k, 1.0) for k in zip(df[key], df["PLAY_TYPE"])], index=df.index)
    f = f.where(f > 1, 1.0)
    for c in _PT_SCALED_COLS:
        if c in df.columns:
            df[c] = df[c] * f
    n = int(df.loc[f > 1, key].nunique())
    print(f"[INFO] Play-type: scaled {n} players' rows up to games missing from NBA.com's data "
          f"(median factor {f[f > 1].median() if n else 1.0:.3f})")
    return df


def _aggregate_playtypes(df_pt: pd.DataFrame, key: str, available_stat_cols: list[str]) -> pd.DataFrame:
    """
    Traded players appear once per team per play type. Consolidate to one row
    per PLAYER_ID × PLAY_TYPE by summing counting stats and taking the dominant
    team's rates (highest POSS row wins for PPP, TOV_POSS_PCT, SCORE_POSS_PCT,
    PERCENTILE). PPP is then recalculated from the summed PTS/POSS totals.
    """
    count_cols = [c for c in available_stat_cols if c in _PT_COUNT_COLS]
    rate_cols  = [c for c in available_stat_cols if c not in _PT_COUNT_COLS]

    # Sort so dominant team (most POSS) is first — used for rate 'first' aggregation
    sort_col = "POSS" if "POSS" in df_pt.columns else key
    df_sorted = df_pt.sort_values(sort_col, ascending=False)

    agg: dict = {c: "sum" for c in count_cols}
    agg.update({c: "first" for c in rate_cols})

    df_agg = df_sorted.groupby([key, "PLAY_TYPE"], as_index=False).agg(agg)

    # Recalculate PPP from season totals if both columns are available
    if "PPP" in rate_cols and "PTS" in count_cols and "POSS" in count_cols:
        df_agg["PPP"] = (df_agg["PTS"] / df_agg["POSS"].replace(0, float("nan"))).round(3)

    multi_team_count = int((df_pt.groupby([key, "PLAY_TYPE"]).size() > 1).sum())
    if multi_team_count > 0:
        print(f"[INFO] Play-type: aggregated {multi_team_count} multi-team player×play_type rows into season totals")

    return df_agg


def pivot_playtypes_to_wide(df_pt: pd.DataFrame, key: str = "PLAYER_ID",
                            team_games: pd.DataFrame | None = None,
                            team_tot: pd.DataFrame | None = None) -> pd.DataFrame:
    """
    Convert long-format play-type DataFrame (one row per player × play_type)
    to wide format (one row per player, columns like nba_pt_iso__POSS).
    Multi-team players are aggregated to season totals before pivoting.
    Only columns in PT_STAT_COLS that exist in df_pt are included.
    """
    available_stat_cols = [c for c in PT_STAT_COLS if c in df_pt.columns]
    missing_stat_cols = [c for c in PT_STAT_COLS if c not in df_pt.columns]
    if missing_stat_cols:
        print(f"[WARN] play-type stat columns not found in raw data (may use different names): {missing_stat_cols}")

    est_share = None
    if team_games is not None and team_tot is not None and "GP" in df_pt.columns:
        df_pt = estimate_missing_stints(df_pt, key, team_games, team_tot)
        df_pt = scale_playtypes_to_games(df_pt, key, team_games, team_tot)
        if EST_FLAG in df_pt.columns:
            est = df_pt["POSS"].where(df_pt[EST_FLAG].fillna(False).astype(bool), 0.0)
            est_share = (est.groupby(df_pt[key]).sum() / df_pt.groupby(key)["POSS"].sum()).fillna(0.0)
    df_pt = _aggregate_playtypes(df_pt, key, available_stat_cols)

    frames = []
    for api_name, slug in PLAY_TYPE_PREFIX_MAP.items():
        sub = df_pt[df_pt["PLAY_TYPE"] == api_name][[key] + available_stat_cols].copy()
        sub = sub.rename(columns={c: f"nba_pt_{slug}__{c}" for c in available_stat_cols})
        frames.append(sub)

    df_wide = frames[0]
    for f in frames[1:]:
        df_wide = df_wide.merge(f, on=key, how="outer")

    # Share of the player's play-type plays that are estimated (missing team stints), 0 if none
    df_wide["nba_pt__EST_SHARE"] = (df_wide[key].map(est_share).fillna(0.0)
                                    if est_share is not None else 0.0)
    return df_wide


def _make_player_key(s: str) -> str:
    """Normalize a player name to a lookup key: accent-strip, lowercase, alphanumeric only.
    Mirrors make_key() in scripts/build_player_aliases.py."""
    if not s:
        return ""
    s = unicodedata.normalize("NFKD", str(s))
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    for bad, good in [("Ł", "L"), ("ł", "l"), ("Đ", "D"), ("đ", "d"),
                      ("Ø", "O"), ("ø", "o"), ("ß", "ss")]:
        s = s.replace(bad, good)
    return re.sub(r"[^a-z0-9]+", "", s.lower())


def load_pbp_alias_lookup(aliases_path: str) -> dict[str, str]:
    """Returns {source_key: player_key} for source='pbp' rows in player_aliases.csv.
    source_key is the pre-normalized PBP name; player_key is the canonical player key."""
    aliases = pd.read_csv(aliases_path)
    pbp = aliases[aliases["source"] == "pbp"]
    return dict(zip(pbp["source_key"].astype(str), pbp["player_key"].astype(str)))


def resolve_pbp_names(
    df_pbp: pd.DataFrame,
    staging_df: pd.DataFrame,
    pbp_lookup: dict[str, str],
) -> tuple[pd.DataFrame, list[str]]:
    """
    Add PLAYER_ID to a PBPStats DataFrame.

    Primary path: use EntityId directly (PBPStats EntityId == NBA.com PLAYER_ID).
    Fallback: name-based resolution via player_aliases.csv for any row with null EntityId.
    Returns (df_with_player_id, list_of_unmatched_names).
    """
    df_pbp = df_pbp.copy()

    if "EntityId" in df_pbp.columns:
        # EntityId is the NBA.com PLAYER_ID — use it directly, casting to Int64 to match trad data
        df_pbp["PLAYER_ID"] = pd.to_numeric(df_pbp["EntityId"], errors="coerce").astype("Int64")
        needs_name_resolve = df_pbp["PLAYER_ID"].isna()
    else:
        df_pbp["PLAYER_ID"] = pd.NA
        needs_name_resolve = pd.Series([True] * len(df_pbp), index=df_pbp.index)

    # Name-based fallback for any rows that still lack a PLAYER_ID
    if needs_name_resolve.any():
        df_fallback = df_pbp[needs_name_resolve].copy()
        df_fallback["_pbp_key"] = df_fallback["Name"].apply(
            lambda n: _make_player_key(str(n)) if pd.notna(n) else ""
        )
        df_fallback["_player_key"] = df_fallback["_pbp_key"].map(pbp_lookup)
        df_fallback["_player_key"] = df_fallback["_player_key"].fillna(df_fallback["_pbp_key"])

        staging_df = staging_df.copy()
        staging_df["_player_key"] = staging_df["Player"].apply(
            lambda n: _make_player_key(str(n)) if pd.notna(n) else ""
        )
        key_to_pid = (
            staging_df.dropna(subset=["PLAYER_ID"])
            .set_index("_player_key")["PLAYER_ID"]
            .to_dict()
        )
        df_fallback["PLAYER_ID"] = df_fallback["_player_key"].map(key_to_pid)
        df_fallback = df_fallback.drop(columns=["_pbp_key", "_player_key"])
        df_pbp.loc[needs_name_resolve, "PLAYER_ID"] = df_fallback["PLAYER_ID"]

    unmatched = (
        df_pbp[df_pbp["PLAYER_ID"].isna()]["Name"]
        .dropna()
        .unique()
        .tolist()
    )
    if unmatched:
        safe = [n.encode("ascii", errors="replace").decode("ascii") for n in unmatched[:10]]
        print(f"[WARN] PBPStats: {len(unmatched)} names could not be resolved to a PLAYER_ID: {safe}")

    return df_pbp, [str(n) for n in unmatched]


def load_prev_staging(season: str, season_type_slug: str) -> pd.DataFrame | None:
    prev_path = os.path.join("assets", "data", "staging", f"{season}__{season_type_slug}.parquet")
    if not os.path.exists(prev_path):
        return None
    try:
        return pd.read_parquet(prev_path)
    except Exception:
        return None


def carry_forward_columns_from_prev(
    *,
    current: pd.DataFrame,
    prev: pd.DataFrame | None,
    key: str,
    source_prefix: str,
    base_player_name_col: str = "Player",
) -> dict:
    """
    For a given source_prefix (e.g. 'nba_pass__'):
      - Find rows where current is missing ALL source columns for that player
      - If prev has values for those columns, fill them in (last observation carried forward)
      - Return a report dict
    """
    report = {
        "source_prefix": source_prefix,
        "missing_player_ids": [],
        "carried_forward_player_ids": [],
        "not_found_in_prev_player_ids": [],
        "carried_forward_count": 0,
        "missing_count": 0,
    }

    # Identify the source columns in current
    source_cols = [c for c in current.columns if c.startswith(source_prefix)]
    if not source_cols:
        # No columns to carry forward for this source (source not merged yet)
        return report

    # Ensure a carried-forward flag exists
    flag_col = f"{source_prefix}carried_forward"
    if flag_col not in current.columns:
        current[flag_col] = False

    # Missing in source == all source cols are NA for that row
    # (We only consider rows that have a PLAYER_ID)
    mask_has_id = current[key].notna()
    mask_missing_source = mask_has_id & current[source_cols].isna().all(axis=1)

    missing_ids = current.loc[mask_missing_source, key].astype(int).tolist()
    report["missing_player_ids"] = missing_ids
    report["missing_count"] = len(missing_ids)

    if not missing_ids or prev is None:
        # Nothing to do, or no previous snapshot available
        return report

    if key not in prev.columns:
        return report

    # Deduplicate prev on PLAYER_ID before indexing (guards against corrupt prior snapshots)
    prev_indexed = prev.drop_duplicates(subset=[key]).set_index(key, drop=False)

    carried = []
    not_found = []

    for pid in missing_ids:
        if pid not in prev_indexed.index:
            not_found.append(pid)
            continue

        prev_row = prev_indexed.loc[pid]

        # Fill each source column if it exists in prev
        any_filled = False
        for c in source_cols:
            if c in prev_indexed.columns:
                val = prev_row[c]
                if pd.notna(val):
                    current.loc[current[key] == pid, c] = val
                    any_filled = True

        if any_filled:
            current.loc[current[key] == pid, flag_col] = True
            carried.append(pid)
        else:
            not_found.append(pid)

    report["carried_forward_player_ids"] = carried
    report["not_found_in_prev_player_ids"] = not_found
    report["carried_forward_count"] = len(carried)

    return report


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True)
    parser.add_argument("--season-type", required=True)
    args = parser.parse_args()

    season = args.season
    season_type = args.season_type
    season_type_slug = "regular" if season_type == "Regular Season" else "playoffs"

    raw_dir = os.path.join("assets", "data", "raw", season, season_type_slug)
    path_trad = os.path.join(raw_dir, "nba_traditional_totals.parquet")
    path_pass = os.path.join(raw_dir, "nba_passing_totals.parquet")
    path_pt   = os.path.join(raw_dir, "nba_playtypes.parquet")
    path_pbp  = os.path.join(raw_dir, "nba_pbpstats.parquet")
    path_ctg  = os.path.join(raw_dir, "ctg_league_averages.json")

    if not os.path.exists(path_trad):
        raise FileNotFoundError(f"Missing REQUIRED raw file: {path_trad}. Run ingest first.")
    if not os.path.exists(path_pass):
        raise FileNotFoundError(f"Missing REQUIRED raw file: {path_pass}. Run ingest first.")
    if not os.path.exists(path_pt):
        raise FileNotFoundError(f"Missing REQUIRED raw file: {path_pt}. Run playtypes ingest first.")
    if not os.path.exists(path_pbp):
        raise FileNotFoundError(f"Missing REQUIRED raw file: {path_pbp}. Run pbpstats ingest first.")
    if not os.path.exists(path_ctg):
        raise FileNotFoundError(f"Missing REQUIRED raw file: {path_ctg}. Run ctg_league_avgs ingest first.")

    df_trad = pd.read_parquet(path_trad)
    df_pass = pd.read_parquet(path_pass)
    df_pt   = pd.read_parquet(path_pt)
    df_pbp  = pd.read_parquet(path_pbp)
    with open(path_ctg, encoding="utf-8") as f:
        ctg_data = json.load(f)
    ctg_values = ctg_data["values"]

    key = "PLAYER_ID"
    if key not in df_trad.columns:
        raise RuntimeError("Traditional file missing PLAYER_ID; cannot join.")
    if key not in df_pass.columns:
        raise RuntimeError(
            "Passing file missing PLAYER_ID; this usually means you pulled team-level passing data. "
            "Fix: ensure player_or_team='Player' in the passing ingestion."
        )
    if key not in df_pt.columns:
        raise RuntimeError(
            "Play-type file missing PLAYER_ID; this usually means player_or_team_abbreviation was not 'P'."
        )
    if "PLAY_TYPE" not in df_pt.columns:
        raise RuntimeError("Play-type file missing PLAY_TYPE column; was it assembled correctly?")
    if "Name" not in df_pbp.columns:
        raise RuntimeError("PBPStats file missing Name column; cannot perform name matching.")

    keep_cols = {key}

    # Prefix non-key columns to avoid collisions
    df_trad_p = prefix_except(df_trad, "nba_trad__", keep_cols)
    df_pass_p = prefix_except(df_pass, "nba_pass__", keep_cols)

    # Merge trad + pass (outer keeps anyone that appears in either table)
    df = df_trad_p.merge(df_pass_p, on=key, how="outer")

    # Pivot play-type data from long to wide and merge
    path_pt_team = os.path.join(raw_dir, "nba_playtypes_team.parquet")
    path_games = os.path.join(raw_dir, "nba_player_team_games.parquet")
    if not (os.path.exists(path_pt_team) and os.path.exists(path_games)):
        raise FileNotFoundError(f"Missing {path_pt_team} or {path_games}. Run playtypes ingest first.")
    df_pt_wide = pivot_playtypes_to_wide(df_pt, key=key, team_games=pd.read_parquet(path_games),
                                         team_tot=pd.read_parquet(path_pt_team))
    df = df.merge(df_pt_wide, on=key, how="outer")

    # Add metadata columns at front
    df.insert(0, "Season", season)
    df.insert(1, "SeasonType", season_type)

    # Add Player display name (from traditional)
    name_col = "nba_trad__PLAYER_NAME"
    df.insert(2, "Player", df[name_col] if name_col in df.columns else "")

    # ---- PBPStats name resolution + merge ----
    # Must happen after Player column is set (used for player_key → PLAYER_ID lookup)
    pbp_lookup = load_pbp_alias_lookup(ALIASES_PATH)
    df_pbp, unmatched_pbp = resolve_pbp_names(df_pbp, df, pbp_lookup)
    # Drop PBP rows that couldn't be resolved to a PLAYER_ID — they can't be joined
    df_pbp = df_pbp[df_pbp[key].notna()].copy()
    df_pbp_p = prefix_except(df_pbp, "pbp__", keep_cols)
    df = df.merge(df_pbp_p, on=key, how="outer")

    # ---- CTG league-average constants (same value for every player row) ----
    df["ctg__tov_pct"]       = ctg_values["tov_pct"]
    df["ctg__hc_pts_per_play"] = ctg_values["hc_pts_per_play"]
    df["ctg__hc_oreb_pct"]   = ctg_values["hc_oreb_pct"]
    df["ctg__pb_pts_per_play"] = ctg_values["pb_pts_per_play"]

    # ---- Carry-forward logic for missing players in Passing ----
    prev_stage = load_prev_staging(season, season_type_slug)
    carry_reports = []

    pass_report = carry_forward_columns_from_prev(
        current=df,
        prev=prev_stage,
        key=key,
        source_prefix="nba_pass__",
        base_player_name_col="Player",
    )
    carry_reports.append(pass_report)

    pt_report = carry_forward_columns_from_prev(
        current=df,
        prev=prev_stage,
        key=key,
        source_prefix="nba_pt_",
        base_player_name_col="Player",
    )
    carry_reports.append(pt_report)

    pbp_report = carry_forward_columns_from_prev(
        current=df,
        prev=prev_stage,
        key=key,
        source_prefix="pbp__",
        base_player_name_col="Player",
    )
    carry_reports.append(pbp_report)

    # ---- Write staging ----
    ensure_dir(os.path.join("assets", "data", "staging"))
    out_path = os.path.join("assets", "data", "staging", f"{season}__{season_type_slug}.parquet")
    atomic_write_parquet(df, out_path)

    # ---- Reports ----
    ensure_dir("reports")

    # Include readable player names for impacted IDs
    impacted = []
    if pass_report["missing_player_ids"]:
        tmp = df[df[key].isin(pass_report["missing_player_ids"])][[key, "Player"]].drop_duplicates()
        impacted = [
            {"PLAYER_ID": int(r[key]), "Player": str(r["Player"])}
            for _, r in tmp.iterrows()
        ]

    carry_forward_report = {
        "generated_at_utc": utc_now_iso(),
        "season": season,
        "season_type": season_type,
        "staging_path": out_path.replace("\\", "/"),
        "sources": carry_reports,
        "impacted_players": impacted,
        "pbp_unmatched_names": unmatched_pbp,
        "notes": "If a player is missing from a secondary table today, we carry forward their last available values from the previous staging snapshot.",
    }
    with open(os.path.join("reports", "carry_forward_report.json"), "w", encoding="utf-8") as f:
        json.dump(carry_forward_report, f, indent=2)

    # refresh_status.json (include carry-forward summary)
    status = {
        "last_refresh_utc": utc_now_iso(),
        "season": season,
        "season_type": season_type,
        "staging_path": out_path.replace("\\", "/"),
        "rows": int(df.shape[0]),
        "cols": int(df.shape[1]),
        "ok": True,
        "carry_forward": {
            "nba_pass__missing": pass_report["missing_count"],
            "nba_pass__carried_forward": pass_report["carried_forward_count"],
            "nba_pt__missing": pt_report["missing_count"],
            "nba_pt__carried_forward": pt_report["carried_forward_count"],
            "pbp__missing": pbp_report["missing_count"],
            "pbp__carried_forward": pbp_report["carried_forward_count"],
        },
    }
    with open(os.path.join("reports", "refresh_status.json"), "w", encoding="utf-8") as f:
        json.dump(status, f, indent=2)

    print(f"Wrote staging: {out_path} ({df.shape[0]} rows, {df.shape[1]} cols)")
    if pass_report["missing_count"] > 0:
        print(
            f"[INFO] Passing carry-forward: missing={pass_report['missing_count']} "
            f"carried_forward={pass_report['carried_forward_count']}"
        )
    if pt_report["missing_count"] > 0:
        print(
            f"[INFO] Play-type carry-forward: missing={pt_report['missing_count']} "
            f"carried_forward={pt_report['carried_forward_count']}"
        )
    if pbp_report["missing_count"] > 0:
        print(
            f"[INFO] PBPStats carry-forward: missing={pbp_report['missing_count']} "
            f"carried_forward={pbp_report['carried_forward_count']}"
        )
    if unmatched_pbp:
        print(f"[INFO] PBPStats unmatched names ({len(unmatched_pbp)}): see carry_forward_report.json")


if __name__ == "__main__":
    main()
