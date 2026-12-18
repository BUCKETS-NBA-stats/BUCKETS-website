import argparse
import json
import os
import re
import unicodedata
from datetime import datetime, timezone

import sys

import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate import config as calc_config            # noqa: E402
from scripts.calculate.volume_baseline import load_positions   # noqa: E402
from scripts.stage import refile_turnovers as rft               # noqa: E402
from scripts.stage import fill_playtypes as fp                 # noqa: E402
from scripts.stage import early_passing                         # noqa: E402
from scripts.stage import passer_dribble                        # noqa: E402
from scripts.stage import shot_distances                        # noqa: E402

ALIASES_PATH = os.path.join("mappings", "player_aliases.csv")

PLAY_TYPE_PREFIX_MAP = fp.API_TO_SLUG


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


PLAYTYPE_COUNTS = ["POSS", "PTS", "FGM", "FGA", "FGMX"]


def take_out_play_in(df_pt: pd.DataFrame, df_pt_team: pd.DataFrame, team_games: pd.DataFrame,
                     raw_dir: str, report: bool = False) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Take play-in games out of a playoff team's play types where NBA.com counts them (Portland, 2019-20:
    6 games against 5 in the playoffs). Each of the team's players keeps his playoff minutes / (playoff +
    play-in minutes) of his plays, points and shots; the team keeps the same share of its own. Rates are
    unchanged. Teams whose play types show only their playoff games are left as they are.
    """
    path = os.path.join(raw_dir, "nba_play_in_minutes.parquet")
    if not os.path.exists(path):
        raise FileNotFoundError(f"Missing {path}. Run scripts/ingest/nba_opponents.py first.")
    play_in = pd.read_parquet(path)
    po_games = team_games.groupby("TEAM_ABBREVIATION")["TEAM_GP"].max()
    pt_games = df_pt_team.groupby("TEAM_ABBREVIATION")["GP"].max()
    teams = sorted(t for t in pt_games.index
                   if pt_games[t] > po_games.get(t, pt_games[t]) and t in set(play_in["TEAM"]))
    if not teams:
        return df_pt, df_pt_team
    po_min = team_games.groupby(["PLAYER_ID", "TEAM_ABBREVIATION"])["MIN"].sum()
    pi_min = play_in.groupby(["PLAYER_ID", "TEAM"])["MIN"].sum()
    df_pt = df_pt.astype({c: float for c in PLAYTYPE_COUNTS})
    df_pt_team = df_pt_team.astype({c: float for c in PLAYTYPE_COUNTS})
    for t in teams:
        rows = df_pt["TEAM_ABBREVIATION"] == t
        ids = df_pt.loc[rows, "PLAYER_ID"]
        po = pd.Series([po_min.get((i, t), 0.0) for i in ids], index=ids.index)
        pi = pd.Series([pi_min.get((i, t), 0.0) for i in ids], index=ids.index)
        share = (po / (po + pi)).where(po + pi > 0, 1.0)
        df_pt.loc[rows, PLAYTYPE_COUNTS] = df_pt.loc[rows, PLAYTYPE_COUNTS].mul(share, axis=0)
        t_po = po_min.xs(t, level=1).sum()
        t_pi = pi_min.xs(t, level=1).sum() if t in pi_min.index.get_level_values(1) else 0.0
        trows = df_pt_team["TEAM_ABBREVIATION"] == t
        df_pt_team.loc[trows, PLAYTYPE_COUNTS] = df_pt_team.loc[trows, PLAYTYPE_COUNTS] * (t_po / (t_po + t_pi))
        df_pt_team.loc[trows, "GP"] = po_games[t]
        po_gp = team_games.groupby(["PLAYER_ID", "TEAM_ABBREVIATION"])["GP"].sum()
        df_pt.loc[rows, "GP"] = [min(g, po_gp.get((i, t), g)) for i, g in zip(ids, df_pt.loc[rows, "GP"])]
        if report:
            print(f"[INFO] Play-type: took {t}'s play-in games out ({t_pi:.0f} of {t_po + t_pi:.0f} minutes)")
    return df_pt, df_pt_team


def early_inputs(df_trad: pd.DataFrame, raw_dir: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Seasons before TRACKING_FIRST_SEASON: no NBA.com passing tracking or play types. The passing
    frame holds only who played (its tracking columns don't exist); play types all come from the
    Synergy archive in the fill (FILL_SYNERGY "full"), so NBA.com's play-type rows are empty."""
    df_pass = df_trad[["PLAYER_ID", "PLAYER_NAME", "TEAM_ID", "TEAM_ABBREVIATION"]].copy()
    cols = ["SEASON_ID", "PLAYER_ID", "PLAYER_NAME", "TEAM_ID", "TEAM_ABBREVIATION", "TEAM_NAME", "PLAY_TYPE",
            "TYPE_GROUPING", "PERCENTILE", "GP", "POSS_PCT", "PPP", "FG_PCT", "FT_POSS_PCT", "TOV_POSS_PCT",
            "SF_POSS_PCT", "PLUSONE_POSS_PCT", "SCORE_POSS_PCT", "EFG_PCT", "POSS", "PTS", "FGM", "FGA", "FGMX"]
    df_pt = pd.DataFrame({c: pd.Series(dtype="float64") for c in cols})
    df_pt = df_pt.astype({"PLAYER_ID": "int64", "TEAM_ID": "int64", "PLAYER_NAME": "object",
                          "TEAM_ABBREVIATION": "object", "PLAY_TYPE": "object"})
    return df_pass, df_pt


def early_team_totals(raw_dir: str) -> pd.DataFrame:
    """Team play-type totals before TRACKING_FIRST_SEASON: Synergy's player rows summed by team and play
    type (Synergy lists every player with a play). GP is the team's games in Synergy's data, so the fill
    scales the totals up for games the archive is missing (2005-06 to 2009-10)."""
    s = fp.synergy_rows(raw_dir)
    t = s.groupby(["TEAM_ID", "PLAY_TYPE"], as_index=False)[["POSS", "PTS", "FGA", "FGM", "FG3M", "TOV"]].sum()
    team = pd.read_parquet(os.path.join(raw_dir, "synergy_playtypes_team.parquet"))
    # The playoff files have only the transition team file, with the same games count
    gp_type = "Overall" if (team["PLAY_TYPE"] == "Overall").any() else "Transition"
    gp = team[team["PLAY_TYPE"] == gp_type].groupby("TEAM_ID")["GP"].max()
    t["GP"] = t["TEAM_ID"].map(gp)
    t["EFG_PCT"] = ((t["FGM"] + 0.5 * t["FG3M"]) / t["FGA"].where(t["FGA"] > 0)).fillna(0.0)
    t["TOV_POSS_PCT"] = (t["TOV"] / t["POSS"].where(t["POSS"] > 0)).fillna(0.0)
    return t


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
    early = season < calc_config.TRACKING_FIRST_SEASON   # no camera tracking: Synergy play types, no passing
    if not early and not os.path.exists(path_pass):
        raise FileNotFoundError(f"Missing REQUIRED raw file: {path_pass}. Run ingest first.")
    if not early and not os.path.exists(path_pt):
        raise FileNotFoundError(f"Missing REQUIRED raw file: {path_pt}. Run playtypes ingest first.")
    if not os.path.exists(path_pbp):
        raise FileNotFoundError(f"Missing REQUIRED raw file: {path_pbp}. Run pbpstats ingest first.")
    if not os.path.exists(path_ctg):
        raise FileNotFoundError(f"Missing REQUIRED raw file: {path_ctg}. Run ctg_league_avgs ingest first.")

    df_trad = pd.read_parquet(path_trad)
    if early:
        df_pass, df_pt = early_inputs(df_trad, raw_dir)
    else:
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

    path_pt_team = os.path.join(raw_dir, "nba_playtypes_team.parquet")
    path_games = os.path.join(raw_dir, "nba_player_team_games.parquet")
    path_pos = os.path.join(raw_dir, "bbref_positions.parquet")
    for pth in ((path_games,) if early else (path_pt_team, path_games)):
        if not os.path.exists(pth):
            raise FileNotFoundError(f"Missing {pth}. Run playtypes ingest first.")
    team_games = pd.read_parquet(path_games)
    df_pt_team = early_team_totals(raw_dir) if early else pd.read_parquet(path_pt_team)
    # NBA.com's play-type data occasionally files a player under another ID than its box score
    # (Milos Teodosic, 2017-18 and 2018-19): match those by name
    known_ids = set(df_trad[key])
    odd = df_pt[~df_pt[key].isin(known_ids)][[key, "PLAYER_NAME"]].drop_duplicates()
    by_name = df_trad.drop_duplicates(key).assign(_n=lambda d: d["PLAYER_NAME"].map(_make_player_key))
    by_name = by_name.drop_duplicates("_n", keep=False).set_index("_n")[key]
    remap = {r[0]: by_name.get(_make_player_key(r[1])) for r in odd.itertuples(index=False)}
    remap = {a: b for a, b in remap.items() if b is not None and not pd.isna(b)}
    if remap:
        df_pt = df_pt.assign(**{key: df_pt[key].replace(remap)})
        print(f"[INFO] Play-type: matched {len(remap)} play-type player IDs to box-score IDs by name: {remap}")
    def seen_filter(rows: pd.DataFrame) -> pd.DataFrame:
        """Rows listed on an earlier day get the same ID matches as today's (and, in the playoffs, the
        same play-in treatment)."""
        rows = rows.assign(**{key: rows[key].replace(remap)}) if remap else rows
        return playoff_rows(rows) if season_type_slug == "playoffs" and not early else rows

    if season_type_slug == "playoffs" and not early:   # NBA.com play types (none before 2013-14)
        # NBA.com's playoff play types include play-in games (2019-20 and 2020-21): keep the teams that
        # played a playoff game, and the players in the playoff box score (Zach Collins, 2019-20, played
        # only Portland's play-in game). The same goes for rows listed on an earlier day.
        teams = set(team_games["TEAM_ABBREVIATION"])
        pt_team_listed = df_pt_team

        def playoff_rows(rows: pd.DataFrame, report: bool = False) -> pd.DataFrame:
            out = ~rows["TEAM_ABBREVIATION"].isin(teams) | ~rows[key].isin(known_ids)
            if report and out.any():
                print(f"[INFO] Play-type: dropped {int(out.sum())} play-in rows for "
                      f"{rows.loc[out, key].nunique()} players")
            return take_out_play_in(rows[~out], pt_team_listed, team_games, raw_dir, report)[0]

        df_pt = playoff_rows(df_pt, report=True)
        df_pt_team = take_out_play_in(df_pt.iloc[:0], df_pt_team[df_pt_team["TEAM_ABBREVIATION"].isin(teams)],
                                      team_games, raw_dir)[1]
    if "FGA" not in team_games.columns:
        raise RuntimeError(f"{path_games} has no box score; rerun scripts/ingest/nba_playtypes.py")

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

    # ---- Play types: every player x play type filled so they add up to his box score ----
    # (scripts/stage/fill_playtypes.py; needs his possessions from PBPStats)
    off_poss = df_pbp.drop_duplicates(key).set_index(key)["OffPoss"]
    off_poss.index = off_poss.index.astype("int64")
    positions = load_positions(path_pos) if os.path.exists(path_pos) else pd.Series(dtype=float)
    if positions.empty:
        print(f"[WARN] Missing {path_pos}; expected play-type rates use the league rate for everyone")
    staging_dir = os.path.join("assets", "data", "staging")
    cells = fp.fill_season(df_pt, df_pt_team, team_games, off_poss, positions,
                           calc_config.fill_config(), season, raw_dir, staging_dir, season_type_slug,
                           seen_filter=seen_filter)
    if rft.applies(season):
        # Synergy's archive filed more turnovers as Misc than today's scorekeeping: re-file to catch plays
        cells, ri = rft.refile(cells, df, season, season_type_slug)
        print(f"[OK] Re-filed {ri['moved']:,.0f} turnovers from {'/'.join(ri['donors'])} to catch plays "
              f"(level {ri['level']:.3f}, play mix {ri['mix']:.3f}; catch rate {ri['catch_rate'][0]:.4f} -> "
              f"{ri['catch_rate'][1]:.4f}; {ri['capped']} players gave all their donor turnovers)")
    ensure_dir(staging_dir)
    atomic_write_parquet(cells, os.path.join(staging_dir, f"{season}__{season_type_slug}__playtypes.parquet"))
    df = df.merge(fp.to_wide(cells, df_pt), on=key, how="outer")
    # Made free throws in no play type (technicals): in his On-ball points, not in points created
    sft = fp.special_ft(os.path.join(raw_dir, "nba_pbp_special_ft.parquet"), calc_config.FILL_FT_OUTSIDE)
    df["nba_ft__OUTSIDE_FTM"] = df[key].map(sft.groupby(key)["FTM"].sum()).fillna(0.0)

    # ---- Assisted points by passer from the play-by-play: all, on shots without a dribble word, and
    #      within one dribble at an average arena (scripts/stage/passer_dribble.py; build_season Phase 3a) ----
    path_shots = os.path.join(raw_dir, "nba_pbp_shots.parquet")
    path_games = os.path.join(raw_dir, "nba_games.parquet")
    if os.path.exists(path_shots):
        games = pd.read_parquet(path_games) if os.path.exists(path_games) else None
        if games is None:
            print(f"[WARN] Missing {path_games}; passers' shares within one dribble aren't corrected for arenas")
        by, _ = passer_dribble.passer_counts(pd.read_parquet(path_shots), games)
        df["pbp_ast__PTS"] = df[key].map(by["pts"]).fillna(0.0)
        df["pbp_ast__PLAIN_PTS"] = df[key].map(by["plain"]).fillna(0.0)
        df["pbp_ast__ADJ_PLAIN_PTS"] = df[key].map(by["plain_adj"]).fillna(0.0)
    else:
        print(f"[WARN] Missing {path_shots}; every passer gets the league share of assisted points within one dribble")

    # ---- And-ones after his assists (play-by-play): trips and free throws made (build_season Phase 3a,
    #      free throws in passing) ----
    path_pft = os.path.join(raw_dir, "nba_pbp_passing_ft.parquet")
    if os.path.exists(path_pft):
        pft = pd.read_parquet(path_pft).groupby("PLAYER_ID")[["and1", "and1_ftm"]].sum()
        df["pbp_ast__AND1"] = df[key].map(pft["and1"]).fillna(0.0)
        df["pbp_ast__AND1_FTM"] = df[key].map(pft["and1_ftm"]).fillna(0.0)
    else:
        print(f"[WARN] Missing {path_pft}; no passer is credited with and-ones")
        df["pbp_ast__AND1"] = 0.0
        df["pbp_ast__AND1_FTM"] = 0.0

    # ---- Before camera tracking: his passing plays estimated from the play-by-play and the Synergy archive
    #      (scripts/stage/early_passing.py): shots after his passes and fouled passes ----
    if early:
        box = pd.DataFrame({"PLAYER_ID": df_trad[key].astype("int64"), "AST": df_trad["AST"], "FGA": df_trad["FGA"]})
        inp = early_passing.passer_inputs(season, box, season_type_slug)
        est = early_passing.estimate(inp, season, slug=season_type_slug)
        df["early__CHANCES"] = df[key].map(est["CHANCES"]).fillna(0.0)
        df["early__FOULED"] = df[key].map(est["FOULED"]).fillna(0.0)
        df["early__ONBALL_SHOTS"] = df[key].map(inp["ob_fga"]).fillna(0.0)
        print(f"[INFO] Early passing: {est['CHANCES'].sum():,.0f} shots after passes, {est['FOULED'].sum():,.0f} "
              f"fouled passes (estimated)")

    # ---- Shot zones (NBA.com play-by-play; shot chart for older play-by-play) and shot kinds
    #      (NBA.com tracking), per player. Shot kinds carry forward from the previous staging if missing. ----
    if os.path.exists(path_shots):
        path_chart = os.path.join(raw_dir, "nba_shot_chart.parquet")
        chart = pd.read_parquet(path_chart) if os.path.exists(path_chart) else None
        zones, zinfo = shot_distances.player_zones(pd.read_parquet(path_shots), chart, season)
        if zinfo["chart_seasons_shots"] and zinfo["from_chart"] < 0.99 * zinfo["chart_seasons_shots"]:
            print(f"[WARN] Shot zones: only {zinfo['from_chart']} of {zinfo['chart_seasons_shots']} shots have the "
                  f"shot chart's distance (run scripts/ingest/nba_shot_chart.py)")
        new = pd.DataFrame({(f"nba_desc__{c[1:]}" if c.startswith("D") else f"nba_zone__{c}"):
                            df[key].map(zones[c]) for c in zones.columns}, index=df.index)
        df = pd.concat([df, new], axis=1)
    else:
        print(f"[WARN] Missing {path_shots}; no shot zones")
    path_kinds = os.path.join(raw_dir, "nba_tracking_shot_kinds.parquet")
    if os.path.exists(path_kinds):
        kinds = pd.read_parquet(path_kinds)
        df = df.merge(prefix_except(kinds, "nba_trk__", keep_cols), on=key, how="left")
    else:
        print(f"[WARN] Missing {path_kinds}; shot kinds carry forward from the previous staging")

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

    for prefix in ("nba_trk__",):
        if prev_stage is not None and not any(c.startswith(prefix) for c in df.columns):
            # File missing today: add the columns empty so every player carries forward
            for c in prev_stage.columns:
                if c.startswith(prefix) and not c.endswith("carried_forward"):
                    df[c] = float("nan")
        carry_reports.append(carry_forward_columns_from_prev(
            current=df, prev=prev_stage, key=key, source_prefix=prefix, base_player_name_col="Player",
        ))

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
