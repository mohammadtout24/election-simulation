"""Import blank ballots and court corrections used by the seat calculation.

Creates and fills two tables. Neither is touched by import_from_excel.py:

election_blank_votes       blank ballots per district. The electoral law counts
                           them in both quotients (the decision below does too):
                             Q1 = (list votes + blanks) / seats
                             Q2 = (list votes + blanks - unqualified lists) / seats
election_list_corrections  votes a court added to or took from a list. They belong
                           to the list, not to any candidate.

Counting blanks: several physical pens can share one BALLOT PEN name, so a pen is
identified by every id column plus its own totals. For North2/2022 this gives
2,882 blanks and 144,641 counted ballots, exactly the figures in the decision.

North2/2022 is the result AFTER Constitutional Council decision 15/2022
(24 November 2022, https://www.cc.gov.lb), pages 51-54. It seated Faisal Karami
and Haidar Nasser instead of Rami Fanj and Firas Salloum. It also gave 16 votes to
lists that did not qualify, without saying which. They cancel out of Q2 and no list
is near Q1, so they are left out. Usage:

    PYTHONIOENCODING=utf-8 python migrations/import_ballot_data.py [--dry-run]
"""
import os
import sys

import pandas as pd
from sqlalchemy import create_engine, text

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from import_from_excel import (  # noqa: E402
    BASE_DIR, DATABASE_URL, canon_group, find_file, normalize_district_code, std_cols,
)

NUMBERS = ["ACTUAL VOTES", "BLANK VOTES", "INVALID", "NUMBER OF VOTERS"]
PEN_IDS = ["BALLOT PEN", "POLLING STATION", "POLLING NUMBER", "NEIGHBORHOOD", "VOTING PLACE", "COUNTY", "DISTRICT"]

SOURCE = "Constitutional Council decision 15/2022 (24 Nov 2022), pp. 51-54"
# Votes added to each qualified list (page 52, "الأصوات المضافة").
LIST_CORRECTIONS = {
    (2022, "North2"): {
        "الارادة الشعبية": 184, "إنقاذ وطن": 99, "للناس": 7,
        "لبنان لنا": 50, "انتفض.. للسيادة للعدالة": 22, "التغيير الحقيقي": 28,
    },
}
# Page 53 also takes 17 off the counted total ("الباقي المعول عليه") after
# correcting three pens, without changing any list. Blanks are the only part of
# that total that is not list votes, so the 17 is taken off them.
BLANK_CORRECTIONS = {(2022, "North2"): -17}


def list_key(name) -> str:
    """Compare list names regardless of number, spacing, or a doubled leading
    alef (the source spells this list "االارادة الشعبية")."""
    key = "".join(ch for ch in canon_group(name) if not ch.isdigit() and ch not in "()")
    while key.startswith("اا"):
        key = key[1:]
    return key


def count_blanks(folder: str, district: str) -> int:
    df = std_cols(pd.read_excel(find_file(folder, district, "_data")))
    numbers = [c for c in NUMBERS if c in df.columns]
    for c in numbers:
        df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0)
    ids = [c for c in PEN_IDS if c in df.columns]
    return int(df[ids + numbers].drop_duplicates()["BLANK VOTES"].sum())


def main(dry_run: bool):
    engine = create_engine(DATABASE_URL, future=True)
    blanks = []
    for year in (2018, 2022):
        year_dir = os.path.join(BASE_DIR, str(year))
        for raw in sorted(os.listdir(year_dir)):
            folder = os.path.join(year_dir, raw)
            if not os.path.isdir(folder) or raw.lower() == "results":
                continue
            district = normalize_district_code(raw)
            counted = count_blanks(folder, district)
            fix = BLANK_CORRECTIONS.get((year, district), 0)
            source = "Excel data file" + (f"; {fix:+d}: {SOURCE}" if fix else "")
            blanks.append({"y": year, "d": district, "b": counted + fix, "s": source})
            print(f"{year} {district}: {counted + fix} blank ballots" + (f" ({counted}{fix:+d})" if fix else ""))

    # Use each list's exact database name, and stop if any is not found.
    corrections = []
    with engine.connect() as conn:
        for (year, district), votes in LIST_CORRECTIONS.items():
            names = [r[0] for r in conn.execute(text("""
                SELECT DISTINCT COALESCE(original_group_name, group_name) FROM election_members
                WHERE year = :y AND district_code = :d
            """), {"y": year, "d": district}).all()]
            for name, n in votes.items():
                hits = [g for g in names if list_key(g) == list_key(name)]
                if len(hits) != 1:
                    sys.exit(f"NOT IMPORTED: {year} {district} list {name!r} matches {hits}")
                corrections.append({"y": year, "d": district, "g": hits[0], "v": n, "s": SOURCE})
                print(f"{year} {district}: {hits[0]} {n:+d} votes")

    if dry_run:
        print("Dry run: nothing written.")
        return
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS election_blank_votes (
                year INTEGER NOT NULL, district_code TEXT NOT NULL,
                blank_votes INTEGER NOT NULL, source TEXT,
                PRIMARY KEY (year, district_code))"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS election_list_corrections (
                year INTEGER NOT NULL, district_code TEXT NOT NULL,
                group_name TEXT NOT NULL, votes INTEGER NOT NULL, source TEXT,
                PRIMARY KEY (year, district_code, group_name))"""))
        conn.execute(text("DELETE FROM election_blank_votes"))
        conn.execute(text("DELETE FROM election_list_corrections"))
        conn.execute(text("INSERT INTO election_blank_votes VALUES (:y, :d, :b, :s)"), blanks)
        conn.execute(text("INSERT INTO election_list_corrections VALUES (:y, :d, :g, :v, :s)"), corrections)
    print(f"IMPORTED: {len(blanks)} blank-ballot rows, {len(corrections)} list corrections")


if __name__ == "__main__":
    main("--dry-run" in sys.argv)
