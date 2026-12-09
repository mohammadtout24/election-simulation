"""Import 2022 parliamentary blocs into election_members.bloc / bloc_note.

A bloc is NOT a party: an MP can sit in a party's bloc and stay independent,
so this never touches election_members.party.

Source: migrations/blocs_2022.csv (editable):
  bloc_2022_06_03  bloc on 3 June 2022, from the list the parliament's General
                   Secretariat sent to the presidency (published by almarkazia.com).
                   It includes Rami Fanj and Firas Salloum, who lost their seats in
                   November 2022; their replacements have only a bloc_note.
  bloc_note        later changes, with their date. Changes on which the sources
                   conflict were left out.

Re-run after import_from_excel.py, which rebuilds election_members. Usage:

    PYTHONIOENCODING=utf-8 python migrations/import_blocs_2022.py [--dry-run]
"""
import csv
import os
import sys

from sqlalchemy import create_engine, text

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from import_from_excel import DATABASE_URL  # noqa: E402
from import_parties import name_key  # noqa: E402

YEAR = 2022
CSV_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "blocs_2022.csv")


def main(dry_run: bool):
    with open(CSV_PATH, encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))

    engine = create_engine(DATABASE_URL, future=True)
    with engine.connect() as conn:
        members = conn.execute(text("""
            SELECT district_code, candidate_id, member FROM election_members WHERE year = :y
        """), {"y": YEAR}).all()
    by_name = {}
    for district, cid, member in members:
        by_name.setdefault((district, name_key(member)), []).append(cid)

    updates, problems = [], []
    for r in rows:
        ids = by_name.get((r["district_code"], name_key(r["member"])), [])
        if len(ids) != 1:
            problems.append(f"{r['district_code']} {r['member']} ({len(ids)} matches)")
            continue
        updates.append({"y": YEAR, "d": r["district_code"], "cid": ids[0],
                        "bloc": r["bloc_2022_06_03"].strip() or None, "note": r["bloc_note"].strip() or None})
    if problems:
        # Stop rather than import a partial list.
        print("NOT IMPORTED, rows that do not match exactly one candidate:")
        for p in problems:
            print("  -", p)
        sys.exit(1)

    if not dry_run:
        with engine.begin() as conn:
            conn.execute(text("ALTER TABLE election_members ADD COLUMN IF NOT EXISTS bloc TEXT"))
            conn.execute(text("ALTER TABLE election_members ADD COLUMN IF NOT EXISTS bloc_note TEXT"))
            conn.execute(text("UPDATE election_members SET bloc = NULL, bloc_note = NULL WHERE year = :y"), {"y": YEAR})
            conn.execute(text("""
                UPDATE election_members SET bloc = :bloc, bloc_note = :note
                WHERE year = :y AND district_code = :d AND candidate_id = :cid
            """), updates)
    print(f"{'OK (dry run)' if dry_run else 'IMPORTED'}: {sum(1 for u in updates if u['bloc'])} blocs, "
          f"{sum(1 for u in updates if u['note'])} notes")


if __name__ == "__main__":
    main("--dry-run" in sys.argv)
