"""Set the party and camp of every 2022 winner from the reviewed list
migrations/data/winners_2022.xlsx (columns: name, camp, party).

Camps in the file: "Sovereignty" (stored as 14 آذار), "Pro-resistance"
(8 آذار) and "neutral" (stored as no camp). Parties are the blocs the MPs sit
in today. A party cell that is not a party ("متوفي", deceased) leaves the
current party as it is.

Run it after import_parties.py and import_camps.py, which would otherwise
overwrite these values. It then runs split_independents.py, so "مستقل" in the
file becomes مستقل/سيادي, مستقل/ممانعة or مستقل/حيادي by camp. Losing
candidates are not touched here. Usage:

    PYTHONIOENCODING=utf-8 python migrations/import_winners_2022.py [--dry-run]
"""
import os
import sys
import unicodedata

import openpyxl
from sqlalchemy import create_engine, text

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import import_parties as P  # noqa: E402

YEAR = 2022
SOURCE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "winners_2022.xlsx")
CAMPS = {"sovereignty": "14 آذار", "pro-resistance": "8 آذار", "neutral": None}
NOT_A_PARTY = {"متوفي"}
BASIS = "winners_list"  # app.py shows it as "from the reviewed 2022 winners list"


def key(name):
    # the database writes some letters as two code points (e.g. و + hamza for ؤ)
    return P.name_key(unicodedata.normalize("NFC", name or ""))


def main(dry_run):
    ws = openpyxl.load_workbook(SOURCE, read_only=True).active
    wanted = {}
    for name, camp, party in ws.iter_rows(min_row=2, values_only=True):
        if not name:
            continue
        camp_key = str(camp or "").strip().lower()
        if camp_key not in CAMPS:
            sys.exit(f"Unknown camp {camp!r} for {name}")
        party = P.clean(party)
        wanted[key(name)] = (name, CAMPS[camp_key], None if party in NOT_A_PARTY or not party else party)

    engine = create_engine(P.DATABASE_URL, future=True)
    with engine.connect() as conn:
        winners = conn.execute(text("""
            SELECT candidate_id, member, district_code, party, camp FROM election_members
            WHERE year = :y AND is_winner
        """), {"y": YEAR}).all()
    by_key = {key(w.member): w for w in winners}
    missing = [n for k, (n, _, _) in wanted.items() if k not in by_key]
    not_listed = [w.member for k, w in by_key.items() if k not in wanted]
    if missing or not_listed or len(by_key) != len(winners):
        sys.exit(f"Names do not match. Not a {YEAR} winner: {missing}; winners not in the file: {not_listed}")

    updates, changed = [], 0
    for k, (name, camp, party) in wanted.items():
        w = by_key[k]
        new_party = party or w.party
        # "مستقل" in the file and a split label in the database are the same thing
        same_party = new_party == w.party or (new_party == "مستقل" and str(w.party).startswith("مستقل/"))
        if not same_party or camp != w.camp:
            changed += 1
            print(f"{w.district_code} {w.member}: party {w.party} -> {new_party}; camp {w.camp} -> {camp}")
        updates.append({"cid": w.candidate_id, "party": new_party, "camp": camp,
                        "basis": BASIS if camp else None})

    if not dry_run:
        with engine.begin() as conn:
            conn.execute(text("""
                UPDATE election_members SET party = :party, camp = :camp, camp_basis = :basis
                WHERE year = :y AND candidate_id = :cid
            """), [{**u, "y": YEAR} for u in updates])
    counts = {}
    for u in updates:
        counts[u["camp"] or "neutral"] = counts.get(u["camp"] or "neutral", 0) + 1
    print(f"{len(updates)} winners, {changed} changed{' (dry run)' if dry_run else ''} | {counts}")
    if not dry_run:
        import split_independents
        split_independents.main(dry_run=False)


if __name__ == "__main__":
    main("--dry-run" in sys.argv)
