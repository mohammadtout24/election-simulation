"""Replace the party "مستقل" (independent) with one label per camp:

    مستقل/سيادي   independent in the Sovereignty camp (stored camp 14 آذار)
    مستقل/ممانعة  independent in the Pro-resistance camp (8 آذار)
    مستقل/حيادي   independent in no camp (neutral)

Both years, winners and losing candidates. Re-running it after a camp change
moves each independent to the label of their current camp.

Run it last: after import_parties.py, import_camps.py and
import_winners_2022.py (those write "مستقل" again). Usage:

    PYTHONIOENCODING=utf-8 python migrations/split_independents.py [--dry-run]
"""
import os
import sys

from sqlalchemy import create_engine, text

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from import_from_excel import DATABASE_URL  # noqa: E402

INDEPENDENT = "مستقل"
BY_CAMP = {"14 آذار": "مستقل/سيادي", "8 آذار": "مستقل/ممانعة", None: "مستقل/حيادي"}
LABELS = [INDEPENDENT, *BY_CAMP.values()]


def main(dry_run):
    engine = create_engine(DATABASE_URL, future=True)
    with engine.begin() as conn:
        rows = conn.execute(text("""
            SELECT year, camp, party, COUNT(*) FROM election_members
            WHERE party = ANY(:labels) GROUP BY year, camp, party ORDER BY year, camp
        """), {"labels": LABELS}).all()
        for year, camp, party, n in rows:
            new = BY_CAMP.get(camp, BY_CAMP[None])
            if party != new:
                print(f"{year} camp {camp or 'neutral'}: {n} x {party} -> {new}")
        if not dry_run:
            conn.execute(text("""
                UPDATE election_members SET party = CASE camp
                    WHEN '14 آذار' THEN :sov WHEN '8 آذار' THEN :res ELSE :neutral END
                WHERE party = ANY(:labels)
            """), {"labels": LABELS, "sov": BY_CAMP["14 آذار"], "res": BY_CAMP["8 آذار"],
                   "neutral": BY_CAMP[None]})
        totals = conn.execute(text("""
            SELECT year, party, COUNT(*), SUM(CASE WHEN is_winner THEN 1 ELSE 0 END)
            FROM election_members WHERE party = ANY(:labels) GROUP BY year, party ORDER BY year, party
        """), {"labels": LABELS}).all()
    for year, party, n, won in totals:
        print(f"{year} {party}: {n} candidates, {won} winners{' (before, dry run)' if dry_run else ''}")


if __name__ == "__main__":
    main("--dry-run" in sys.argv)
