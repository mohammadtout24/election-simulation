"""Write two Excel files for 2022: winners and all candidates, with
candidate name, 8 / 14 March camp and political party.

Parties are computed the way migrations/import_parties.py sets them (Excel
files plus PARTY_CORRECTIONS), so this does not depend on any later change to
the party column. Camps come from election_members.camp
(migrations/import_camps.py). Usage:

    PYTHONIOENCODING=utf-8 python exports/make_2022_camps.py
"""
import os
import re
import sys
import unicodedata

from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from sqlalchemy import create_engine, text

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "migrations"))
import import_parties as P  # noqa: E402

YEAR = "2022"
SOV, RES, NEITHER = "Sovereignty", "Pro-resistance", "Neither"
CAMP_NAME = {"14 آذار": SOV, "8 آذار": RES}  # 14 March = sovereignty, 8 March = pro-resistance
FILL = {RES: "FFE0B2", SOV: "BBDEFB", NEITHER: "EEEEEE"}

# 2022 winners placed by the user (review of 8 December 2026). These apply to
# the Excel files only and win over election_members.camp.
WINNER_CAMP = {
    "سينتيا فادي زرازير": SOV,
    "ابراهيم حسن منيمنه": SOV,
    "بوليت سيراكان ياغوبيان": SOV,
    "فؤاد مصطفى مخزومي": SOV,
    "مارك بهجات ضو": SOV,
    "نجاة خطار عون": SOV,
    "وضاح ابراهيم صادق الصادق": SOV,
    "حليمه ابراهيم القعقور": RES,
    "اديب جرجس عبد المسيح": SOV,
    "عبد الكريم محمد كباره": RES,
    "فراس اسماعيل حمدان": SOV,
    "الياس فارس جراده": RES,
    "ميشال شوقي الدويهي": SOV,
    "ملحم اميل خلف": SOV,
}
INDEPENDENT = "مستقل"

# 2022 winners whose party has changed since the election (user's review,
# 8 December 2026). Excel files only; their camp is kept.
WINNER_PARTY = {
    # left the FPM in 2024; independents
    "سيمون فريد ابي رميا": INDEPENDENT,
    "ابراهيم يوسف كنعان": INDEPENDENT,
    "الياس نقولا بوصعب": INDEPENDENT,
    "الان جوزف عون": INDEPENDENT,
    # joined the Kataeb parliamentary bloc on 7 May 2026 (annahar.com, mtv.com.lb)
    "اديب جرجس عبد المسيح": "مقرب من حزب الكتائب اللبنانية",
    # linked to the Future Movement, which did not run in 2022 (user's sources)
    "عبد الكريم محمد كباره": "تيار المستقبل (سابقاً)",
}


def nfc(name):
    # the database writes some letters as two code points (e.g. و + hamza for ؤ)
    return unicodedata.normalize("NFC", name or "")


WINNER_CAMP = {nfc(k): v for k, v in WINNER_CAMP.items()}
WINNER_PARTY = {nfc(k): v for k, v in WINNER_PARTY.items()}


def party_family(party):
    """Parent party: strips "(سابقاً)" and "مقرب من / مدعوم من", as app.py does."""
    name = re.sub(r"\s*\(سابقاً\)\s*$", "", str(party or "")).strip()
    return re.sub(r"^(مقرب من|مدعوم من)\s+", "", name).strip()


def parties_from_files(engine):
    """{candidate_id: party or None}, as import_parties.py would store them."""
    out = {}
    year_dir = os.path.join(P.BASE_DIR, YEAR)
    for raw in sorted(os.listdir(year_dir)):
        folder = os.path.join(year_dir, raw)
        if not os.path.isdir(folder) or raw.lower() == "results":
            continue
        district = P.normalize_district_code(raw)
        rows, _ = P.load_parties(folder, district)
        with engine.connect() as conn:
            members = conn.execute(text("""
                SELECT candidate_id, member, COALESCE(original_group_name, group_name)
                FROM election_members WHERE year = :y AND district_code = :d
            """), {"y": int(YEAR), "d": district}).all()
        by_name = {}
        for cid, member, grp in members:
            out[cid] = None
            by_name.setdefault(P.name_key(member), []).append((cid, P.canon_group(grp), member, district))
        for key, grp, party in rows or []:
            cands = by_name.get(key, [])
            if len(cands) > 1:
                cands = [c for c in cands if c[1] == grp]
            if len(cands) == 1:
                out[cands[0][0]] = party
        for cid, _, member, d in (c for v in by_name.values() for c in v):
            fix = P.PARTY_CORRECTIONS.get(YEAR, {}).get(member)
            if fix and fix[0] == d and out[cid] == fix[1]:
                out[cid] = fix[2]
    return out


def camp_label(member, camp, winner):
    # Anyone not placed in a camp (party in neither camp, independent not
    # placed, or no party) is shown as neither.
    if winner and nfc(member) in WINNER_CAMP:
        return WINNER_CAMP[nfc(member)]
    return CAMP_NAME.get(camp, NEITHER)


def ordered(rows):
    """Placed candidates first, then all the "Neither" ones. In each part,
    party blocs from biggest to smallest (seats won, then candidates; a party
    and those close to it count as one bloc), then independents and no party.
    Former members ("(سابقاً)") are listed after their old party's bloc but do
    not count in its size, unless the party has no current members (the
    ex-Future MPs). Within a bloc, district and list order is kept."""
    current, former = {}, {}
    for name, camp, party, won in rows:
        fam = party_family(party)
        count = former if str(party or "").endswith("(سابقاً)") else current
        seats, cands = count.get(fam, (0, 0))
        count[fam] = (seats + int(bool(won)), cands + 1)
    size = {fam: current.get(fam) or former[fam] for fam in set(current) | set(former)}

    def key(r):
        fam = party_family(r[2])
        independent = fam in ("", INDEPENDENT)
        return (r[1] == NEITHER, independent, -size[fam][0], -size[fam][1], fam,
                r[1] != SOV, str(r[2] or "").endswith("(سابقاً)"), r[2] != fam)
    return sorted(rows, key=key)


def write(path, title, rows):
    wb = Workbook()
    ws = wb.active
    ws.title = title
    ws.sheet_view.rightToLeft = True
    ws.append(["اسم المرشح", "Sovereignty / Pro-resistance", "الحزب السياسي"])
    for cell in ws[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="5E35B1")
        cell.alignment = Alignment(horizontal="center")
    for name, camp, party in rows:
        ws.append([name, camp, party or ""])
        ws.cell(ws.max_row, 2).fill = PatternFill("solid", fgColor=FILL[camp])
        ws.cell(ws.max_row, 2).alignment = Alignment(horizontal="center")
    ws.column_dimensions["A"].width = 38
    ws.column_dimensions["B"].width = 27
    ws.column_dimensions["C"].width = 34
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = ws.dimensions
    wb.save(path)


def main():
    engine = create_engine(P.DATABASE_URL, future=True)
    party = parties_from_files(engine)
    with engine.connect() as conn:
        data = conn.execute(text("""
            SELECT candidate_id, member, camp, is_winner FROM election_members
            WHERE year = :y ORDER BY district_code, COALESCE(original_group_name, group_name), member
        """), {"y": int(YEAR)}).all()
    rows = [(m, camp_label(m, camp, w), WINNER_PARTY.get(nfc(m), party.get(cid)) if w else party.get(cid), w)
            for cid, m, camp, w in data]
    used = {nfc(r[0]) for r in rows if r[3]}
    missing = [m for m in [*WINNER_CAMP, *WINNER_PARTY] if m not in used]
    if missing:
        sys.exit(f"Not found among the {YEAR} winners: {missing}")
    winners = [r[:3] for r in ordered([r for r in rows if r[3]])]
    everyone = [r[:3] for r in ordered(rows)]
    write(os.path.join(HERE, "2022_winners_camps.xlsx"), "الفائزون 2022", winners)
    write(os.path.join(HERE, "2022_all_candidates_camps.xlsx"), "المرشحون 2022", everyone)
    for label, sub in (("winners", winners), ("all candidates", everyone)):
        counts = {k: sum(1 for r in sub if r[1] == k) for k in FILL}
        print(f"{label}: {len(sub)} rows | {counts} | no party: {sum(1 for r in sub if not r[2])}")


if __name__ == "__main__":
    main()
