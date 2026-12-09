"""Import each candidate's political party into election_members.party (2018 and 2022).

Source: the "Political Party" column of <District>_members_final.xlsx (falls
back to <District>_members.xlsx). Candidates are matched to the database by
normalized name (and list, when a name is repeated). "Not Found"/blank values
are stored as NULL. Only the party column is written. Usage:

    PYTHONIOENCODING=utf-8 python migrations/import_parties.py [--dry-run] [2018|2022]
"""
import os
import re
import sys

import pandas as pd
from sqlalchemy import create_engine, text

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from import_from_excel import BASE_DIR, DATABASE_URL, canon_group, find_file, normalize_district_code  # noqa: E402
from arabic_utils import normalize_arabic  # noqa: E402

YEARS = ("2018", "2022")
EMPTY = {"", "nan", "none", "not found", "غير محدد", "-"}


# Wrong or missing parties in the Excel files:
#     {year: {candidate: (district, party in the file, correct party)}}
# None means empty. A correction is applied only while the file still has that
# party, so a later edit to the Excel file wins.
FPM, IND = "التيار الوطني الحر", "مستقل"
MMFD, EX_FUTURE = "مواطنون ومواطنات في دولة", "تيار المستقبل (سابقاً)"
HEZBOLLAH, AMAL = "حزب الله", "حركة أمل"
CLOSE_FPM, CLOSE_MARADA = "مقرب من التيار الوطني الحر", "مقرب من تيار المردة"

PARTY_CORRECTIONS = {
    "2018": {
        # Wikipedia, "List of members of the 2018-2022 Lebanese Parliament"
        "ادي بوغوس دمرجيان": ("Bekaa1", None, IND),
        "الوليد محمد سكرية": ("Bekaa3", None, IND),
        # Wikipedia, "Candidates of the 2018 Lebanese general election"
        "انطوان حبيب فواز": ("Mount4", None, "الحزب الشيوعي اللبناني"),
        # Independents who sat in a party's bloc after the 2018 election
        # (Wikipedia, "List of members of the 2018-2022 Lebanese Parliament").
        "فريد هيكل الخازن": ("Mount1", IND, CLOSE_MARADA),  # National Coalition (Marada)
        "نعمه جورج افرام": ("Mount1", IND, CLOSE_FPM),  # Strong Lebanon until October 2019
        "شامل رشيد روكز": ("Mount1", IND, CLOSE_FPM),  # Strong Lebanon until October 2019
        "ميشال جورج ضاهر": ("Bekaa1", IND, CLOSE_FPM),  # Strong Lebanon, later left
        "ايلي نجيب فرزلي": ("Bekaa2", IND, CLOSE_FPM),  # Strong Lebanon until April 2021
        "جان أرشاك طالوزيان": ("Beirut1", IND, "مقرب من القوات اللبنانية"),  # Strong Republic, expelled October 2020
        "هنري يوسف شديد": ("Bekaa2", None, "مقرب من تيار المستقبل"),  # Lebanon First (Future)
    },
    "2022": {
        # FPM members at the May 2022 election. All but Nada Boustani left it in
        # 2024 (expelled or resigned). almarkazia.com (3 June 2022 bloc list);
        # Wikipedia, "Strong Lebanon" and "Independent Consultative Gathering"
        "ندى نهاد البستاني": ("Mount1", IND, FPM),
        "سيمون فريد ابي رميا": ("Mount1", IND, FPM),
        "ابراهيم يوسف كنعان": ("Mount2", IND, FPM),
        "الياس نقولا بوصعب": ("Mount2", IND, FPM),
        "الان جوزف عون": ("Mount3", IND, FPM),

        # Not among the 13 candidates Hezbollah announced
        # (imlebanon.org/2022/03/02/hezbollah-elections-29/). New party from:
        "امير محمد عبد الكريم المقداد": ("Mount1", HEZBOLLAH, None),  # none found (Frem list)
        "احمد هاني المقداد": ("Mount1", HEZBOLLAH, None),  # L'Orient Today alone: independent
        "هيثم محمد عز الدين": ("North1", HEZBOLLAH, "تيار العزم"),  # its Akkar coordinator: imlebanon.org/newspaper/akkar-elections-6/
        "نبيل محمود عز الدين الزعتري": ("South1", HEZBOLLAH, IND),  # saidaonline.com news-103960; L'Orient Today
        "علي صادق الشيخ عمار": ("South1", HEZBOLLAH, IND),  # L'Orient Today; saidacity.net/news/206876 (heads an NGO)
        "علي احمد مراد": ("South3", HEZBOLLAH, "عامية 17 تشرين"),  # almodon.com (1 April 2022); Wikipedia

        # Not among the 17 candidates Amal announced
        # (imlebanon.org/2022/03/14/amal-election-new/). New party from:
        "علي حسن نور": ("North2", AMAL, IND),  # Wikipedia
        "محمد نور الدين احمد علي خليل": ("North2", AMAL, None),  # none found
        "حسن احمد حسن خليل": ("South2", AMAL, None),  # none found; independents' list (annahar.com, 27 April 2022)
        "علي حسن وهبي": ("South3", AMAL, IND),  # almodon.com (1 April 2022); Wikipedia says Sabaa
        "خليل حسن ذيب": ("South3", AMAL, "الحزب الشيوعي اللبناني"),  # annahar.com (13 May 2022); almodon.com

        # Other corrections
        "شربل مارون نحاس": ("Beirut1", FPM, MMFD),  # its leader; Wikipedia, L'Orient Today, and our 2018 file
        "ساره سليم ياسين": ("Beirut2", IND, "بيروت مدينتي"),  # Wikipedia; L'Orient Today: list formed by Beirut Madinati
        "علي محمد ابو ياسين": ("Bekaa2", IND, "الجماعة الإسلامية"),  # its Bekaa official: 180post.com/archives/31096; Wikipedia
        "اسامه سعد ابو زيد": ("Bekaa2", "التنظيم الشعبي الناصري", MMFD),  # 180post.com/archives/31096; Wikipedia
        # Ran on the FPM list. Wikipedia says FPM; no other source read shows that he was a member.
        "وليد نجيب الخوري": ("Mount1", EX_FUTURE, "مقرب من التيار الوطني الحر"),
        "محمد شاكر سهيل القواس": ("South1", "حزب البعث العربي الاشتراكي", "حزب البعث العربي الاشتراكي (سابقاً)"),  # saidacity.net; saidaonline.com
        # 17 October list, against the LF's own candidate for the same seat (Ghada Ayoub)
        "روبير الياس الخوري": ("South1", "القوات اللبنانية", None),
        "شربل مارون مسعد": ("South1", FPM, IND),  # Wikipedia; L'Orient Today; listed with independent MPs by almarkazia.com
        "عبد العزيز ابراهيم الصمد": ("North2", None, EX_FUTURE),  # Wikipedia; L'Orient Today

        # Independents who sat in a party's bloc on 3 June 2022 (migrations/blocs_2022.csv,
        # from almarkazia.com). Blocs of no single party (Forces of Change, the
        # Consultative Gathering, Moderation) keep "مستقل".
        "فريد هيكل الخازن": ("Mount1", IND, CLOSE_MARADA),  # Independent National Bloc (Marada)
        "ملحم جبران طوق": ("North3", IND, CLOSE_MARADA),  # Independent National Bloc (Marada)
        "فريد جورج فيليب البستاني": ("Mount4", IND, CLOSE_FPM),  # Strong Lebanon
        "محمد يحيه يحيه": ("North1", IND, CLOSE_FPM),  # Strong Lebanon; National Consensus from 2023
        "ينال محمد صلح": ("Bekaa3", IND, "مقرب من حزب الله"),  # Loyalty to the Resistance
        "ملحم محمد الحجيري": ("Bekaa3", IND, "مقرب من حزب الله"),  # Loyalty to the Resistance
    },
}


def clean(value) -> str:
    return re.sub(r"\s+", " ", str(value if value is not None else "")).strip()


def name_key(value) -> str:
    return normalize_arabic(clean(value)).replace(" ", "")


def load_parties(folder: str, district: str):
    path = find_file(folder, district, "_members_final") or find_file(folder, district, "_members")
    if not path:
        return None, None
    df = pd.read_excel(path)
    df.columns = [str(c).strip().upper() for c in df.columns]
    if "POLITICAL PARTY" not in df.columns or "MEMBER" not in df.columns:
        return None, path
    rows = []
    for _, r in df.iterrows():
        party = clean(r["POLITICAL PARTY"])
        if party.lower() in EMPTY:
            continue
        rows.append((name_key(r["MEMBER"]), canon_group(r.get("GROUP", "")), party))
    return rows, path


def main(dry_run: bool, years=YEARS):
    engine = create_engine(DATABASE_URL, future=True)
    if not dry_run:
        with engine.begin() as conn:
            conn.execute(text("ALTER TABLE election_members ADD COLUMN IF NOT EXISTS party TEXT"))

    for year in years:
        import_year(engine, year, dry_run)
        apply_corrections(engine, year, dry_run)


def apply_corrections(engine, year: str, dry_run: bool):
    for member, (district, old, new) in PARTY_CORRECTIONS.get(year, {}).items():
        params = {"y": int(year), "d": district, "m": member, "old": old, "new": new}
        where = """WHERE year = :y AND district_code = :d AND member = :m
                   AND party IS NOT DISTINCT FROM CAST(:old AS TEXT)"""
        with engine.begin() as conn:
            if dry_run:
                n = conn.execute(text(f"SELECT COUNT(*) FROM election_members {where}"), params).scalar()
            else:
                n = conn.execute(text(f"UPDATE election_members SET party = :new {where}"), params).rowcount
        print(f"{year} correction: {member}: {old or 'empty'} -> {new or 'empty'}: "
              f"{n} row(s){' (dry run)' if dry_run else ''}")


def import_year(engine, YEAR: str, dry_run: bool):
    year_dir = os.path.join(BASE_DIR, YEAR)
    total_set = total_cands = 0
    for raw in sorted(os.listdir(year_dir)):
        folder = os.path.join(year_dir, raw)
        if not os.path.isdir(folder) or raw.lower() == "results":
            continue
        district = normalize_district_code(raw)
        rows, path = load_parties(folder, district)
        if rows is None:
            print(f"{YEAR} {district}: SKIPPED (no party column in {path})")
            continue
        with engine.connect() as conn:
            members = conn.execute(text("""
                SELECT candidate_id, member, COALESCE(original_group_name, group_name) AS grp
                FROM election_members WHERE year = :y AND district_code = :d
            """), {"y": int(YEAR), "d": district}).all()

        by_name = {}
        for cid, member, grp in members:
            by_name.setdefault(name_key(member), []).append((cid, canon_group(grp)))

        updates, unmatched = {}, []
        for key, grp, party in rows:
            cands = by_name.get(key, [])
            if len(cands) == 1:
                updates[cands[0][0]] = party
            elif len(cands) > 1:
                same_list = [cid for cid, g in cands if g == grp]
                if len(same_list) == 1:
                    updates[same_list[0]] = party
                else:
                    unmatched.append(key)
            else:
                unmatched.append(key)

        if not dry_run:
            with engine.begin() as conn:
                conn.execute(text("UPDATE election_members SET party = NULL WHERE year = :y AND district_code = :d"),
                             {"y": int(YEAR), "d": district})
                if updates:
                    conn.execute(text("""
                        UPDATE election_members SET party = :p
                        WHERE year = :y AND district_code = :d AND candidate_id = :cid
                    """), [{"p": p, "y": int(YEAR), "d": district, "cid": cid} for cid, p in updates.items()])
        total_set += len(updates)
        total_cands += len(members)
        note = f" -- {len(unmatched)} file row(s) not matched to a candidate" if unmatched else ""
        print(f"{YEAR} {district}: {'OK (dry run)' if dry_run else 'IMPORTED'} "
              f"party set for {len(updates)} of {len(members)} candidates{note}")
    print(f"{YEAR} TOTAL: party known for {total_set} of {total_cands} candidates")


if __name__ == "__main__":
    chosen = tuple(a for a in sys.argv[1:] if a in YEARS) or YEARS
    main("--dry-run" in sys.argv, chosen)
