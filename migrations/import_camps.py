"""Put candidates in the 8 March or 14 March camp (election_members.camp).

Run after import_parties.py. Fills two columns and changes nothing else:
    camp        "8 آذار", "14 آذار" or NULL (neither camp, or not found)
    camp_basis  why: by party, by list, by bloc, or a named source

1. A party in a camp puts its candidates there. "مقرب من X" / "مدعوم من X"
   take X's camp. Sources: Wikipedia, "March 8 Alliance" (current and former
   parties; it counts the FPM's MPs with the alliance in 2018 and 2022) and
   "March 14 Alliance" (dissolved in 2016; its former parties). The PSP left
   14 March in 2009 but still ran with the LF and Future; it is put in 14 March
   by the user's choice.
2. Independents ("مستقل") and former members ("(سابقاً)"): a named source or
   the MP's bloc where there is one, otherwise the list they ran on when an
   8 or 14 March party backed that list. A list with both camps, or with no
   camp party, decides nothing: those candidates are reported, not guessed.
Candidates with no party at all are left empty. Usage:

    PYTHONIOENCODING=utf-8 python migrations/import_camps.py [--dry-run]
"""
import os
import re
import sys

from sqlalchemy import create_engine, text

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from import_from_excel import DATABASE_URL  # noqa: E402

M8, M14 = "8 آذار", "14 آذار"
IND = "مستقل"

PARTY_CAMP = {
    # Wikipedia, "March 8 Alliance": constituent and former parties
    "حزب الله": M8, "حركة أمل": M8, "التيار الوطني الحر": M8, "تيار المردة": M8,
    "الحزب السوري القومي الاجتماعي": M8, "الحزب الديمقراطي اللبناني": M8, "حزب الطشناق": M8,
    "جمعية المشاريع (الأحباش)": M8, "حزب الاتحاد": M8, "حزب البعث العربي الاشتراكي": M8,
    "تيار الكرامة": M8, "حزب التوحيد العربي": M8, "حزب التضامن": M8,
    "حركة النضال اللبناني العربي": M8, "رابطة الشغيلة": M8, "التنظيم الشعبي الناصري": M8,
    # Wikipedia, "March 14 Alliance": former parties (and the PSP, by choice)
    "تيار المستقبل": M14, "القوات اللبنانية": M14, "حزب الكتائب اللبنانية": M14,
    "حركة الاستقلال": M14, "الجماعة الإسلامية": M14, "حزب الوطنيين الأحرار": M14,
    "حزب الكتلة الوطنية اللبنانية": M14, "حركة اليسار الديمقراطي": M14, "حزب الهنشاك": M14,
    "حزب الرامغافار": M14, "حزب الانتماء اللبناني": M14, "الحزب التقدمي الاشتراكي": M14,
}
# Party camps that differ by election: Wikipedia lists the Popular Nasserist
# Organization among 8 March's former parties and its MP with 8 March in 2018;
# in 2022 Ousama Saad ran apart from Hezbollah.
PARTY_CAMP_BY_YEAR = {("2022", "التنظيم الشعبي الناصري"): None}
# Labels close to a person, not a party
LEADER_CAMP = {
    "أشرف ريفي": M14,          # former Future minister; ran with the LF in 2022
    "فؤاد السنيورة": M14,       # former Future prime minister
    "فريد هيكل الخازن": M8,     # in the Marada bloc after both elections
}

# Lists backed by a camp party, for the independents and former members on
# them. Who backed each list: Wikipedia, "Candidates of the 20xx Lebanese
# general election" (list notes) and, for 2022, L'Orient Today's district pages.
LIST_CAMP = {
    ("2018", "Beirut1", "بيروت الأولى"): M14,              # LF, Kataeb, Ramgavar
    ("2018", "Beirut1", "بيروت الاولى القوية"): M8,         # FPM, Tashnaq
    ("2018", "Bekaa1", "زحله الخيار والقرار"): M8,          # Hezbollah, SSNP
    ("2018", "Bekaa2", "المستقبل للبقاع الغربي وراشيا"): M14,
    ("2018", "Bekaa3", "الأمل والوفاء"): M8,
    ("2018", "Bekaa3", "لائحة الكرامة والانماء"): M14,      # Future, LF
    ("2018", "Mount1", "التضامن الوطني"): M8,               # Hezbollah
    ("2018", "Mount1", "التغيير الأكيد"): M14,              # LF, NLP
    ("2018", "Mount1", "لبنان القوي"): M8,                  # FPM
    ("2018", "Mount2", "المتن قلب لبنان"): M14,             # LF
    ("2018", "Mount4", "ضمانة الجبل"): M8,                  # FPM, LDP
    ("2018", "North2", "الكرامة الوطنية"): M8,              # Karami, Ahbash, Marada
    ("2018", "North3", "معاً للشمال ولبنان"): M8,           # Marada, SSNP
    ("2018", "South1", "التكامل والكرامة"): M14,            # Future
    ("2018", "South1", "قدرة التغيير"): M14,                # LF, Kataeb
    ("2018", "South1", "لكل الناس"): M8,                    # PNO, Ibrahim Azar (Amal)

    ("2022", "Beirut1", "بيروت، نحن لها"): M14,             # LF
    ("2022", "Beirut1", "لبنان السيادة"): M14,              # Kataeb
    ("2022", "Beirut2", "هيدي بيروت"): M14,                 # Jamaa Islamiya
    ("2022", "Bekaa1", "زحلة السيادة"): M14,                # LF
    ("2022", "Bekaa2", "الغد الأفضل"): M8,                  # Amal, FPM, Union Party
    ("2022", "Bekaa2", "القرار الوطني المستقل"): M14,       # PSP, Jamaa Islamiya
    ("2022", "Bekaa2", "بقاعنا اولا"): M14,                 # LF
    ("2022", "Bekaa3", "الأمل والوفاء"): M8,
    ("2022", "Mount1", "صرخة وطن"): M14,                    # Kataeb, National Bloc
    ("2022", "Mount1", "قلب لبنان المستقل"): M8,            # Marada bloc (L'Orient Today)
    ("2022", "Mount1", "معكم فينا للاخر"): M14,             # LF
    ("2022", "Mount2", "معاً اقوى"): M8,                    # Tashnag, SSNP
    ("2022", "Mount3", "بعبدا السيادة والقرار"): M14,       # LF, PSP, NLP
    ("2022", "Mount4", "سيادة وطن"): M14,                   # Jamaa Islamiya
    ("2022", "Mount4", "لائحة الجبل"): M8,                  # FPM, LDP, Wahhab
    # Former Future Movement lists: put in 14 March by the user's choice
    ("2022", "North1", "لائحة الاعتدال الوطني"): M14,
    ("2022", "North2", "لبنان لنا (6)"): M14,
    ("2022", "North2", "( 4 ) إنقاذ وطن"): M14,             # Ashraf Rifi, LF
    ("2022", "North2", "االارادة الشعبية (1)"): M8,         # Karami, Ahbash, Marada
    ("2022", "North2", "التغيير الحقيقي (8)"): M14,         # Jamaa Islamiya
    ("2022", "North3", "شمال المواجهة"): M14,               # Kataeb, Independence Movement
    ("2022", "North3", "نبض الجمهورية القوية"): M14,        # LF
    ("2022", "South1", "الاعتدال قوتنا"): M8,               # Ibrahim Azar (Amal)
    ("2022", "South1", "معا لصيدا وجزين"): M8,              # FPM
}

# Individual decisions; they take precedence over the list. None = not found.
PERSON_CAMP = {
    # Wikipedia, "March 14 Alliance": its general secretary
    ("2018", "فارس انطون سعيد"): (M14, "14 March general secretary (Wikipedia)"),
    ("2022", "فارس انطون سعيد"): (M14, "14 March general secretary (Wikipedia)"),
    # Wikipedia, "March 8 Alliance": its table of 8 March MPs after 2018
    ("2018", "الوليد محمد سكرية"): (M8, "8 March MPs, 2018 (Wikipedia)"),
    ("2018", "مصطفى علي حسين"): (M8, "8 March MPs, 2018 (Wikipedia)"),
    ("2018", "اشرف احمد ريفي"): (M14, "own list; former Future minister"),
    # On Marada's 2018 list, but a 14 March MP until 2018: sources conflict.
    ("2018", "بطرس جوزف الخوري حرب"): (None, "Marada's list, but a 14 March MP until 2018"),
}


def party_camp(year: str, party: str):
    """(camp, basis) from a party label, or None when the label does not decide it."""
    party = (party or "").strip()
    if not party or party == IND or party.endswith("(سابقاً)"):
        return None
    m = re.match(r"^(مقرب من|مدعوم من)\s+(.+)$", party)
    target = m.group(2).strip() if m else party
    if (year, target) in PARTY_CAMP_BY_YEAR:
        camp = PARTY_CAMP_BY_YEAR[(year, target)]
    else:
        camp = PARTY_CAMP.get(target, LEADER_CAMP.get(target))
    return (camp, f"close to {target}" if m else "party") if camp else (None, "party in neither camp")


def main(dry_run: bool):
    engine = create_engine(DATABASE_URL, future=True)
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT id, CAST(year AS TEXT), district_code, member, party,
                   COALESCE(original_group_name, group_name), is_winner
            FROM election_members ORDER BY year, district_code, 6, member
        """)).all()

    updates, not_found, neither, used_lists, used_people = [], [], {}, set(), set()
    for rid, year, district, member, party, group, winner in rows:
        camp, basis = None, None
        decided = party_camp(year, party)
        if (year, member) in PERSON_CAMP:
            used_people.add((year, member))
            camp, basis = PERSON_CAMP[(year, member)]
            if camp is None:
                not_found.append((year, district, group, member, party, winner, basis))
                basis = None
        elif decided is not None:
            camp, basis = decided
            if camp is None:
                neither.setdefault((year, party), 0)
                neither[(year, party)] += 1
                basis = None
        elif party:  # independent or former member
            if (year, district, group) in LIST_CAMP:
                used_lists.add((year, district, group))
                camp, basis = LIST_CAMP[(year, district, group)], "list"
            else:
                not_found.append((year, district, group, member, party, winner, ""))
        updates.append({"id": rid, "camp": camp, "basis": basis})

    unused = [k for k in LIST_CAMP if k not in used_lists] + [k for k in PERSON_CAMP if k not in used_people]
    if unused:
        sys.exit(f"NOT IMPORTED: these entries match no independent candidate: {unused}")

    for year in ("2018", "2022"):
        sub = [u for u, r in zip(updates, rows) if r[1] == year]
        counts = {c: sum(1 for u in sub if u["camp"] == c) for c in (M8, M14)}
        print(f"{year}: {counts[M8]} in 8 March, {counts[M14]} in 14 March, "
              f"{sum(1 for u in sub if not u['camp'])} empty, of {len(sub)}")
    print("\nParties in neither camp (left empty):")
    for (year, party), n in sorted(neither.items()):
        print(f"  {year} {party}: {n}")
    print(f"\nIndependents and former members not placed ({len(not_found)}):")
    for year, district, group, member, party, winner, why in not_found:
        print(f"  {year} {district} | {group} | {'*' if winner else ''}{member}"
              f"{'' if party == IND else ' [' + party + ']'}{' -- ' + why if why else ''}")

    if dry_run:
        print("\nDry run: nothing written.")
        return
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE election_members ADD COLUMN IF NOT EXISTS camp TEXT"))
        conn.execute(text("ALTER TABLE election_members ADD COLUMN IF NOT EXISTS camp_basis TEXT"))
        conn.execute(text("UPDATE election_members SET camp = :camp, camp_basis = :basis WHERE id = :id"), updates)
    print(f"\nIMPORTED: camp written for {len(updates)} candidates")


if __name__ == "__main__":
    main("--dry-run" in sys.argv)
