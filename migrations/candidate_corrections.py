"""Reviewed corrections to the candidate names, lists and seats in the Excel files.

Used by import_from_excel.load_district() and import_pen_votes.pen_rows(), so
candidate totals and pen votes always agree. Names are never matched
approximately: every entry below was checked by hand.

Source: "مجموع الأصوات" (total votes), the Interior Ministry's official result
for each district, from elections.gov.lb. The site was rebuilt and no longer has
these PDFs; copies are on web.archive.org under
elections.gov.lb/getattachment/<id>/ :
    2018 Mount1   f5bdd68f-6f6f-48c4-9b34-cd4529684487
    2018 Mount2   6c7416b3-d854-439e-a4b3-2c0d0942a773
    2018 Mount4   c6aee541-ce76-4e29-883f-0e28ad22df85
    2018 North2   1324a091-c12b-4b06-8d59-4bff3075e9cf
    2018 South3   e2816add-cc89-47eb-a94d-906f4df7ba81
    2022 Beirut2  6b44899b-aad2-40be-9168-5c3fee6cfa45
    2022 North1   9e987849-2fdd-413d-80cd-327f08b5c5f7
    2022 North3   dba53eeb-2862-4b58-8da4-23f576c4f452 (seat calculation, "النتيجة")

Every correction says what the Excel file must contain. If the file no longer
matches, CorrectionError stops that district's import instead of guessing.
"""
import re

import pandas as pd


class CorrectionError(ValueError):
    pass


LIST_ONLY = "لائحة فقط"

# Vote rows credited to the candidate with this exact name in the members data:
#     {(year, district): [(list, name in the data file, its votes, candidate)]}
# The list does not change, so neither does its total.
VOTE_NAMES = {
    ("2018", "Mount2"): [
        ("المتن قلب لبنان", "لينه سمير مخيبر", 178, "لينا سمير مخيبر"),
    ],
    ("2018", "Mount4"): [
        ("مدنية", "فادي فؤاد الخوري", 228, "فادي فؤاد الخوري وري"),
    ],
    ("2018", "North2"): [
        ("قرار الشعب", "طوني فريد ماروني", 675, "طوني يرفريد ماروني"),
    ],
    ("2022", "North1"): [
        ("لائحة الاعتدال الوطني", "ابراهيم عبد المصومعي", 7370, "ابراهيم عبد الله المصومعي"),
        ("عكار التغيير", "بري عسكر ا سعد", 1111, "بري عسكر الاسعد"),
        ("الوفاء لعكار", "عمار سعد سعد محمد رشيد", 242, "عمار سعد الله سعد الله محمد رشيد"),
        ("النهوض لعكار", "نافذ لطف وراق", 155, "نافذ لطف الله وراق"),
        ("النهوض لعكار", "سعدالله محي الدين الحمد", 29, "سعد الله محي الدين الحمد"),
        # Her votes are labelled "list only" in the data file. The real
        # list-only votes are in the "لائحة فقط2" rows. Officially she has 496
        # votes and the list 3154; its six candidates have 3045, leaving 109.
        ("نحو المواطنة", LIST_ONLY, 496, "رولي محمد المراد"),
    ],
}

# Candidates on the wrong list in the members file: {(name, wrong list): official list}
MEMBER_LISTS = {
    ("2018", "Mount4"): {
        ("سهيل خليل بجاني", "ضمانة الجبل"): "الوحدة الوطنية",
    },
}

# Wrong sect or area in the members file. The list is the one in that file:
#     {(name, list): ((sect, area) in the file, official (sect, area))}
# The data file has the same areas. 2022 North3 comes from the seat calculation.
MEMBER_SEATS = {
    ("2018", "Mount1"): {
        ("نديم شفيق سعيد", "كلنا وطني"): (("ماروني", "كسروان"), ("ماروني", "جبيل")),
    },
    ("2018", "Mount4"): {
        ("ألحان وليد فرحات", "القرار الحر"): (("درزي", "عاليه"), ("درزي", "الشوف")),
        ("رامي نهاد حماده", "مدنية"): (("درزي", "عاليه"), ("درزي", "الشوف")),
        # His votes are on "كلنا وطني", so load_district() moves him to it.
        ("انطوان حبيب فواز", "القرار الحر"): (("ماروني", "عاليه"), ("روم كاثوليك", "الشوف")),
    },
    ("2018", "North2"): {
        ("احمد محمد شندب", "قرار الشعب"): (("سني", "المنية"), ("سني", "الضنية")),
        ("داني محمود عثمان", "كلنا وطني"): (("سني", "طرابلس"), ("سني", "الضنية")),
    },
    ("2018", "South3"): {
        ("محمد مصطفى قدوح", "الجنوب يستحق"): (("شيعي", "مرجعيون وحاصبيا"), ("شيعي", "بنت جبيل")),
    },
    ("2022", "Beirut2"): {
        ("هدا زو الفقار عاصي", "هيدي بيروت"): (("سني", "بيروت الثانية"), ("شيعي", "بيروت الثانية")),
        ("نعيم وديع العياش", "نعم لبيروت"): (("شيعي", "بيروت الثانية"), ("درزي", "بيروت الثانية")),
    },
    ("2022", "North1"): {
        ("وفاء كميل جميل", "عكار التغيير"): (("ماروني", "عكار"), ("روم ارثوذكس", "عكار")),
    },
    ("2022", "North3"): {
        ("طوني الياس المارديني", "شمال المواجهة"): (("ماروني", "بشري"), ("ماروني", "زغرتا")),
        ("جهاد نصر فرح", "شمالنا"): (("ماروني", "بشري"), ("روم ارثوذكس", "الكورة")),
        ("سمعان خليل البشواتي", "شمالنا"): (("ماروني", "زغرتا"), ("روم ارثوذكس", "الكورة")),
        ("قزحيا الياس ساسين", "شمالنا"): (("ماروني", "البترون"), ("ماروني", "بشري")),
        ("شادن الياس الضعيف", "شمالنا"): (("روم ارثوذكس", "الكورة"), ("ماروني", "زغرتا")),
        ("جيستال ريمون سمعان", "شمالنا"): (("ماروني", "البترون"), ("ماروني", "زغرتا")),
    },
}

# Rows in the members file for someone who did not run on that list: [(name, list)].
# Each has no votes there. Everyone here ran once, on another list, except
# جلال فهد الكعكي (not in the official result) and "نسطاس وا وليم الكوشاري"
# (a second spelling of نسطاس وليم الكوشاري, on the same list).
# Removed after candidate_ids are assigned, so no other id changes.
NOT_CANDIDATES = {
    ("2018", "Mount4"): [
        ("سهيل خليل بجاني", "مدنية"),
        ("مايا وحيد ترو", "كلنا وطني"),
    ],
    ("2018", "North2"): [
        ("نسطاس وا وليم الكوشاري", "قرار الشعب"),
        ("خالد كامل روميه", "المجتمع المدني المستقل"),
    ],
    ("2022", "Beirut2"): [
        ("جلال فهد الكعكي", "هيدي بيروت"),
    ],
}

# Candidates missing from the members file:
#     (candidate_id number, name, religion, district, list)
# The numbers are fixed and come after the file's last row (85). If a row is ever
# added to the file, the import stops instead of reusing an id.
MISSING_MEMBERS = {
    ("2022", "Beirut2"): [
        (86, "خالد محي الدين قباني", "سني", "بيروت الثانية", "بيروت تواجه"),
        (87, "دلال حليم الرحباني", "انجيلي", "بيروت الثانية", "لتبقى بيروت"),
        (88, "خالد ابراهيم حنقير", "سني", "بيروت الثانية", "لبيروت"),
    ],
}

# Ten rows of one candidate have a Swiss pen's name. Their town, polling place and
# counts each match exactly one pen of the other candidates, named here:
#     {(list, candidate): [(wrong name, town, votes cast, number of voters, right name)]}
_BERN = "الاتحاد السويسري، برن - Quartierzentrum Wittigkofen - القلم رقم 6"
_ZURICH = "الاتحاد السويسري، برن - Novotel Zurich City West Hotel - غرفة رقم 2"
PEN_NAMES = {
    ("2022", "North1"): {
        ("لائحة الاعتدال الوطني", "ابراهيم عبد الله المصومعي"): [
            (_BERN, "اكروم", 363, 366, "اكروم - المدرسة الرسمية -غرفة رقم 3"),
            (_BERN, "الإكوادور", 3, 3, "الاكوادور، كيتو - السفارة اللبناية في اكوادور - القلم رقم 1"),
            (_BERN, "البرج", 197, 199, "البرج - المدرسة الرسمية -غرفة رقم 1"),
            (_BERN, "التوغو", 9, 9, "التوغو، أكرا -القنصلية اللبنانية الفخرية في توغو - القلم رقم 1"),
            (_ZURICH, "البرج", 246, 258, "البرج - المدرسة الرسمية -غرفة رقم 2"),
            (_ZURICH, "البرج", 176, 183, "البرج - المدرسة الرسمية -غرفة رقم 3"),
            (_ZURICH, "الجمهورية الإيطالية", 16, 16, "الجمهورية الايطالية، روما -السفارة اللبنانية في روما -غرفة رقم 2"),
            (_ZURICH, "الجمهورية الإيطالية", 37, 37, "الجمهورية الايطالية، ميلانو - Centro Anziani Ricordi - غرفة رقم 3"),
            (_ZURICH, "البساتين", 92, 92, "البساتين - قاعة مسجد البلدة -غرفة رقم 1"),
            (_ZURICH, "الجمهورية العراقية", 2, 2, "الجمهورية العراقية، بغداد - السفارة اللبنانية في بغداد - القلم رقم 1"),
        ],
    },
}


def _clean(value) -> str:
    return re.sub(r"\s+", " ", str(value)).strip()


def correct_votes(votes: pd.DataFrame, year: str, district: str) -> pd.DataFrame:
    """Put the right candidate's name on the data file's vote rows.
    MEMBER and GROUP must be cleaned and VOTES numeric."""
    votes = votes.copy()
    changes = []
    for group, name, expected, candidate in VOTE_NAMES.get((year, district), []):
        rows = (votes["GROUP"] == group) & (votes["MEMBER"] == name)
        found = int(votes.loc[rows, "VOTES"].sum())
        if found != expected:
            raise CorrectionError(f"{year} {district}: {name!r} ({group}) has {found} votes, expected {expected}")
        if ((votes["GROUP"] == group) & (votes["MEMBER"] == candidate)).any():
            raise CorrectionError(f"{year} {district}: {candidate!r} ({group}) already has vote rows")
        changes.append((rows, candidate))
    for rows, candidate in changes:
        votes.loc[rows, "MEMBER"] = candidate
    return votes


def correct_members(members: pd.DataFrame, votes: pd.DataFrame, year: str, district: str) -> pd.DataFrame:
    """Fix the members list, whose candidate_ids must already be assigned.
    `votes` must come from correct_votes()."""
    members = members.copy()
    key = (year, district)

    def find(name, group):
        rows = members.index[(members["MEMBER"] == name) & (members["GROUP"] == group)]
        if len(rows) != 1:
            raise CorrectionError(f"{year} {district}: {name!r} ({group}) is in the members file {len(rows)} times")
        return rows[0]

    def has_votes(name, group):
        return bool(((votes["MEMBER"] == name) & (votes["GROUP"] == group)).any())

    for (name, group), (wrong, right) in MEMBER_SEATS.get(key, {}).items():
        row = find(name, group)
        found = (members.loc[row, "RELIGION"], members.loc[row, "REGION"])
        if found != wrong:
            raise CorrectionError(f"{year} {district}: {name!r} ({group}) has seat {found}, expected {wrong}")
        members.loc[row, ["RELIGION", "REGION"]] = list(right)

    for (name, wrong), right in MEMBER_LISTS.get(key, {}).items():
        row = find(name, wrong)
        if has_votes(name, wrong) or not has_votes(name, right):
            raise CorrectionError(f"{year} {district}: {name!r} does not have his votes on {right!r}")
        members.loc[row, "GROUP"] = right

    for name, group in NOT_CANDIDATES.get(key, []):
        row = find(name, group)
        if has_votes(name, group):
            raise CorrectionError(f"{year} {district}: {name!r} ({group}) has vote rows")
        members = members.drop(index=row)

    used = set(members["candidate_id"])
    last = max((int(cid.rsplit(":", 1)[1]) for cid in used), default=0)
    missing = MISSING_MEMBERS.get(key, [])
    if missing and missing[0][0] <= last:
        raise CorrectionError(f"{year} {district}: candidate_id number {missing[0][0]} is already used")
    rows = []
    for number, name, religion, region, group in missing:
        if (members["MEMBER"] == name).any():
            raise CorrectionError(f"{year} {district}: {name!r} is already in the members file")
        if not has_votes(name, group):
            raise CorrectionError(f"{year} {district}: {name!r} ({group}) has no vote rows")
        rows.append({"MEMBER": name, "RELIGION": religion, "REGION": region, "GROUP": group,
                     "candidate_id": f"{year}:{district}:{number}"})
    if rows:
        members = pd.concat([members, pd.DataFrame(rows)])
    members = members.reset_index(drop=True)

    for _, _, _, candidate in VOTE_NAMES.get(key, []):
        if (members["MEMBER"] == candidate).sum() != 1:
            raise CorrectionError(f"{year} {district}: {candidate!r} is not in the members list exactly once")
    return members


def correct_pens(raw: pd.DataFrame, year: str, district: str) -> pd.DataFrame:
    """Fix wrong pen names. Run after correct_votes(); text must be cleaned."""
    raw = raw.copy()
    for (group, candidate), fixes in PEN_NAMES.get((year, district), {}).items():
        own = (raw["GROUP"] == group) & (raw["MEMBER"] == candidate)
        # Use the other candidates' exact spelling of each pen name.
        names = {}
        for pen in raw.loc[~own, "BALLOT PEN"].unique():
            names.setdefault(_clean(pen), pen)
        cast = pd.to_numeric(raw["ACTUAL VOTES"], errors="coerce")
        voters = pd.to_numeric(raw["NUMBER OF VOTERS"], errors="coerce")
        for wrong, town, n_cast, n_voters, right in fixes:
            rows = (own & (raw["BALLOT PEN"] == wrong) & (raw["NEIGHBORHOOD"] == town)
                    & (cast == n_cast) & (voters == n_voters))
            if rows.sum() != 1 or right not in names:
                raise CorrectionError(f"{year} {district}: {candidate!r}: {rows.sum()} rows to rename to "
                                      f"{right!r} (pen {'found' if right in names else 'not found'})")
            raw.loc[rows, "BALLOT PEN"] = names[right]
    return raw
