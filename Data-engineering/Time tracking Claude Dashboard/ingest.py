"""Insights time dashboard - transform Landing + DIM into Bronze.

SharePoint folder "Insights team time tracking dashboard":
  0_Landing/  Input A ... Personio extract(s)      every extract from September 2026; each extract's
                                                   months replace those of earlier extracts
              Input B ... plan workbook            Plan DAT sheet; the newest file is the plan
              Input C Outlook absence <date>.csv   one per Outlook pull (outlook_landing.py); the newest is used
  DIM/        DIM_Billable.xlsx                    category or project -> Billable / Non billable
              DIM_level.xlsx                       person -> level
              DIM_Insights_subcodes.xlsx           Insights team subcode -> category
  1_Bronze/   actuals.csv, plan.csv, plan_lines.csv, codes.csv, people.csv, absence.csv, _build_log.json

The dashboard reads the Bronze tables. Absence comes from Outlook only: the plan's absence lines
are dropped on load.

Absence rules (agreed with the department head, 17 December 2026; "Out of office" added the same day):
  Holidays    - annual leave: an entry tagged "OOO" or "Out of office", sent by the department head or a team member
                (DIM_level); such invites from anyone else are ignored
              - public holiday: an all-day entry with "public holiday" in its name, for everyone
                (annual leave and public holidays are not told apart)
  Sick leave  - an entry that mentions "sick leave"
  Each entry is a half day or a full day: all-day entries are full days unless the name says AM, PM,
  half day or a time span such as "(10-15h)"; timed entries are half days up to 5 h within 08:00-18:00
  and full days beyond. Entries over several days count each weekday in full. Weekends never count.
  A day is 8.2 h (contract), a half day 4.1 h. A person counts at most one day per date, and a public
  holiday takes the place of any leave booked on it.

Run:  python ingest.py --landing 0_Landing --dim DIM --bronze 1_Bronze
"""
import argparse, csv, json, re, sys, hashlib, datetime as dt
from pathlib import Path
import pandas as pd

START_MONTH = "2026-09"          # nothing before September 2026 is loaded
CAPACITY_H = 182                 # monthly capacity of one FTE (hours)
DAY_H = 8.2                      # one absence day, as in the employment contract; a half day is 4.1 h
WORK_START, WORK_END = 8, 18     # a timed entry is measured between these hours
HALF_DAY_MAX_H = 5               # a timed entry up to this long is a half day, longer is a full day
DROP_PROJECTS = {"Unassigned"}   # empty Personio entries, removed on load
ABSENCE = "Insights team - Absence"
STATUS = {0: "Open", 1: "Delivered", 2: "Cancelled"}

# Outlook: which entries are absence (decided here, not in the Landing table)
OOO = re.compile(r"\bOOO\b|out of office", re.I)                        # annual leave tags
PUBLIC = re.compile(r"public holiday", re.I)                             # public holiday, all-day entries only
SICK = re.compile(r"sick leave", re.I)                                   # sick leave
HALF = re.compile(r"\b(AM|PM)\b|half.?day|\(\d{1,2}\s*-\s*\d{1,2}\s*h\)", re.I)   # half-day markers in a name


def norm(s):
    """Matching key for a code: case, spaces around '/' and repeated spaces ignored."""
    s = re.sub(r"\s*/\s*", "/", str(s or "").strip())
    return re.sub(r"\s+", " ", s).lower()


def month_of(x):
    return pd.Timestamp(x).strftime("%Y-%m")


# ---------- inputs ----------

def find_inputs(landing):
    files = [f for f in landing.iterdir() if f.is_file() and not f.name.startswith("~$")]
    personio = [f for f in files if f.name.startswith("Input A") and f.suffix.lower() == ".xlsx"]
    plans = [f for f in files if f.name.startswith("Input B") and f.suffix.lower() == ".xlsx"]
    outlook = [f for f in files if f.name.startswith("Input C") and f.suffix.lower() == ".csv"]
    num = lambda f: int(m.group(1)) if (m := re.search(r"extract\s*(\d+)", f.name, re.I)) else 0
    personio.sort(key=lambda f: (num(f), f.name))                      # oldest extract first
    plans.sort(key=lambda f: (f.stat().st_mtime, f.name))              # newest plan last
    outlook.sort(key=lambda f: f.name)                                 # date in the name; newest last
    if not personio or not plans:
        sys.exit("Landing needs at least one 'Input A' Personio extract and one 'Input B' plan workbook")
    return personio, plans[-1], (outlook[-1] if outlook else None)


def read_dims(dim):
    def table(name):
        f = dim / f"{name}.xlsx"
        if not f.exists():
            sys.exit(f"DIM file missing: {f}")
        df = pd.read_excel(f).dropna(how="all")
        return {str(a).strip(): str(b).strip() for a, b in df.iloc[:, :2].dropna().values}, f.name
    billable, f1 = table("DIM_Billable")
    levels, f2 = table("DIM_level")
    subs, f3 = table("DIM_Insights_subcodes")
    return billable, levels, {norm(k): v for k, v in subs.items()}, [f1, f2, f3]


def classify(project, sub, dim_billable, subcodes):
    """Return (category, group, billable, rule): the extended DIM."""
    p = str(project).strip()
    if p == "Execution: UMCC":
        cat, group = "UMCC", "UMCC"
    elif p == "Insights team":
        cat = subcodes.get(norm(sub))
        if cat is None:
            return ("Insights team - Operations", "Insights team", False, "To confirm: new Insights team subcode")
        group = "Insights team"
    else:
        cat, group = None, p   # business development: category follows the billable flag
    bill, rule = None, None
    for k in (cat, p):
        if k and k in dim_billable:
            bill, rule = dim_billable[k] == "Billable", "DIM_Billable"
            break
    if rule is None:
        if p.startswith("Execution:"):
            bill, rule = True, "Rule: every Execution code is billable"
        elif p == "Acquisition":
            bill, rule = False, "Rule: Acquisition is non billable"
        else:
            bill, rule = False, "To confirm: new code"
    if cat is None:
        cat = "Business development - billable" if bill else "Business development - non-billable"
    return (cat, group, bill, rule)


def load_plan(path, subcodes):
    raw = pd.read_excel(path, sheet_name="Plan DAT")
    raw = raw.loc[:, [c for c in raw.columns if not str(c).startswith("Unnamed")]]
    month_cols = [c for c in raw.columns if isinstance(c, (dt.datetime, pd.Timestamp))]
    lines, plan, dropped_absence_h = [], [], 0.0
    for i, r in raw.reset_index(drop=True).iterrows():
        if pd.isna(r.get("Responsible")) or pd.isna(r.get("Project")):
            continue
        lid = f"L{i + 2:03d}"   # Excel row number in Plan DAT
        project, precision = str(r["Project"]).strip(), str(r["Project - Precision"]).strip()
        hours = {month_of(c): float(r[c]) for c in month_cols
                 if pd.notna(r[c]) and float(r[c]) != 0 and month_of(c) >= START_MONTH}
        if project == "Insights team" and subcodes.get(norm(precision)) == ABSENCE:
            dropped_absence_h += sum(hours.values())   # absence comes from Outlook only
            continue
        dl = r.get("Deadline / Report release date")
        st = r.get("Deadline / Report release delivery status (0=N, Y=1, Cancelled =2)")
        ap = r.get("Approval process (Level 0 -3)")
        vp = r.get("Value proposition")
        line = {
            "line": lid, "person": str(r["Responsible"]).strip(),
            "category_plan": str(r["Category"]).strip(), "project": project, "precision": precision,
            "description": None if pd.isna(r.get("Project - Description")) else str(r["Project - Description"]).strip(),
            "type": None if pd.isna(r.get("Type")) else str(r["Type"]).strip(),
            "client": None if pd.isna(r.get("TEAM Client")) else str(r["TEAM Client"]).strip(),
            "deadline": None if pd.isna(dl) else pd.Timestamp(dl).strftime("%Y-%m-%d"),
            "status": None if pd.isna(st) else STATUS.get(int(st), str(st)),
            "approval_level": None if pd.isna(ap) else int(ap),
            "value_proposition": None if pd.isna(vp) or str(vp).strip() in ("", "TBC") else str(vp).strip(),
            "planned_h": round(sum(hours.values()), 2),
        }
        lines.append(line)
        for m, h in hours.items():
            plan.append({"line": lid, "month": m, "person": line["person"], "project": project,
                         "subproject": precision, "code": f"{project}|{norm(precision)}", "hours": round(h, 2)})
    return lines, plan, round(dropped_absence_h, 2)


def load_personio(path):
    df = pd.read_excel(path)
    need = ["Start date", "End date", "Attendance Start Date", "Abbreviation",
            "Attendance Hours Tracked", "Attendance Project", "Attendance Subproject"]
    missing = [c for c in need if c not in df.columns]
    if missing:
        sys.exit(f"{path.name} is missing columns: {missing}")
    period = sorted({m for a, b in df[["Start date", "End date"]].dropna().drop_duplicates().values
                     for m in pd.period_range(month_of(a), month_of(b), freq="M").astype(str)})
    stats = {"rows": len(df), "blank_rows": int(df["Attendance Hours Tracked"].isna().sum())}
    df = df[df["Attendance Hours Tracked"].notna() & df["Attendance Start Date"].notna()].copy()
    stats["dropped_unassigned_h"] = round(float(df.loc[df["Attendance Project"].isin(DROP_PROJECTS), "Attendance Hours Tracked"].sum()), 2)
    df = df[~df["Attendance Project"].isin(DROP_PROJECTS)]
    df["month"] = df["Attendance Start Date"].map(month_of)
    stats["before_start_h"] = round(float(df.loc[df["month"] < START_MONTH, "Attendance Hours Tracked"].sum()), 2)
    df = df[df["month"] >= START_MONTH]
    df["Attendance Subproject"] = df["Attendance Subproject"].fillna("Unassigned")
    g = (df.groupby(["month", "Abbreviation", "Attendance Project", "Attendance Subproject"], as_index=False)
           ["Attendance Hours Tracked"].sum())
    rows = [{"month": m, "person": str(p).strip(), "project": str(pr).strip(), "subproject": str(s).strip(),
             "code": f"{str(pr).strip()}|{norm(s)}", "hours": round(float(h), 2)}
            for m, p, pr, s, h in g.values]
    return rows, [m for m in period if m >= START_MONTH], stats


def load_outlook(path, team):
    """Outlook entries -> public holiday dates, and leave as {(person, date): {'Holiday': days, 'Sick leave': days}}."""
    df = pd.read_csv(path, dtype=str).fillna("")
    first = pd.Timestamp(START_MONTH + "-01")
    public, leave, ignored, half_days = {}, {}, [], []
    for r in df.itertuples(index=False):
        if r.is_cancelled == "true":
            continue
        subj, allday = r.subject, r.is_all_day == "true"
        is_public = allday and bool(PUBLIC.search(subj))
        is_sick = bool(SICK.search(subj)) or r.mentions_sick_leave == "true"
        is_ooo = bool(OOO.search(subj))
        if not (is_public or is_sick or is_ooo):
            continue
        start, end = pd.Timestamp(r.start), pd.Timestamp(r.end)
        days = [d for d in pd.date_range(start.normalize(), (end - pd.Timedelta(seconds=1)).normalize())
                if d.weekday() < 5 and d >= first]
        if is_public:
            for d in days:
                public[d] = subj
            continue
        organizer = r.organizer_email.split("@")[0].upper() if r.organizer_email else ""
        tok = re.match(r"\s*([A-Za-z]{3})\b", subj)
        named = tok.group(1).upper() if tok and tok.group(1).upper() in team else None
        if not is_sick and organizer not in team:
            ignored.append(f"{subj} ({r.start[:10]}, from {r.organizer_name or 'unknown'})")   # OOO from outside the team
            continue
        person = named or (organizer if organizer in team else None)
        if person is None:
            ignored.append(f"{subj} ({r.start[:10]}, no team member named)")
            continue
        kind = "Sick leave" if is_sick else "Holiday"
        for d in days:
            if allday:
                unit = 0.5 if HALF.search(subj) else 1.0
            else:
                s = max(start, d + pd.Timedelta(hours=WORK_START))
                e = min(end, d + pd.Timedelta(hours=WORK_END))
                length = (e - s).total_seconds() / 3600
                if length <= 0:
                    continue
                unit = 0.5 if length <= HALF_DAY_MAX_H else 1.0
            if unit == 0.5:
                half_days.append(f"{person} {d:%Y-%m-%d}: {subj}")
            slot = leave.setdefault((person, d), {})
            slot[kind] = max(slot.get(kind, 0.0), unit)          # the same day sent twice counts once
    return public, leave, ignored, half_days


# ---------- main ----------

def write_csv(path, rows, cols):
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({k: ("" if r.get(k) is None else r.get(k)) for k in cols})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", required=True, type=Path)
    ap.add_argument("--dim", required=True, type=Path)
    ap.add_argument("--bronze", required=True, type=Path)
    a = ap.parse_args()
    a.bronze.mkdir(parents=True, exist_ok=True)
    code_text = Path(__file__).read_text(encoding="utf-8")
    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    personio_files, plan_file, outlook_file = find_inputs(a.landing)
    dim_billable, levels, subcodes, dim_files = read_dims(a.dim)
    lines, plan, dropped_absence_h = load_plan(plan_file, subcodes)

    actuals, loaded, extract_stats = [], {}, {}
    for f in personio_files:
        rows, period, stats = load_personio(f)
        actuals = [r for r in actuals if r["month"] not in period] + rows
        for m in period:
            loaded[m] = f.name
        extract_stats[f.name] = {"months": period, **stats}
    actuals.sort(key=lambda r: (r["month"], r["person"], r["project"], r["subproject"]))

    # codes: every project/subproject seen in either source, with the plan's spelling where it has one
    labels = {}
    for r in plan + actuals:
        labels.setdefault(r["code"], (r["project"], r["subproject"]))
    in_plan, in_act = {r["code"] for r in plan}, {r["code"] for r in actuals}
    codes = []
    for k, (p, s) in sorted(labels.items()):
        cat, group, bill, rule = classify(p, s, dim_billable, subcodes)
        codes.append({"code": k, "project": p, "subproject": s, "category": cat, "group": group,
                      "billable": "Billable" if bill else "Non billable", "rule": rule,
                      "in_plan": k in in_plan, "in_actuals": k in in_act})

    persons = sorted({r["person"] for r in actuals} | {r["person"] for r in plan})
    people = []
    for p in persons:
        am = sorted({r["month"] for r in actuals if r["person"] == p})
        pm = sorted({r["month"] for r in plan if r["person"] == p})
        people.append({"person": p, "level": levels.get(p, "Unknown"),
                       "first_tracked": am[0] if am else None, "last_tracked": am[-1] if am else None,
                       "first_planned": pm[0] if pm else None, "last_planned": pm[-1] if pm else None})

    # absence from Outlook: holidays (annual leave + public holidays) and sick leave, per person and month
    absence, ignored, half_days, public = [], [], [], {}
    if outlook_file:
        team = set(levels)                                        # the department head and the team, as listed in DIM_level
        public, leave, ignored, half_days = load_outlook(outlook_file, team)
        seen = {r["month"] for r in actuals} | {r["month"] for r in plan} | {d.strftime("%Y-%m") for d in public} \
            | {d.strftime("%Y-%m") for _, d in leave}
        months = [str(m) for m in pd.period_range(START_MONTH, max(seen), freq="M")]
        days = {}                                                 # (person, month) -> [holiday days, sick days]
        for p in persons:
            for d in public:                                      # a public holiday counts for everyone, in place of any leave
                days.setdefault((p, d.strftime("%Y-%m")), [0.0, 0.0])[0] += 1.0
        for (p, d), kinds in leave.items():
            if p not in persons or d in public:
                continue
            sick = min(1.0, kinds.get("Sick leave", 0.0))
            hol = min(1.0 - sick, kinds.get("Holiday", 0.0))      # at most one day per date
            t = days.setdefault((p, d.strftime("%Y-%m")), [0.0, 0.0])
            t[0] += hol
            t[1] += sick
        for p in persons:
            for m in months:
                hol, sick = days.get((p, m), [0.0, 0.0])
                absence.append({"person": p, "month": m,
                                "holiday_days": round(hol, 2), "holiday_h": round(hol * DAY_H, 2),
                                "sick_leave_days": round(sick, 2), "sick_leave_h": round(sick * DAY_H, 2),
                                "absence_h": round((hol + sick) * DAY_H, 2)})

    tables = {
        "actuals.csv": (actuals, ["month", "person", "project", "subproject", "code", "hours"]),
        "plan.csv": (plan, ["line", "month", "person", "project", "subproject", "code", "hours"]),
        "plan_lines.csv": (lines, ["line", "person", "category_plan", "project", "precision", "description", "type",
                                   "client", "deadline", "status", "approval_level", "value_proposition", "planned_h"]),
        "codes.csv": (codes, ["code", "project", "subproject", "category", "group", "billable", "rule", "in_plan", "in_actuals"]),
        "people.csv": (people, ["person", "level", "first_tracked", "last_tracked", "first_planned", "last_planned"]),
        "absence.csv": (absence, ["person", "month", "holiday_days", "holiday_h", "sick_leave_days", "sick_leave_h", "absence_h"]),
    }
    for name, (rows, cols) in tables.items():
        write_csv(a.bronze / name, rows, cols)
        print(f"{name}: {len(rows)} rows, {(a.bronze / name).stat().st_size / 1024:.0f} KB")

    checks = {
        "codes_to_confirm": [f"{c['project']} / {c['subproject']}" for c in codes if c["rule"].startswith("To confirm")],
        "people_without_plan_lines": [p["person"] for p in people if not p["first_planned"]],
        "people_not_in_DIM_level": [p["person"] for p in people if p["level"] == "Unknown"],
        "outlook_entries_ignored": ignored,
        "outlook_half_days": half_days,
        "public_holidays_loaded": sorted({d.strftime("%Y-%m-%d") for d in public}),
        "plan_absence_dropped_h": dropped_absence_h,
        "tracked_h_by_month": pd.DataFrame(actuals).groupby("month")["hours"].sum().round(1).to_dict() if actuals else {},
        "planned_h_by_month": pd.DataFrame(plan).groupby("month")["hours"].sum().round(1).to_dict() if plan else {},
        "outlook_absence_h_by_month": pd.DataFrame(absence).groupby("month")["absence_h"].sum().round(1).to_dict() if absence else {},
    }
    log = {
        "built": now,
        "script": "ingest.py", "script_sha256": hashlib.sha256(code_text.encode()).hexdigest(),
        "capacity_h": CAPACITY_H, "day_h": DAY_H, "first_month": START_MONTH,
        "inputs": {"personio": [f.name for f in personio_files], "months_from": loaded, "plan": plan_file.name,
                   "outlook": outlook_file.name if outlook_file else None, "dim": dim_files},
        "extracts": extract_stats,
        "rows": {k: len(v[0]) for k, v in tables.items()},
        "checks": checks,
        "code": code_text,
    }
    (a.bronze / "_build_log.json").write_text(json.dumps(log, ensure_ascii=False, indent=1), encoding="utf-8")
    for k, v in checks.items():
        print(f"{k}: {v if v else 'none'}")


if __name__ == "__main__":
    main()
