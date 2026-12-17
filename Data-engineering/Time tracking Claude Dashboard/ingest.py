"""Insights time dashboard - transform Landing + DIM into a star schema (facts in 1_Bronze, dimensions in DIM).

SharePoint folder "Insights team time tracking dashboard":
  0_Landing/  Input A ... Personio extract(s)      every extract from the first month in DIM_month
              Input B ... plan workbook            Plan DAT sheet; the newest file is the plan
              Input C Outlook absence <date>.csv   one per Outlook pull (outlook_landing.py); the newest is used
  DIM/        kept by hand (xlsx):
                DIM_month              month -> label, season, working days, capacity h, absence day h
                DIM_category           category -> sort order, plan vs actual split, own module view, absence
                DIM_project            project -> category, group, billable, load (keep/drop), item prefix
                DIM_Billable           category or project -> Billable / Non billable
                DIM_Insights_subcodes  Insights team subcode -> category, in top 3
                DIM_level              person -> level (also the team list for Outlook leave)
                DIM_plan_status        Plan DAT status code -> status
                DIM_absence_type       Outlook search text -> absence type, who it counts for
              written by this script (csv, never edited by hand):
                DIM_plan_line, DIM_person, DIM_plan_codes
  1_Bronze/   facts written by this script: FACT_actuals.csv, FACT_plan.csv, FACT_absence.csv, _build_log.json

No dimension lives in this code: every mapping, list and calendar value comes from the DIM tables.
What stays here is logic: how sources are read and matched, and how an Outlook entry is measured.

FACT_actuals is one running record (the single source of truth for tracked hours): each run starts from the
FACT_actuals.csv already in 1_Bronze and only replaces the months that an extract in Landing covers. Months no
extract covers are kept, and the build log lists months added, re-delivered with different hours, and kept.
FACT_plan (newest plan) and FACT_absence (full Outlook pull) are replaced as a whole on every run.

Run:  python ingest.py --landing 0_Landing --dim DIM --bronze 1_Bronze [--export dashboard_copy]
      (with the current 1_Bronze in place: the run reads FACT_actuals.csv before writing the new one;
       --export writes the CSV set that is attached to the dashboard each month)
"""
import argparse, csv, json, re, sys, hashlib, datetime as dt
from pathlib import Path
import pandas as pd

# How an Outlook entry is measured (logic, not a dimension)
WORK_START, WORK_END = 8, 18     # a timed entry is measured between these hours
HALF_DAY_MAX_H = 5               # a timed entry up to this long is a half day, longer is a full day
HALF = re.compile(r"\b(AM|PM)\b|half.?day|\(\d{1,2}\s*-\s*\d{1,2}\s*h\)", re.I)   # half-day markers in a name


def norm(s):
    """Matching key for a code: case, spaces around '/' and repeated spaces ignored."""
    s = re.sub(r"\s*/\s*", "/", str(s or "").strip())
    return re.sub(r"\s+", " ", s).lower()


def month_of(x):
    return pd.Timestamp(x).strftime("%Y-%m")


def yes(v):
    return str(v).strip().lower() in ("yes", "y", "true", "1")


def text(v):
    return "" if v is None or (isinstance(v, float) and pd.isna(v)) else str(v).strip()


# ---------- dimensions ----------

def read_dims(dim):
    def sheet(name):
        f = dim / f"{name}.xlsx"
        if not f.exists():
            sys.exit(f"DIM table missing: {f}")
        return pd.read_excel(f).dropna(how="all"), f.name

    D, files = {}, []
    m, f = sheet("DIM_month"); files.append(f)
    m["Month"] = m["Month"].astype(str).str.slice(0, 7)
    D["month"] = {r["Month"]: {"month": r["Month"], "month_label": text(r["Month label"]), "month_short": text(r["Month short"]),
                               "month_start": pd.Timestamp(r["Month start"]).strftime("%Y-%m-%d"),
                               "month_end": pd.Timestamp(r["Month end"]).strftime("%Y-%m-%d"),
                               "calendar_year": int(r["Calendar year"]), "season": text(r["Season"]),
                               "season_month": int(r["Season month"]), "season_quarter": text(r["Season quarter"]),
                               "working_days": int(r["Working days"]), "capacity_h": float(r["Capacity h"]),
                               "absence_day_h": float(r["Absence day h"])} for _, r in m.iterrows()}
    D["first_month"] = min(D["month"])
    c, f = sheet("DIM_category"); files.append(f)
    D["category"] = {text(r["Category"]): {"category": text(r["Category"]), "sort_order": int(r["Sort order"]),
                                           "in_split": yes(r["In plan vs actual split"]), "own_module_view": yes(r["Own module view"]),
                                           "is_absence": yes(r["Is absence"])} for _, r in c.iterrows()}
    p, f = sheet("DIM_project"); files.append(f)
    D["project"] = [{k: text(r[k]) for k in p.columns} for _, r in p.iterrows()]
    b, f = sheet("DIM_Billable"); files.append(f)
    D["billable"] = {text(k): text(v) == "Billable" for k, v in b.iloc[:, :2].dropna().values}
    s, f = sheet("DIM_Insights_subcodes"); files.append(f)
    D["subcodes"] = {("*" if text(r.iloc[0]) == "*" else norm(r.iloc[0])): {"category": text(r["Category"]), "in_top3": yes(r["In top 3"]),
                                                                           "confirm": yes(r["To confirm"])} for _, r in s.iterrows()}
    l, f = sheet("DIM_level"); files.append(f)
    D["level"] = {text(k): text(v) for k, v in l.iloc[:, :2].dropna().values}
    st, f = sheet("DIM_plan_status"); files.append(f)
    D["status"] = {int(k): text(v) for k, v in st.iloc[:, :2].dropna().values}
    a, f = sheet("DIM_absence_type"); files.append(f)
    rules = []
    for _, r in a.sort_values("Priority", kind="stable").iterrows():
        t = text(r["Search text"])
        pat = r"\b" + re.escape(t) + r"\b" if text(r["Match"]).lower() == "whole word" else re.escape(t)
        rules.append({"text": t, "regex": re.compile(pat, re.I), "body": "body" in text(r["Look in"]).lower(),
                      "type": text(r["Absence type"]), "kind": text(r["Kind"]), "all_day_only": "all-day" in text(r["Entries"]).lower(),
                      "team_only": text(r["Sent by"]).lower() == "team", "everyone": text(r["Counts for"]).lower() == "everyone",
                      "priority": int(r["Priority"])})
    D["absence_rules"] = rules
    D["absence_types"] = list(dict.fromkeys(r["type"] for r in rules))   # in priority order
    return D, files


def project_rule(project, D):
    """First DIM_project row that matches: exact names, then the longest 'starts with', then 'any other'."""
    rows = D["project"]
    exact = [r for r in rows if r["Match"].lower() == "exact" and r["Project"] == project]
    if exact:
        return exact[0]
    starts = sorted((r for r in rows if r["Match"].lower() == "starts with" and project.startswith(r["Project"])),
                    key=lambda r: -len(r["Project"]))
    if starts:
        return starts[0]
    other = [r for r in rows if r["Match"].lower() == "any other"]
    return other[0] if other else None


def classify(project, sub, D):
    """One row of DIM_plan_codes for a project / subproject pair."""
    p, s = str(project).strip(), str(sub).strip()
    rule = project_rule(p, D) or {}
    confirm, in_top3 = yes(rule.get("To confirm", "")), True
    if rule.get("Category", "").lower() == "from dim_insights_subcodes":
        sc = D["subcodes"].get(norm(s)) or D["subcodes"].get("*", {})
        cat, in_top3 = sc.get("category", ""), sc.get("in_top3", True)
        confirm = confirm or sc.get("confirm", False)
        why = "To confirm: new Insights team subcode"
    else:
        cat, why = rule.get("Category", ""), "To confirm: new code"
    per_project = rule.get("Group", "") in ("", "(project)")     # the project is its own group (business development)
    group = p if per_project else rule["Group"]
    if cat in D["billable"]:
        bill, src = D["billable"][cat], "DIM_Billable"
    elif p in D["billable"]:
        bill, src = D["billable"][p], "DIM_Billable"
    else:
        bill, src = rule.get("Billable", "") == "Billable", f"DIM_project: {rule.get('Project', '?')}"
    extra = s and s not in ("Unassigned", p)
    if per_project:
        item = p + (" – " + s if extra else "")
        workstream = p + (": " + s if extra else "")
    else:
        prefix = rule.get("Item prefix to drop", "")
        item = (s[len(prefix):] if prefix and s.startswith(prefix) else s).strip()
        workstream = f"{group}: {item}"
    return {"category": cat, "group": group, "billable": "Billable" if bill else "Non billable",
            "rule": why if confirm else src, "item": item, "workstream": workstream, "in_top3": in_top3}


def dropped(project, D):
    r = project_rule(str(project).strip(), D)
    return bool(r) and r.get("Load", "").lower() == "drop"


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


def load_plan(path, D):
    raw = pd.read_excel(path, sheet_name="Plan DAT")
    raw = raw.loc[:, [c for c in raw.columns if not str(c).startswith("Unnamed")]]
    month_cols = [c for c in raw.columns if isinstance(c, (dt.datetime, pd.Timestamp))]
    lines, plan, dropped_absence_h = [], [], 0.0
    for i, r in raw.reset_index(drop=True).iterrows():
        if pd.isna(r.get("Responsible")) or pd.isna(r.get("Project")):
            continue
        lid = f"L{i + 2:03d}"   # Excel row number in Plan DAT
        project, precision = str(r["Project"]).strip(), str(r["Project - Precision"]).strip()
        if dropped(project, D):
            continue
        hours = {month_of(c): float(r[c]) for c in month_cols
                 if pd.notna(r[c]) and float(r[c]) != 0 and month_of(c) >= D["first_month"]}
        cat = classify(project, precision, D)["category"]
        if D["category"].get(cat, {}).get("is_absence"):
            dropped_absence_h += sum(hours.values())   # absence comes from Outlook only
            continue
        dl = r.get("Deadline / Report release date")
        st = r.get("Deadline / Report release delivery status (0=N, Y=1, Cancelled =2)")
        ap = r.get("Approval process (Level 0 -3)")
        vp = r.get("Value proposition")
        code = f"{project}|{norm(precision)}"
        line = {
            "line": lid, "person": str(r["Responsible"]).strip(), "code": code,
            "category_plan": str(r["Category"]).strip(), "project": project, "precision": precision,
            "description": None if pd.isna(r.get("Project - Description")) else str(r["Project - Description"]).strip(),
            "type": None if pd.isna(r.get("Type")) else str(r["Type"]).strip(),
            "client": None if pd.isna(r.get("TEAM Client")) else str(r["TEAM Client"]).strip(),
            "deadline": None if pd.isna(dl) else pd.Timestamp(dl).strftime("%Y-%m-%d"),
            "status": None if pd.isna(st) else D["status"].get(int(st), str(st)),
            "approval_level": None if pd.isna(ap) else int(ap),
            "value_proposition": None if pd.isna(vp) or str(vp).strip() in ("", "TBC") else str(vp).strip(),
            "planned_h": round(sum(hours.values()), 2),
        }
        lines.append(line)
        for m, h in hours.items():
            plan.append({"line": lid, "month": m, "person": line["person"], "project": project,
                         "subproject": precision, "code": code, "hours": round(h, 2)})
    return lines, plan, round(dropped_absence_h, 2)


def load_personio(path, D):
    df = pd.read_excel(path)
    need = ["Start date", "End date", "Attendance Start Date", "Abbreviation",
            "Attendance Hours Tracked", "Attendance Project", "Attendance Subproject"]
    missing = [c for c in need if c not in df.columns]
    if missing:
        sys.exit(f"{path.name} is missing columns: {missing}")
    first = D["first_month"]
    period = sorted({m for a, b in df[["Start date", "End date"]].dropna().drop_duplicates().values
                     for m in pd.period_range(month_of(a), month_of(b), freq="M").astype(str)})
    stats = {"rows": len(df), "blank_rows": int(df["Attendance Hours Tracked"].isna().sum())}
    df = df[df["Attendance Hours Tracked"].notna() & df["Attendance Start Date"].notna()].copy()
    drop = df["Attendance Project"].map(lambda p: dropped(p, D))
    stats["dropped_h"] = round(float(df.loc[drop, "Attendance Hours Tracked"].sum()), 2)
    df = df[~drop]
    df["month"] = df["Attendance Start Date"].map(month_of)
    stats["before_first_month_h"] = round(float(df.loc[df["month"] < first, "Attendance Hours Tracked"].sum()), 2)
    df = df[df["month"] >= first]
    df["Attendance Subproject"] = df["Attendance Subproject"].fillna("Unassigned")
    g = (df.groupby(["month", "Abbreviation", "Attendance Project", "Attendance Subproject"], as_index=False)
           ["Attendance Hours Tracked"].sum())
    rows = [{"month": m, "person": str(p).strip(), "project": str(pr).strip(), "subproject": str(s).strip(),
             "code": f"{str(pr).strip()}|{norm(s)}", "hours": round(float(h), 2)}
            for m, p, pr, s, h in g.values]
    return rows, [m for m in period if m >= first], stats


def load_outlook(path, team, D):
    """Outlook entries -> days that count for everyone (public holidays) and leave per (person, date)."""
    df = pd.read_csv(path, dtype=str).fillna("")
    first = pd.Timestamp(D["first_month"] + "-01")
    if "body_mentions" in df.columns:
        body = df["body_mentions"].str.lower().str.split(";").map(lambda xs: {x.strip() for x in xs if x.strip()})
    else:   # Landing tables written before body_mentions existed
        body = df.get("mentions_sick_leave", pd.Series([""] * len(df))).map(lambda v: {"sick leave"} if v == "true" else set())
    everyone, leave, ignored, half_days = {}, {}, [], []
    for (_, r), said in zip(df.iterrows(), body):
        if r["is_cancelled"] == "true":
            continue
        subj, allday = r["subject"], r["is_all_day"] == "true"
        rule = next((x for x in D["absence_rules"]
                     if (x["regex"].search(subj) or (x["body"] and x["text"].lower() in said))
                     and (allday or not x["all_day_only"])), None)
        if rule is None:
            continue
        start, end = pd.Timestamp(r["start"]), pd.Timestamp(r["end"])
        days = [d for d in pd.date_range(start.normalize(), (end - pd.Timedelta(seconds=1)).normalize())
                if d.weekday() < 5 and d >= first]
        if rule["everyone"]:
            for d in days:
                everyone[d] = rule["type"]
            continue
        organizer = r["organizer_email"].split("@")[0].upper() if r["organizer_email"] else ""
        tok = re.match(r"\s*([A-Za-z]{3})\b", subj)
        named = tok.group(1).upper() if tok and tok.group(1).upper() in team else None
        if rule["team_only"] and organizer not in team:
            ignored.append(f"{subj} ({r['start'][:10]}, from {r['organizer_name'] or 'unknown'})")   # sent from outside the team
            continue
        person = named or (organizer if organizer in team else None)
        if person is None:
            ignored.append(f"{subj} ({r['start'][:10]}, no team member named)")
            continue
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
            slot[rule["type"]] = max(slot.get(rule["type"], 0.0), unit)   # the same day sent twice counts once
    return everyone, leave, ignored, half_days


# ---------- output ----------

def read_bronze_actuals(bronze):
    """The actuals already in Bronze (empty on the first run)."""
    path = next((p for p in (bronze / "FACT_actuals.csv", bronze / "actuals.csv") if p.exists()), None)
    if path is None:
        return []
    rows = []
    with path.open(encoding="utf-8", newline="") as fh:
        for r in csv.DictReader(fh):
            rows.append({"month": r["month"], "person": r["person"], "project": r["project"],
                         "subproject": r["subproject"], "code": r["code"], "hours": float(r["hours"]),
                         "loaded_from": r.get("loaded_from") or "earlier Bronze"})
    return rows


def month_totals(rows):
    out = {}
    for r in rows:
        out[r["month"]] = round(out.get(r["month"], 0.0) + r["hours"], 2)
    return out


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
    ap.add_argument("--export", type=Path, help="folder for the CSV set attached to the dashboard")
    a = ap.parse_args()
    a.bronze.mkdir(parents=True, exist_ok=True)
    code_text = Path(__file__).read_text(encoding="utf-8")
    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    D, dim_files = read_dims(a.dim)
    personio_files, plan_file, outlook_file = find_inputs(a.landing)
    lines, plan, dropped_absence_h = load_plan(plan_file, D)

    # FACT_actuals: the running record (see the top of this file)
    previous = read_bronze_actuals(a.bronze)
    before = month_totals(previous)
    actuals, extract_stats = list(previous), {}
    loaded = {r["month"]: r["loaded_from"] for r in previous}
    for f in personio_files:
        rows, period, stats = load_personio(f, D)
        for r in rows:
            r["loaded_from"] = f.name
        actuals = [r for r in actuals if r["month"] not in period] + rows
        for m in period:
            loaded[m] = f.name
        extract_stats[f.name] = {"months": period, **stats}
    actuals.sort(key=lambda r: (r["month"], r["person"], r["project"], r["subproject"]))
    after = month_totals(actuals)
    covered = {m for s in extract_stats.values() for m in s["months"]}
    month_log = {
        "added": sorted(m for m in after if m not in before),
        "redelivered_with_new_hours": [f"{m}: {before[m]} h -> {after.get(m, 0)} h" for m in sorted(before)
                                       if m in covered and round(before[m], 1) != round(after.get(m, 0), 1)],
        "kept_from_bronze": sorted(m for m in before if m not in covered),
    }

    # DIM_plan_codes: every project/subproject in either fact, with the plan's spelling where it has one
    labels = {}
    for r in plan + actuals:
        labels.setdefault(r["code"], (r["project"], r["subproject"]))
    in_plan, in_act = {r["code"] for r in plan}, {r["code"] for r in actuals}
    codes = [{"code": k, "project": p, "subproject": s, **classify(p, s, D), "in_plan": k in in_plan, "in_actuals": k in in_act}
             for k, (p, s) in sorted(labels.items())]

    # DIM_person: each person in either fact, with level from DIM_level
    persons = sorted({r["person"] for r in actuals} | {r["person"] for r in plan})
    people = []
    for p in persons:
        am = sorted({r["month"] for r in actuals if r["person"] == p})
        pm = sorted({r["month"] for r in plan if r["person"] == p})
        people.append({"person": p, "level": D["level"].get(p, "Unknown"),
                       "first_tracked": am[0] if am else None, "last_tracked": am[-1] if am else None,
                       "first_planned": pm[0] if pm else None, "last_planned": pm[-1] if pm else None})

    # FACT_absence: days and hours per absence type (DIM_absence_type), person and month
    types = D["absence_types"]
    slug = {t: re.sub(r"\W+", "_", t.lower()).strip("_") for t in types}
    prio = {}
    for x in D["absence_rules"]:
        prio.setdefault(x["type"], x["priority"])
    absence, ignored, half_days, everyone, no_day_h = [], [], [], {}, set()
    if outlook_file:
        team = set(D["level"])                                    # the department head and the team, as listed in DIM_level
        everyone, leave, ignored, half_days = load_outlook(outlook_file, team, D)
        seen = {r["month"] for r in actuals} | {r["month"] for r in plan} | {d.strftime("%Y-%m") for d in everyone} \
            | {d.strftime("%Y-%m") for _, d in leave}
        months = [str(m) for m in pd.period_range(D["first_month"], max(seen), freq="M")]
        days = {}                                                 # (person, month) -> {type: days}
        for p in persons:
            for d, t in everyone.items():                         # counts for everyone, in place of any leave that day
                k = days.setdefault((p, d.strftime("%Y-%m")), {})
                k[t] = k.get(t, 0.0) + 1.0
        for (p, d), kinds in leave.items():
            if p not in persons or d in everyone:
                continue
            left, k = 1.0, days.setdefault((p, d.strftime("%Y-%m")), {})
            for t in sorted(kinds, key=lambda t: prio[t]):        # at most one day per date, by priority
                u = min(left, kinds[t]); left -= u
                k[t] = k.get(t, 0.0) + u
        for p in persons:
            for m in months:
                if m not in D["month"]:
                    no_day_h.add(m)
                    continue
                day_h, k, row = D["month"][m]["absence_day_h"], days.get((p, m), {}), {"person": p, "month": m}
                for t in types:
                    row[f"{slug[t]}_days"] = round(k.get(t, 0.0), 2)
                    row[f"{slug[t]}_h"] = round(k.get(t, 0.0) * day_h, 2)
                row["absence_h"] = round(sum(k.values()) * day_h, 2)
                absence.append(row)
    absence_cols = ["person", "month"] + [c for t in types for c in (f"{slug[t]}_days", f"{slug[t]}_h")] + ["absence_h"]

    facts = {
        "FACT_actuals.csv": (actuals, ["month", "person", "project", "subproject", "code", "hours", "loaded_from"]),
        "FACT_plan.csv": (plan, ["line", "month", "person", "project", "subproject", "code", "hours"]),
        "FACT_absence.csv": (absence, absence_cols),
    }
    dims = {
        "DIM_plan_line.csv": (lines, ["line", "person", "code", "category_plan", "project", "precision", "description", "type",
                                      "client", "deadline", "status", "approval_level", "value_proposition", "planned_h"]),
        "DIM_person.csv": (people, ["person", "level", "first_tracked", "last_tracked", "first_planned", "last_planned"]),
        "DIM_plan_codes.csv": (codes, ["code", "project", "subproject", "category", "group", "billable", "rule", "item",
                                       "workstream", "in_top3", "in_plan", "in_actuals"]),
    }
    for folder, tables in ((a.bronze, facts), (a.dim, dims)):
        for name, (rows, cols) in tables.items():
            write_csv(folder / name, rows, cols)
            print(f"{folder.name}/{name}: {len(rows)} rows, {(folder / name).stat().st_size / 1024:.0f} KB")
    if a.export:   # the set attached to the dashboard: facts, generated dims, and the kept dims it reads
        a.export.mkdir(parents=True, exist_ok=True)
        for name, (rows, cols) in {**facts, **dims}.items():
            write_csv(a.export / name, rows, cols)
        mcols = list(next(iter(D["month"].values())).keys())
        write_csv(a.export / "DIM_month.csv", [D["month"][m] for m in sorted(D["month"])], mcols)
        write_csv(a.export / "DIM_category.csv", sorted(D["category"].values(), key=lambda r: r["sort_order"]),
                  ["category", "sort_order", "in_split", "own_module_view", "is_absence"])
        print(f"export: {len(list(a.export.glob('*.csv')))} files in {a.export}")

    used_cats = {c["category"] for c in codes}
    data_months = {r["month"] for r in actuals} | {r["month"] for r in plan}
    checks = {
        "actuals_months": month_log,
        "codes_to_confirm": [f"{c['project']} / {c['subproject']}" for c in codes if c["rule"].startswith("To confirm")],
        "categories_not_in_DIM_category": sorted(used_cats - set(D["category"])),
        "months_not_in_DIM_month": sorted((data_months - set(D["month"])) | no_day_h),
        "people_without_plan_lines": [p["person"] for p in people if not p["first_planned"]],
        "people_not_in_DIM_level": [p["person"] for p in people if p["level"] == "Unknown"],
        "outlook_entries_ignored": ignored,
        "outlook_half_days": half_days,
        "outlook_days_for_everyone": sorted(f"{d:%Y-%m-%d} {t}" for d, t in everyone.items()),
        "plan_absence_dropped_h": dropped_absence_h,
        "tracked_h_by_month": pd.DataFrame(actuals).groupby("month")["hours"].sum().round(1).to_dict() if actuals else {},
        "planned_h_by_month": pd.DataFrame(plan).groupby("month")["hours"].sum().round(1).to_dict() if plan else {},
        "absence_h_by_month": pd.DataFrame(absence).groupby("month")["absence_h"].sum().round(1).to_dict() if absence else {},
    }
    log = {
        "built": now,
        "script": "ingest.py", "script_sha256": hashlib.sha256(code_text.encode()).hexdigest(),
        "inputs": {"personio": [f.name for f in personio_files], "months_from": loaded, "plan": plan_file.name,
                   "outlook": outlook_file.name if outlook_file else None, "dim": dim_files},
        "extracts": extract_stats,
        "rows": {k: len(v[0]) for k, v in {**facts, **dims}.items()},
        "checks": checks,
        "code": code_text,
    }
    (a.bronze / "_build_log.json").write_text(json.dumps(log, ensure_ascii=False, indent=1), encoding="utf-8")
    for k, v in checks.items():
        print(f"{k}: {v if v else 'none'}")


if __name__ == "__main__":
    main()
