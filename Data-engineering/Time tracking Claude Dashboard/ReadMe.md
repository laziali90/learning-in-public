## Situation / Issue

The Insights team plans its season (September–August) in an Excel plan: who works on which project, mandate and report, month by month. Time actually spent is tracked in Personio, and absence lives in Outlook calendars. Comparing plan against actuals meant exporting, pivoting and reconciling three sources by hand every month, with several problems:

- Codes did not match between the plan and time tracking.
- Absence could not be seen next to tracked hours.
- There was no single place where the department head and the team could see where time goes on the big projects (such as the UMCC programme).

> **Disclaimer:** This document has been anonymized. References to the originating organization, its internal systems and its people have been replaced with generic placeholders, and no team data is included. It is shared purely to illustrate the pipeline logic, data model and transformation steps.

---

## Solution / Goal

This pipeline is built to:
- Land the three raw sources unchanged in one landing zone: the Personio time-tracking extract, the plan workbook and an Outlook absence pull.
- Keep all mapping logic (billable flag, levels, category codes) in maintained DIM tables instead of hidden inside the plan workbook.
- Transform Landing + DIM with one Python script into six Bronze tables, modelled as a star schema of three fact tables and four dimensions.
- Feed a Claude dashboard that reads Bronze live and works out every figure from it. Its views are:
  - tagging check (tracked hours + absence vs capacity)
  - billable share
  - plan vs actual by category
  - UMCC modules
  - over hours
  - planned capacity
  - report deadlines
  - top 3 workstreams per person
- Re-run every month with the new time-tracking extract. Every input month is replaced, never double counted, and every run leaves a build log with its inputs and checks.

**First created:** December 2026

**Created by / Responsible:** [RVO](https://github.com/laziali90)

**Status:** 🟢 Active

---

## Architecture

```
Sources
  Personio (time tracking)     Plan workbook (Excel)      Outlook calendar
        │ monthly extract            │ when re-planned          │ monthly full pull (Microsoft 365 connector)
        │                            │                          │ outlook_landing.py
        ▼                            ▼                          ▼
SharePoint › Insights team time tracking dashboard
  0_Landing   Input A … Personio extract N.xlsx
              Input B … plan workbook.xlsx                (Plan DAT sheet)
              Input C Outlook absence <date>.csv          (one table per pull)
  DIM         DIM_Billable.xlsx · DIM_level.xlsx · DIM_Insights_subcodes.xlsx
        │
        ▼  ingest.py (Python / pandas)
  1_Bronze    actuals · plan · plan_lines · codes · people · absence   (.csv)
              _build_log.json                              (inputs, checks, script)
        │
        ▼  Microsoft 365 connector (read live, with each reader's access)
Claude dashboard (Claude Data artifact)
  sources.js  one loader per Bronze table: CSV text → typed rows
  metrics.js  metric layer: every figure on the page is calculated here
  views.js    8 views + headline KPIs, filters: period (season to date / month) and person
```

| Layer | Folder | Written by | Holds |
|---|---|---|---|
| Landing | `0_Landing` | People (uploads) and `outlook_landing.py` | Raw sources as delivered, never edited |
| Mapping | `DIM` | People (maintained by hand) | Billable flag, levels, Insights team subcode → category |
| Bronze | `1_Bronze` | `ingest.py` only | Six modelled tables + build log; the only thing the dashboard reads |
| Presentation | Claude dashboard | Dashboard code | Metric layer and views; no data stored, only read from Bronze |

### Transformation rules (`ingest.py`)

- **Personio:**
  - All extracts in Landing are read, oldest first. Each extract's months replace those of earlier extracts.
  - Entries under project `Unassigned` and anything before September 2026 are dropped.
  - Hours are summed by person × month × code.
- **Plan:** Plan DAT lines are kept from September 2026. The plan's own absence lines are dropped, because absence comes from Outlook only.
- **Codes:**
  - The matching key is `project | subproject`. Personio *Attendance Project / Subproject* is matched to the plan's *Project / Project – Precision*, ignoring case, repeated spaces and spaces around `/`.
  - Category and billable come from the DIM tables, then from rules (every `Execution:` code is billable, Acquisition is not).
  - Anything unknown is flagged *To confirm*.
- **Absence (Outlook):**
  - *Holidays* are annual leave plus public holidays.
    - Annual leave is an entry tagged `OOO` or `Out of office`, sent by the department head or a team member. Such invites from anyone else are ignored.
    - A public holiday is an all-day entry with "public holiday" in its name.
  - *Sick leave* is any entry that mentions "sick leave".
  - Each entry is a full day (8.2 h, as in the contract) or a half day (4.1 h): AM, PM, half day, a time span such as `(10-15h)`, or a timed entry of up to 5 h.
  - Entries over several days count each weekday in full. Weekends never count.
  - A person counts at most one day per date. A public holiday takes the place of any leave booked on it.
- **Checks** (printed and saved in `_build_log.json`):
  - codes to confirm
  - people without plan lines or level
  - ignored Outlook entries and half days
  - public holidays loaded
  - plan absence dropped
  - tracked, planned and absence hours by month

### Running it

```bash
# 1. Outlook pull: save each page of the searches "OOO", "out of office", "public holiday" and "sick leave"
#    (1 Sep 2026 – 31 Dec 2027) as JSON, then write the Landing table
python outlook_landing.py --out 0_Landing "OOO=ooo_p1.json" "out of office=ooo2_p1.json" \
    "public holiday=ph_p1.json" "sick leave=sick_p1.json"

# 2. Landing + DIM -> Bronze
python ingest.py --landing 0_Landing --dim DIM --bronze 1_Bronze
```

Every month, when a new Personio extract lands, run the Outlook pull again in full (leave is booked at short notice), rebuild Bronze, and upload it over the old files. The dashboard picks it up the next time it is opened.

The data model is described in [star_schema.md](star_schema.md).

---

## Potential Improvements for the Future

#### Scheduled monthly run
The Outlook pull, the transform and the Bronze upload still run in a Claude chat. A scheduled task could take this over once the code runs from this repository, triggered by a new extract landing in `0_Landing`.

#### Medallion naming
In this project `0_Landing` holds the raw files and `1_Bronze` the modelled tables. In the Social data quality protocol, bronze is the raw layer and silver the cleaned one. Renaming the layers (Landing = bronze, modelled tables = silver) would keep projects consistent.

#### Absence from more than one calendar
The Outlook pull reads one calendar and relies on team members inviting the department head to their leave. A shared team absence calendar, or reading absence directly from the HR system, would remove that dependency.

#### Capacity and the contract day
Capacity is 182 h per person per month, while an absence day counts 8.2 h (the contract day). That gives about 22.2 working days a month. Deriving monthly capacity from working days × 8.2 h would make the two consistent.

#### Company owned storage
Bronze is a set of CSV files in SharePoint, read through each reader's own Microsoft 365 connection. A company database (e.g. Azure SQL) would allow queries, row-level access and one shared connection for the whole team.
