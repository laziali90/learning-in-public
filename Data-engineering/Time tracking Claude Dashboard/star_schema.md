# Star Schema (Bronze)

`ingest.py` writes six tables to `1_Bronze`: three fact tables and three dimensions. A fourth dimension, Month, is derived on the dashboard. The three facts share the Person and Month dimensions, and actuals and plan also share Code. So strictly this is a small constellation of stars, with one snowflake link from Plan line to Person.

```mermaid
erDiagram
    DIM_PERSON    ||--o{ FACT_ACTUALS  : "person"
    DIM_PERSON    ||--o{ FACT_PLAN     : "person"
    DIM_PERSON    ||--o{ FACT_ABSENCE  : "person"
    DIM_MONTH     ||--o{ FACT_ACTUALS  : "month"
    DIM_MONTH     ||--o{ FACT_PLAN     : "month"
    DIM_MONTH     ||--o{ FACT_ABSENCE  : "month"
    DIM_CODE      ||--o{ FACT_ACTUALS  : "code"
    DIM_CODE      ||--o{ FACT_PLAN     : "code"
    DIM_PLAN_LINE ||--o{ FACT_PLAN     : "line"
    DIM_PERSON    ||--o{ DIM_PLAN_LINE : "person"

    FACT_ACTUALS {
        string month FK "YYYY-MM"
        string person FK
        string code FK "project | subproject"
        string project
        string subproject
        float  hours "Personio, summed"
    }
    FACT_PLAN {
        string line FK "Plan DAT row"
        string month FK
        string person FK
        string code FK
        string project
        string subproject
        float  hours "Plan DAT, absence lines dropped"
    }
    FACT_ABSENCE {
        string person FK
        string month FK
        float  holiday_days
        float  holiday_h
        float  sick_leave_days
        float  sick_leave_h
        float  absence_h "8.2 h a day"
    }
    DIM_PERSON {
        string person PK "3-letter abbreviation"
        string level "from DIM_level"
        string first_tracked
        string last_tracked
        string first_planned
        string last_planned
    }
    DIM_CODE {
        string code PK "project | subproject"
        string project
        string subproject
        string category "from DIM_Insights_subcodes or rules"
        string group
        string billable "from DIM_Billable or rules"
        string rule
        bool   in_plan
        bool   in_actuals
    }
    DIM_PLAN_LINE {
        string line PK
        string person FK
        string category_plan
        string project
        string precision
        string description
        string type
        string client
        date   deadline
        string status
        int    approval_level
        string value_proposition
        float  planned_h
    }
    DIM_MONTH {
        string month PK "YYYY-MM, derived on the dashboard"
        string season "September to August"
    }
```

---

## Keys

| Key | Format | Personio extract | Plan workbook (Plan DAT) | Outlook |
|---|---|---|---|---|
| `person` | 3-letter abbreviation | *Abbreviation* | *Responsible* | first 3 letters of the subject (e.g. `ABC OOO`), else the organizer |
| `code` | `project \| subproject`, lower case after the bar | *Attendance Project* \| *Attendance Subproject* | *Project* \| *Project – Precision* | – |
| `month` | `YYYY-MM` | *Attendance Start Date* | month columns | each weekday of the entry |
| `line` | `L` + Excel row number | – | row of Plan DAT | – |

The subproject part of `code` is normalised before matching: it ignores case, repeated spaces and spaces around `/`. So `Coordination / Admin` in the plan and `Coordination/admin` in Personio become the same code.

---

## Fact tables

### FACT_ACTUALS · `actuals.csv`
**Grain:** person × month × code. **Source:** every Personio extract in Landing; each extract's months replace those of earlier ones.

| Column | Type | Key | Description |
|---|---|---|---|
| month | string | FK → DIM_MONTH | Month of the attendance entry |
| person | string | FK → DIM_PERSON | Personio abbreviation |
| code | string | FK → DIM_CODE | `project \| subproject` |
| project | string | | Attendance project as tracked |
| subproject | string | | Attendance subproject as tracked (`Unassigned` when empty) |
| hours | float | | Hours tracked, summed |

Dropped on load: project `Unassigned`, rows with no hours, anything before September 2026.

### FACT_PLAN · `plan.csv`
**Grain:** plan line × month. **Source:** Plan DAT sheet of the newest plan workbook in Landing.

| Column | Type | Key | Description |
|---|---|---|---|
| line | string | FK → DIM_PLAN_LINE | Plan DAT row (`L007` = Excel row 7) |
| month | string | FK → DIM_MONTH | Plan month |
| person | string | FK → DIM_PERSON | Responsible |
| code | string | FK → DIM_CODE | `project \| subproject` |
| project | string | | Plan project |
| subproject | string | | Project – Precision |
| hours | float | | Planned hours for the month |

Dropped on load: the plan's absence lines (absence comes from Outlook), zero months, anything before September 2026.

### FACT_ABSENCE · `absence.csv`
**Grain:** person × month. **Source:** the newest Outlook pull in Landing (`Input C Outlook absence <date>.csv`).

| Column | Type | Key | Description |
|---|---|---|---|
| person | string | FK → DIM_PERSON | Team member |
| month | string | FK → DIM_MONTH | Month |
| holiday_days | float | | Annual leave (`OOO` / `Out of office`) + public holidays, in days |
| holiday_h | float | | holiday_days × 8.2 |
| sick_leave_days | float | | Entries mentioning sick leave, in days |
| sick_leave_h | float | | sick_leave_days × 8.2 |
| absence_h | float | | holiday_h + sick_leave_h |

A full day counts 8.2 h and a half day 4.1 h. Only weekdays count, and a person counts at most one day per date.

---

## Dimensions

### DIM_PERSON · `people.csv`

| Column | Type | Key | Description |
|---|---|---|---|
| person | string | PK | 3-letter abbreviation |
| level | string | | From `DIM/DIM_level.xlsx` (e.g. Executive, Manager) |
| first_tracked / last_tracked | string | | First and last month with tracked hours |
| first_planned / last_planned | string | | First and last month with planned hours |

### DIM_CODE · `codes.csv`

| Column | Type | Key | Description |
|---|---|---|---|
| code | string | PK | `project \| subproject` |
| project / subproject | string | | Spelling from the plan where it has one, else from Personio |
| category | string | | UMCC · Insights team – Operations · Insights team – Intelligence · Insights team – Absence · Business development – billable · Business development – non-billable |
| group | string | | UMCC, Insights team, or the project itself |
| billable | string | | Billable / Non billable |
| rule | string | | Which rule set the flag: `DIM_Billable`, a named rule, or `To confirm: …` |
| in_plan / in_actuals | bool | | Whether the code appears in each source |

Category and billable are worked out in this order:
1. `Execution: UMCC` → UMCC.
2. `Insights team` subcodes → `DIM/DIM_Insights_subcodes.xlsx`.
3. `DIM/DIM_Billable.xlsx`.
4. Every other `Execution: …` is billable, and `Acquisition` is non-billable.
5. Anything else is flagged *To confirm*.

### DIM_PLAN_LINE · `plan_lines.csv`

| Column | Type | Key | Description |
|---|---|---|---|
| line | string | PK | Plan DAT row |
| person | string | FK → DIM_PERSON | Responsible |
| category_plan, project, precision | string | | Plan classification as entered |
| description, type, client | string | | Report or deliverable description, line type, client |
| deadline | date | | Report release date |
| status | string | | Open · Delivered · Cancelled |
| approval_level | int | | Approval process level 0–3 |
| value_proposition | string | | Empty when "TBC" |
| planned_h | float | | Total planned hours of the line |

### DIM_MONTH (derived, no file)

| Column | Type | Key | Description |
|---|---|---|---|
| month | string | PK | `YYYY-MM` |
| season | string | | September–August (e.g. 26/27) |

The dashboard builds it from the months in the facts. It drives the period filter: season to date, or a single month.

---

## Source DIM files (`DIM` folder)

| File | Columns | Feeds |
|---|---|---|
| `DIM_Billable.xlsx` | Category or project → Billable / Non billable | DIM_CODE.billable |
| `DIM_level.xlsx` | Person → Level | DIM_PERSON.level; also the list of team members whose Outlook leave counts |
| `DIM_Insights_subcodes.xlsx` | Insights team subcode → Category | DIM_CODE.category |
