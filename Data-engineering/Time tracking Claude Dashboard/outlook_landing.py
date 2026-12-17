"""Insights time dashboard - Outlook absence pull -> Landing table (Input C).

Takes the raw results of calendar searches on the department head's Outlook calendar (one JSON file per search
page, as the Microsoft 365 connector returns them) and writes one Landing table per pull:

    0_Landing/Input C Outlook absence <YYYY-MM-DD>.csv

Searches to run each time (a full download, so leave booked or changed since the last pull is caught):
    every "Search text" in DIM/DIM_absence_type.xlsx, from the first month in DIM_month to 31 December
    of next year. Run it with every new month of time tracking data.
Team members send the department head invites such as "ABC OOO", "ABC OOO - PM", "ABC - OOO (10-15h)" or "Out of office";
HR sends the public holidays as all-day entries ("... - Public Holiday").

Only the event fields the transform needs are kept: no bodies (only which DIM_absence_type texts marked
"subject or body" the body mentions), no attendee lists, no event ids (an event found by several searches is
written once). Which entries count as absence, and how many hours, is decided in ingest.py from DIM_absence_type.

Run:  python outlook_landing.py --dim DIM --out 0_Landing "OOO=ooo_p1.json" "out of office=ooo2_p1.json" ...
"""
import argparse, csv, json, datetime as dt
import pandas as pd
from pathlib import Path
from zoneinfo import ZoneInfo

COLUMNS = ["pulled_at", "search_terms", "subject", "organizer_email", "organizer_name",
           "start", "end", "time_zone", "is_all_day", "show_as", "is_cancelled", "categories", "body_mentions"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True, help="Landing folder")
    ap.add_argument("--dim", required=True, help="DIM folder (reads DIM_absence_type.xlsx)")
    ap.add_argument("pages", nargs="+", help="TERM=path of one search result page (JSON list)")
    a = ap.parse_args()
    now = dt.datetime.now(ZoneInfo("Europe/Zurich"))
    rules = pd.read_excel(f"{a.dim}/DIM_absence_type.xlsx").dropna(how="all")
    body_terms = [str(t).strip().lower() for t, where in rules[["Search text", "Look in"]].values if "body" in str(where).lower()]
    events = {}
    for spec in a.pages:
        term, path = spec.split("=", 1)
        for e in json.loads(Path(path).read_text()):
            if "id" not in e or "subject" not in e:
                continue   # paging footer
            row = events.get(e["id"])
            if row:
                if term not in row["search_terms"].split("; "):
                    row["search_terms"] += "; " + term
                continue
            events[e["id"]] = {
                "pulled_at": now.isoformat(timespec="seconds"),
                "search_terms": term,
                "subject": (e.get("subject") or "").strip(),
                "organizer_email": o if "@" in (o := (e.get("organizer") or "").lower()) else "",
                "organizer_name": e.get("organizerName") or "",
                "start": e["start"]["dateTime"][:19],
                "end": e["end"]["dateTime"][:19],
                "time_zone": e["start"].get("timeZone", ""),
                "is_all_day": str(bool(e.get("isAllDay"))).lower(),
                "show_as": e.get("showAs") or "",
                "is_cancelled": str(bool(e.get("isCancelled"))).lower(),
                "categories": "; ".join(e.get("categories") or []),
                # the body itself is not kept, only which body-searched texts it mentions
                "body_mentions": "; ".join(t for t in body_terms if t in f"{e.get('subject') or ''} {e.get('summary') or ''}".lower()),
            }
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    f = out / f"Input C Outlook absence {now:%Y-%m-%d}.csv"
    rows = sorted(events.values(), key=lambda r: (r["start"], r["subject"]))
    with f.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=COLUMNS)
        w.writeheader()
        w.writerows(rows)
    print(f"{f.name}: {len(rows)} events")


if __name__ == "__main__":
    main()
