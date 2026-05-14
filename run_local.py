"""
run_local.py — local repair runner for etl-flowaccount (Prefect v3).

Usage:
    python run_local.py --flow fact_facashinvoice --start 2024-01-01 --end 2024-01-31
    python run_local.py --flow map_flowaccount_saleorder
    python run_local.py --flow fact_faproduct --full

Arguments:
    --flow      Flow name suffix (e.g. fact_facashinvoice, map_flowaccount_saleorder)
    --start     Start date YYYY-MM-DD  (optional, runs day-by-day if combined with --end)
    --end       End date   YYYY-MM-DD  (optional)
    --full      Set JOB_FULL_DATA=1 (full historical load)

Environment (via .env or shell exports):
    CI_COMMIT_BRANCH   develop | main
    GOOGLE_APPLICATION_CREDENTIALS  (if not using Workload Identity locally)
"""

import argparse
import os
import sys
from datetime import date, timedelta

sys.path.append("./")


def parse_args():
    parser = argparse.ArgumentParser(description="Local repair runner — etl-flowaccount")
    parser.add_argument("--flow", required=True, help="Flow name suffix (e.g. fact_facashinvoice)")
    parser.add_argument("--start", default=None, help="Start date YYYY-MM-DD")
    parser.add_argument("--end", default=None, help="End date YYYY-MM-DD")
    parser.add_argument("--full", action="store_true", help="Full data load (JOB_FULL_DATA=1)")
    return parser.parse_args()


FLOW_MAP = {
    "fact_fabillingnotesinvoice":     "flows.etl_flowaccount_dwh_fact_fabillingnotesinvoice:etl_flowaccount_dwh_fact_fabillingnotesinvoice",
    "fact_fabillingnotesinvoiceitem": "flows.etl_flowaccount_dwh_fact_fabillingnotesinvoiceitem:etl_flowaccount_dwh_fact_fabillingnotesinvoiceitem",
    "fact_facashinvoice":             "flows.etl_flowaccount_dwh_fact_facashinvoice:etl_flowaccount_dwh_fact_facashinvoice",
    "fact_facashinvoiceitem":         "flows.etl_flowaccount_dwh_fact_facashinvoiceitem:etl_flowaccount_dwh_fact_facashinvoiceitem",
    "fact_facontact":                 "flows.etl_flowaccount_dwh_fact_facontact:etl_flowaccount_dwh_fact_facontact",
    "fact_facreditnotesinvoice":      "flows.etl_flowaccount_dwh_fact_facreditnotesinvoice:etl_flowaccount_dwh_fact_facreditnotesinvoice",
    "fact_facreditnotesinvoiceitem":  "flows.etl_flowaccount_dwh_fact_facreditnotesinvoiceitem:etl_flowaccount_dwh_fact_facreditnotesinvoiceitem",
    "fact_faproduct":                 "flows.etl_flowaccount_dwh_fact_faproduct:etl_flowaccount_dwh_fact_faproduct",
    "fact_faquotation":               "flows.etl_flowaccount_dwh_fact_faquotation:etl_flowaccount_dwh_fact_faquotation",
    "fact_faquotationdocrefs":        "flows.etl_flowaccount_dwh_fact_faquotationdocrefs:etl_flowaccount_dwh_fact_faquotationdocrefs",
    "fact_faquotationitem":           "flows.etl_flowaccount_dwh_fact_faquotationitem:etl_flowaccount_dwh_fact_faquotationitem",
    "fact_fataxinvoice":              "flows.etl_flowaccount_dwh_fact_fataxinvoice:etl_flowaccount_dwh_fact_fataxinvoice",
    "fact_fataxinvoiceitem":          "flows.etl_flowaccount_dwh_fact_fataxinvoiceitem:etl_flowaccount_dwh_fact_fataxinvoiceitem",
    "map_flowaccount_saleorder":      "flows.etl_flowaccount_dwh_map_flowaccount_saleorder:etl_flowaccount_dwh_map_flowaccount_saleorder",
}


def load_flow_fn(flow_key):
    if flow_key not in FLOW_MAP:
        print(f"[ERROR] Unknown flow '{flow_key}'. Valid options:")
        for k in sorted(FLOW_MAP):
            print(f"  {k}")
        sys.exit(1)

    module_path, fn_name = FLOW_MAP[flow_key].rsplit(":", 1)
    import importlib
    mod = importlib.import_module(module_path)
    return getattr(mod, fn_name)


def date_range(start_str, end_str):
    start = date.fromisoformat(start_str)
    end = date.fromisoformat(end_str)
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


def run(flow_fn, year=None, month=None, day=None, full_data="0"):
    os.environ["JOB_YEAR"] = str(year) if year else "None"
    os.environ["JOB_MONTH"] = str(month) if month else "None"
    os.environ["JOB_DAY"] = str(day) if day else "None"
    os.environ["JOB_FULL_DATA"] = full_data

    label = f"year={year} month={month} day={day} full={full_data}"
    print(f"\n>>> Running {flow_fn.__name__}  [{label}]")
    flow_fn()
    print(f"<<< Done  [{label}]")


def main():
    args = parse_args()

    # load .env if present
    env_file = os.path.join(os.path.dirname(__file__), ".env")
    if os.path.exists(env_file):
        with open(env_file) as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    os.environ.setdefault(k.strip(), v.strip())

    flow_fn = load_flow_fn(args.flow)
    full_data = "1" if args.full else "0"

    if args.start and args.end:
        for d in date_range(args.start, args.end):
            run(flow_fn, year=d.year, month=d.month, day=d.day, full_data=full_data)
    elif args.start:
        d = date.fromisoformat(args.start)
        run(flow_fn, year=d.year, month=d.month, day=d.day, full_data=full_data)
    elif args.full:
        run(flow_fn, full_data="1")
    else:
        # default: yesterday (same as scheduled run)
        run(flow_fn, full_data=full_data)


if __name__ == "__main__":
    main()
