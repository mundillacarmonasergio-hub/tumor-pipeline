"""Compare pandas INSERT and PostgreSQL COPY on an isolated schema.
Not a full-pipeline benchmark. No production table is modified.
"""
import argparse
import csv
import json
import os
import statistics
import time
import uuid
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from psycopg2 import sql
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

from ingest.ingest import validate_header

load_dotenv()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path)
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    url = URL.create("postgresql+psycopg2", username=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"], host=os.getenv("POSTGRES_HOST","localhost"),
        port=int(os.getenv("POSTGRES_PORT","5440")), database=os.environ["POSTGRES_DB"])
    engine = create_engine(url)
    timings = {"pandas_insert": [], "copy": []}
    try:
        for i in range(args.runs):
            schema = "bench_" + uuid.uuid4().hex
            with engine.connect() as conn:
                tx = conn.begin()
                try:
                    conn.execute(text(f'CREATE SCHEMA "{schema}"'))
                    counts = {}
                    # Alternate order to reduce systematic warm-cache bias.
                    order = ("pandas_insert","copy") if i%2 == 0 else ("copy","pandas_insert")
                    for method in order:
                        start = time.perf_counter()
                        if method == "pandas_insert":
                            df = pd.read_csv(args.csv, dtype=str)
                            df.to_sql(method, conn, schema=schema, index=False, if_exists="fail")
                        else:
                            with args.csv.open("r", encoding="utf-8-sig", newline="") as stream:
                                columns = validate_header(next(csv.reader(stream), []))
                                stream.seek(0)
                                raw = conn.connection.driver_connection
                                with raw.cursor() as cur:
                                    table = sql.Identifier(schema, method)
                                    cur.execute(sql.SQL("CREATE TABLE {} ({})").format(table,
                                        sql.SQL(", ").join(sql.SQL("{} text").format(sql.Identifier(c)) for c in columns)))
                                    command = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT CSV, HEADER TRUE)").format(
                                        table, sql.SQL(", ").join(map(sql.Identifier, columns)))
                                    cur.copy_expert(command.as_string(raw), stream)
                        elapsed = time.perf_counter()-start
                        timings[method].append(elapsed)
                        counts[method] = conn.execute(text(f'SELECT count(*) FROM "{schema}"."{method}"')).scalar_one()
                    if counts["copy"] != counts["pandas_insert"]:
                        raise RuntimeError(f"Row counts disagree: {counts}")
                finally:
                    tx.rollback()
        medians = {k: statistics.median(v) for k,v in timings.items()}
        print(json.dumps({"runs": args.runs, "rows": counts["copy"],
            "seconds_per_run": timings, "median_seconds": medians,
            "copy_speedup_ratio": medians["pandas_insert"]/medians["copy"]}, indent=2))
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
