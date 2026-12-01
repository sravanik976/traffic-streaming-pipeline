"""
Quick look at the curated zone with DuckDB: worst windows per segment.

    python scripts/lake_report.py --lake ./data/lake
"""
import argparse

import duckdb


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--lake", default="./data/lake")
    args = p.parse_args()

    metrics = f"{args.lake}/curated/segment_metrics_5m/**/*.parquet"
    con = duckdb.connect()
    print(con.sql(f"""
        select segment_id,
               count(*)                                              as windows,
               round(avg(avg_speed_mph), 1)                          as avg_speed,
               min(avg_speed_mph)                                    as worst_speed,
               max(flow_vphpl)                                       as peak_flow_vphpl,
               sum(case when congestion_level in ('HEAVY','SEVERE') then 1 else 0 end) as congested_windows,
               round(sum(toll_revenue) / 5, 2)                       as approx_toll_revenue
        from read_parquet('{metrics}', hive_partitioning = true)
        group by segment_id
        order by congested_windows desc, segment_id
    """))
    # windows overlap (5 min, sliding 1 min), so revenue is summed 5x; divided back above


if __name__ == "__main__":
    main()
