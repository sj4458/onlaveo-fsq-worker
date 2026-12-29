import gzip
import json
import os
import sys
import urllib.request
import urllib.error
import duckdb

def env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()

def main():
    tile_lat = int(env("TILE_LAT"))
    tile_lng = int(env("TILE_LNG"))
    step = float(env("TILE_STEP", "0.1"))
    webhook_url = env("WEBHOOK_URL")
    webhook_token = env("WEBHOOK_TOKEN")
    max_rows = int(env("MAX_ROWS", "5000"))

    min_lat = round(tile_lat * step, 6)
    max_lat = round((tile_lat + 1) * step, 6)
    min_lng = round(tile_lng * step, 6)
    max_lng = round((tile_lng + 1) * step, 6)

    print(f"Fetching FSQ tile ({tile_lat}, {tile_lng}) bbox=[{min_lat},{min_lng}]..[{max_lat},{max_lng}]")

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET s3_region='us-east-1';")
    con.execute("SET s3_url_style='path';")

    # 최신 Foursquare OS Places 공개 S3 경로 자동 확인 (Apache 2.0)
    s3_base = env("FSQ_S3_GLOB", "s3://fsq-os-places-us-east-1/release/dt=*/places/parquet/*.parquet")

    # 가장 최신 릴리즈 dt= 파티션 찾기
    try:
        dt_rows = con.execute("""
            SELECT DISTINCT regexp_extract(file, 'dt=([0-9-]+)', 1) AS dt
            FROM glob('s3://fsq-os-places-us-east-1/release/dt=*/places/parquet/places-00000.zstd.parquet')
            ORDER BY dt DESC
            LIMIT 1
        """).fetchall()
        if dt_rows and dt_rows[0][0]:
            latest_dt = dt_rows[0][0]
            s3_base = f"s3://fsq-os-places-us-east-1/release/dt={latest_dt}/places/parquet/*.parquet"
            print(f"Using FSQ release dt={latest_dt}")
    except Exception as e:
        print(f"Release discovery fallback ({e}), using glob: {s3_base}")

    query = f"""
        SELECT
            fsq_place_id AS source_key,
            upper(coalesce(country, '')) AS country_code,
            coalesce(name, '') AS name_local,
            coalesce(address, '') AS address,
            coalesce(locality, '') AS locality,
            coalesce(region, '') AS region_name,
            coalesce(CAST(fsq_category_labels AS VARCHAR), '') AS cat_detail,
            CAST(latitude AS DOUBLE) AS lat,
            CAST(longitude AS DOUBLE) AS lng
        FROM read_parquet('{s3_base}', hive_partitioning=true)
        WHERE bbox.ymin <= {max_lat} AND bbox.ymax >= {min_lat}
          AND bbox.xmin <= {max_lng} AND bbox.xmax >= {min_lng}
          AND latitude BETWEEN {min_lat} AND {max_lat}
          AND longitude BETWEEN {min_lng} AND {max_lng}
          AND date_closed IS NULL
          AND name IS NOT NULL AND name <> ''
        LIMIT {max_rows}
    """

    rows = []
    cur = con.execute(query)
    cols = [d[0] for d in cur.description]
    for r in cur.fetchall():
        d = dict(zip(cols, r))
        d["country_code"] = (d["country_code"] or "")[:2]
        d["name_local"] = (d["name_local"] or "").strip()[:190]
        d["address"] = (d["address"] or "").strip()[:255]
        d["locality"] = (d["locality"] or "").strip()[:80]
        d["region_name"] = (d["region_name"] or "").strip()[:60]
        d["cat_detail"] = (d["cat_detail"] or "").strip()[:60]
        if d["source_key"] and d["name_local"]:
            rows.append(d)

    print(f"Extracted {len(rows)} FSQ places")

    payload = json.dumps({
        "tile_lat": tile_lat,
        "tile_lng": tile_lng,
        "state": "done",
        "places": rows,
    }, ensure_ascii=False).encode("utf-8")

    gz_body = gzip.compress(payload, compresslevel=6)
    req = urllib.request.Request(
        webhook_url,
        data=gz_body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Content-Encoding": "gzip",
            "X-FSQ-Token": webhook_token,
            "User-Agent": "OnlaveoFSQWorker/1.0",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            print(f"Webhook OK {resp.status}: {resp.read().decode('utf-8', 'ignore')[:300]}")
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", "ignore")[:500]
        print(f"Webhook HTTP {e.code}: {body}", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    main()
