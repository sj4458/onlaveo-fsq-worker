import gzip
import json
import os
import sys
import urllib.request
import urllib.error
import duckdb

def env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()

def get_latest_overture_release() -> str:
    try:
        req = urllib.request.Request(
            "https://stac.overturemaps.org/catalog.json",
            headers={"User-Agent": "OnlaveoWorker/1.0"},
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            latest = str(data.get("latest") or "").strip()
            if latest:
                return latest
    except Exception as e:
        print(f"STAC lookup fallback ({e})")
    return "2026-12-16.0"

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

    release = get_latest_overture_release()
    s3_path = f"s3://overturemaps-us-west-2/release/{release}/theme=places/type=place/*"
    print(f"Fetching Overture {release} tile ({tile_lat}, {tile_lng}) bbox=[{min_lat},{min_lng}]..[{max_lat},{max_lng}]")

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("INSTALL spatial; LOAD spatial;")
    con.execute("SET s3_region='us-west-2';")

    query = f"""
        SELECT
            id AS source_key,
            upper(coalesce(addresses[1].country, '')) AS country_code,
            coalesce(names.primary, '') AS name_local,
            coalesce(addresses[1].freeform, '') AS address,
            coalesce(addresses[1].locality, '') AS locality,
            coalesce(addresses[1].region, '') AS region_name,
            coalesce(taxonomy.primary, '') AS cat_detail,
            ST_Y(geometry) AS lat,
            ST_X(geometry) AS lng
        FROM read_parquet('{s3_path}', hive_partitioning=1)
        WHERE bbox.xmin BETWEEN {min_lng} AND {max_lng}
          AND bbox.ymin BETWEEN {min_lat} AND {max_lat}
          AND names.primary IS NOT NULL AND names.primary <> ''
          AND coalesce(confidence, 0) >= 0.4
        ORDER BY coalesce(confidence, 0) DESC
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
        if d["source_key"] and d["name_local"] and d["lat"] is not None and d["lng"] is not None:
            rows.append(d)

    print(f"Extracted {len(rows)} Overture places")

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
            "User-Agent": "OnlaveoWorker/1.0",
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
