#!/usr/bin/env python3
"""Build one Citybus route-and-stop file from the government API.

BaSiApp downloads this file. Arrival times still come from the live feed.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.parse import quote

import httpx

BASE = "https://rt.data.gov.hk/v2/transport/citybus"
CONCURRENCY = 8
TIMEOUT = httpx.Timeout(30.0, pool=None)
HONG_KONG = timezone(timedelta(hours=8))
OUT_DIR = Path(__file__).resolve().parent / "dist"
JSON_PATH = OUT_DIR / "citybus.json"
MD5_PATH = OUT_DIR / "citybus.md5"
HEADERS = {"User-Agent": "BaSiApp-citybus-snapshot/1.0"}


async def get_json(client: httpx.AsyncClient, sem: asyncio.Semaphore, url: str) -> dict:
    delay = 1.0
    while True:
        async with sem:
            try:
                response = await client.get(url)
            except httpx.HTTPError as error:
                response = None
                transport_error = error
            else:
                transport_error = None
        if transport_error is not None:
            print(f"retry {url} ({transport_error})", file=sys.stderr)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 120)
            continue
        if response.status_code == 200:
            return response.json()
        if response.status_code in (429, 403, 502, 504):
            print(f"{response.status_code} {url}, wait {delay:.0f}s", file=sys.stderr)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 120)
            continue
        response.raise_for_status()
        raise RuntimeError(f"unexpected status {response.status_code} for {url}")


async def route_stops(
    client: httpx.AsyncClient, sem: asyncio.Semaphore, number: str, direction: str
) -> list[dict]:
    encoded = quote(number, safe="")
    url = f"{BASE}/route-stop/CTB/{encoded}/{direction}"
    payload = await get_json(client, sem, url)
    rows = payload.get("data") or []
    stops = []
    for row in rows:
        stop_id = row.get("stop")
        sequence = row.get("seq")
        if not stop_id or sequence is None:
            continue
        stops.append({"seq": int(sequence), "stop": str(stop_id)})
    stops.sort(key=lambda item: item["seq"])
    return stops


async def stop_place(client: httpx.AsyncClient, sem: asyncio.Semaphore, stop_id: str) -> dict | None:
    encoded = quote(stop_id, safe="")
    payload = await get_json(client, sem, f"{BASE}/stop/{encoded}")
    data = payload.get("data") or {}
    if not data.get("stop"):
        return None
    lat = data.get("lat")
    lng = data.get("long")
    try:
        latitude = float(lat)
        longitude = float(lng)
    except (TypeError, ValueError):
        return None
    return {
        "name_en": data.get("name_en") or "",
        "name_tc": data.get("name_tc") or "",
        "name_sc": data.get("name_sc") or "",
        "lat": latitude,
        "long": longitude,
    }


async def crawl() -> dict:
    sem = asyncio.Semaphore(CONCURRENCY)
    async with httpx.AsyncClient(timeout=TIMEOUT, headers=HEADERS, follow_redirects=True) as client:
        listed = await get_json(client, sem, f"{BASE}/route/CTB")
        records = listed.get("data") or []
        if not records:
            raise SystemExit("Citybus route list was empty")

        async def load_route(record: dict) -> dict:
            number = str(record.get("route") or "")
            try:
                outbound, inbound = await asyncio.gather(
                    route_stops(client, sem, number, "outbound"),
                    route_stops(client, sem, number, "inbound"),
                )
            except Exception as error:
                print(f"route {number} failed: {error}", file=sys.stderr)
                outbound, inbound = [], []
            return {
                "number": number,
                "orig_en": record.get("orig_en") or "",
                "orig_tc": record.get("orig_tc") or "",
                "orig_sc": record.get("orig_sc") or "",
                "dest_en": record.get("dest_en") or "",
                "dest_tc": record.get("dest_tc") or "",
                "dest_sc": record.get("dest_sc") or "",
                "outbound": outbound,
                "inbound": inbound,
            }

        routes = [
            route
            for route in await asyncio.gather(*(load_route(record) for record in records))
            if route["number"] and (route["outbound"] or route["inbound"])
        ]
        if len(routes) < len(records) * 9 // 10:
            raise SystemExit(
                f"only {len(routes)} of {len(records)} routes arrived; keeping the last file"
            )
        stop_ids = sorted(
            {
                stop["stop"]
                for route in routes
                for stop in route["outbound"] + route["inbound"]
            }
        )
        print(f"{len(routes)} routes, {len(stop_ids)} unique stops", file=sys.stderr)

        async def load_stop(stop_id: str) -> tuple[str, dict | None]:
            try:
                return stop_id, await stop_place(client, sem, stop_id)
            except Exception as error:
                print(f"stop {stop_id} failed: {error}", file=sys.stderr)
                return stop_id, None

        loaded = await asyncio.gather(*(load_stop(stop_id) for stop_id in stop_ids))
        stops = {stop_id: place for stop_id, place in loaded if place}
        if len(stops) < len(stop_ids) * 9 // 10:
            raise SystemExit(
                f"only {len(stops)} of {len(stop_ids)} stops arrived; keeping the last file"
            )

        generated = datetime.now(HONG_KONG).replace(microsecond=0).isoformat()
        return {
            "generatedAt": generated,
            "routes": routes,
            "stops": stops,
        }


def write_snapshot(payload: dict) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n"
    digest = hashlib.md5(body.encode("utf-8")).hexdigest()
    previous_digest = MD5_PATH.read_text(encoding="utf-8").strip() if MD5_PATH.exists() else ""
    if JSON_PATH.exists() and previous_digest:
        try:
            previous = json.loads(JSON_PATH.read_text(encoding="utf-8"))
            file_bytes = JSON_PATH.read_bytes()
            checksum_matches = hashlib.md5(file_bytes).hexdigest() == previous_digest
            same_data = previous.get("routes") == payload["routes"] and previous.get("stops") == payload["stops"]
            if same_data and checksum_matches:
                print("snapshot unchanged")
                return
        except (OSError, UnicodeError, json.JSONDecodeError, TypeError):
            pass
    JSON_PATH.write_text(body, encoding="utf-8")
    MD5_PATH.write_text(digest + "\n", encoding="utf-8")
    print(f"wrote {JSON_PATH} ({digest})")


def main() -> None:
    payload = asyncio.run(crawl())
    write_snapshot(payload)


if __name__ == "__main__":
    main()
