"""Radar pociągów w Polsce.  pip install gtfs-realtime-bindings tzdata   ->   python radar.py
Źródła: PKP PLK (GTFS та GTFS-RT w opracowaniu mkuran.pl, CC BY 4.0), GPS Koleje Dolnośląskie."""
import csv, gzip, hashlib, io, json, os, re, secrets, threading, time, urllib.request, zipfile
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo
from google.transit import gtfs_realtime_pb2 as rt

STATIC = "https://mkuran.pl/gtfs/polish_trains.zip"
UPDATES = "https://mkuran.pl/gtfs/polish_trains/updates.pb"
KD_GPS = "https://kd.kiedyprzyjedzie.pl/gtfs/kd_transitland/realtime.pb"
GTFSDE = "https://download.gtfs.de/germany/%s_free/latest.zip"
FEEDS = {"pl": ([STATIC], UPDATES), "de": ([GTFSDE % "fv", GTFSDE % "rv"], "https://realtime.gtfs.de/realtime-free.pb")}
PUBLIC = "RENDER" in os.environ  # na serwerze publicznym: bez wysyłania plików, Niemcy w wersji lekkiej
if PUBLIC:
    FEEDS["de"] = ([GTFSDE % "fv"], None)  # tylko dalekobieżne, bez opóźnień
TZ = ZoneInfo("Europe/Warsaw")
HERE = Path(__file__).parent
locks = {c: threading.Lock() for c in [*FEEDS, "fi", "no"]}
MEDIA = Path(__file__).parent / "media"
INDEX = MEDIA / "index.json"
MAX_BYTES = 60 * 1024 * 1024
TYPES = {"jpg": "image/jpeg", "mp4": "video/mp4", "mov": "video/quicktime", "webm": "video/webm"}
media_lock = threading.Lock()

def read_index():
    return json.loads(INDEX.read_text("utf-8")) if INDEX.exists() else []

def write_index(items):
    tmp = INDEX.with_suffix(".tmp")
    tmp.write_text(json.dumps(items, ensure_ascii=False), "utf-8")
    tmp.replace(INDEX)

def extension(head):
    """Typ na podstawie zawartości pliku, nie nazwy."""
    if head[:3] == b"\xff\xd8\xff":
        return "jpg"
    if head[4:8] == b"ftyp":
        brand = head[8:12]
        if brand == b"qt  ":
            return "mov"
        if brand in (b"isom", b"iso2", b"mp41", b"mp42", b"avc1", b"M4V "):
            return "mp4"
    if head[:4] == b"\x1a\x45\xdf\xa3":
        return "webm"
    return None

def owner(token):
    return hashlib.sha256(token.encode()).hexdigest()
cache, scheds = {}, {c: {} for c in FEEDS}

def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": "trainspot-radar/1.0"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read()

# Фінляндія та Норвегія: лише живі GPS-позиції, без розкладу
FI = "https://rata.digitraffic.fi/api/v1/"
NO = "https://api.entur.io/realtime/v2/vehicles/graphql"
NO_QUERY = '{ vehicles(mode: RAIL, maxDataAge: "PT10M") { vehicleId lastUpdated line { publicCode } location { latitude longitude } } }'
memo = {}

def remember(key, ttl, make):
    """Один запит на всіх відвідувачів; якщо джерело впало, до 10 хв віддаємо старе."""
    old = memo.get(key)
    if old and time.time() - old[0] < ttl:
        return old[1]
    try:
        value = make()
    except Exception as e:
        print("Błąd danych:", key, e)
        if not old or time.time() - old[0] > 600:
            raise
        return old[1]
    memo[key] = (time.time(), value)
    return value

def get_json(url, headers, body=None):
    req = urllib.request.Request(url, data=body, headers={"User-Agent": "trainspot-radar/1.0", **headers})
    with urllib.request.urlopen(req, timeout=30) as r:
        data = r.read()
    if data[:2] == b"\x1f\x8b":
        data = gzip.decompress(data)
    return json.loads(data)

def stamp_of(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()

def fi_get(path):
    return get_json(FI + path, {"Digitraffic-User": "trainspotting-map", "Accept-Encoding": "gzip"})

def fi_types():
    return {x["trainNumber"]: (x.get("trainType", ""), x.get("operatorShortCode", "")) for x in fi_get("live-trains")}

def fi_trains():
    try:
        types = remember("fi-types", 300, fi_types)
    except Exception:
        types = {}  # без типів поїзди все одно показуємо
    now, out = time.time(), []
    for x in fi_get("train-locations/latest/"):
        t = stamp_of(x["timestamp"])
        if now - t > 600:
            continue
        cat, op = types.get(x["trainNumber"], ("", ""))
        lon, lat = x["location"]["coordinates"]
        out.append({"id": f"fi{x['trainNumber']}", "cat": cat, "number": str(x["trainNumber"]),
                    "op": op.upper() or "Finland", "lat": lat, "lon": lon, "gps": True, "live": True,
                    "time": t, "speed": x.get("speed")})
    return out

def no_trains():
    d = get_json(NO, {"Content-Type": "application/json", "ET-Client-Name": "trainspotting-map"},
                 json.dumps({"query": NO_QUERY}).encode())
    if d.get("errors"):
        raise ValueError(d["errors"])
    out = []
    for v in d["data"]["vehicles"]:
        p = v.get("location")
        if not p:
            continue
        out.append({"id": "no" + v["vehicleId"], "cat": (v.get("line") or {}).get("publicCode") or "",
                    "number": v["vehicleId"], "op": "Norway", "lat": p["latitude"], "lon": p["longitude"],
                    "gps": True, "live": True, "time": stamp_of(v["lastUpdated"]), "speed": None})
    return out

GPS = {"fi": fi_trains, "no": no_trains}

def cached(url, ttl):
    old = cache.get(url)
    if old and time.time() - old[0] < ttl:
        return old[1]
    try:
        feed = rt.FeedMessage()
        feed.ParseFromString(get(url))
    except Exception as e:
        print("Błąd danych:", url, e)
        feed = old[1] if old else None
    cache[url] = (time.time(), feed)
    return feed

def load(c):
    sched = scheds[c]
    today = datetime.now(TZ).date()
    if sched.get("day") == today:
        return sched
    print("Pobieram rozkład (to może potrwać kilka minut)...")
    try:
        zips = [zipfile.ZipFile(io.BytesIO(get(u))) for u in FEEDS[c][0]]
    except Exception as e:
        if not sched:
            raise
        print("Błąd rozkładu, zostaje poprzedni:", e)
        return sched
    def rows(n):
        # przy kilku paczkach identyfikatory dostają prefiks, żeby się nie zderzały
        for i, z in enumerate(zips):
            if n not in z.namelist():
                continue
            for r in csv.DictReader(io.TextIOWrapper(z.open(n), "utf-8-sig")):
                if len(zips) > 1:
                    if "trip_id" in r:
                        r["rt_id"] = r["trip_id"]
                    for k in ("trip_id", "service_id", "route_id", "stop_id", "agency_id"):
                        if r.get(k):
                            r[k] = f"{i}:{r[k]}"
                yield r
    days = [today - timedelta(1), today, today + timedelta(1)]
    active = {d: set() for d in days}
    for c in rows("calendar.txt"):
        for d in days:
            if c["start_date"] <= f"{d:%Y%m%d}" <= c["end_date"] and c[d.strftime("%A").lower()] == "1":
                active[d].add(c["service_id"])
    for c in rows("calendar_dates.txt"):
        for d in days:
            if c["date"] == f"{d:%Y%m%d}":
                (active[d].add if c["exception_type"] == "1" else active[d].discard)(c["service_id"])
    stops = {s["stop_id"]: (s["stop_name"], float(s["stop_lat"]), float(s["stop_lon"])) for s in rows("stops.txt")}
    routes = {r["route_id"]: r for r in rows("routes.txt")}
    agencies = {a.get("agency_id", ""): a["agency_name"] for a in rows("agency.txt")}
    used = set().union(*active.values())
    trips = {t["trip_id"]: t for t in rows("trips.txt") if t["service_id"] in used}
    times = {}
    for s in rows("stop_times.txt"):
        if s["trip_id"] in trips:
            sec = lambda v: sum(int(x) * m for x, m in zip(v.split(":"), (3600, 60, 1)))
            times.setdefault(s["trip_id"], []).append(
                (int(s["stop_sequence"]), s["stop_id"], sec(s["arrival_time"]), sec(s["departure_time"])))
    for v in times.values():
        v.sort()
    sched.update(day=today, days=days, active=active, stops=stops, routes=routes,
                 agencies=agencies, trips=trips, times=times)
    return sched

def runs(c, ahead=0):
    """Kursy jadące teraz (lub w ciągu `ahead` sekund) z opóźnieniami."""
    s = load(c)
    now = time.time()
    delays, stamp = {}, 0
    feed = cached(FEEDS[c][1], 60) if FEEDS[c][1] else None
    if feed:
        stamp = feed.header.timestamp
        for e in feed.entity:
            if e.HasField("trip_update"):
                u = e.trip_update
                delays[(u.trip.trip_id, u.trip.start_date)] = u
    for day in s["days"]:
        base = datetime(day.year, day.month, day.day, 12, tzinfo=TZ).timestamp() - 12 * 3600
        for tid, trip in s["trips"].items():
            if trip["service_id"] not in s["active"][day] or tid not in s["times"]:
                continue
            t = s["times"][tid]
            if base + t[0][2] > now + ahead + 3600 or base + t[-1][2] < now - 6 * 3600:
                continue
            key = trip.get("rt_id", tid)
            u = delays.get((key, f"{day:%Y%m%d}")) or delays.get((key, ""))
            if u and u.trip.schedule_relationship == rt.TripDescriptor.CANCELED:
                continue
            upd = {}
            for x in (u.stop_time_update if u else []):
                upd[x.stop_sequence if x.HasField("stop_sequence") else x.stop_id] = x
            delay, out = 0, []
            for seq, sid, arr, dep in s["times"][tid]:
                x = upd.get(seq) or upd.get(sid)
                real = []
                for field, plan in (("arrival", base + arr), ("departure", base + dep)):
                    if x and x.HasField(field):
                        ev = getattr(x, field)
                        delay = ev.time - plan if ev.time else ev.delay
                    real.append(plan + delay)
                skipped = x and x.schedule_relationship == 1
                out.append((sid, base + arr, real[0], real[1], skipped))
            yield tid, trip, out, bool(u), stamp

def info(c, tid, trip, live):
    sched = scheds[c]
    r = sched["routes"].get(trip["route_id"], {})
    return {"id": tid, "cat": r.get("route_short_name", ""),
            "number": trip.get("trip_short_name") or (tid if c == "pl" else ""),
            "op": sched["agencies"].get(r.get("agency_id", ""), ""), "live": live}

def trains(c):
    now, result, stamp, gps = time.time(), [], 0, []
    kd = cached(KD_GPS, 20) if c == "pl" else None
    if kd:
        for e in kd.entity:
            v = e.vehicle
            if e.HasField("vehicle") and v.HasField("position") and now - (v.timestamp or now) < 600:
                gps.append({"id": "kd" + e.id, "cat": "KD", "number": v.vehicle.label or v.trip.trip_id,
                            "op": "Koleje Dolnośląskie", "lat": v.position.latitude,
                            "lon": v.position.longitude, "gps": True, "live": True, "time": v.timestamp,
                            "speed": round(v.position.speed * 3.6) if v.position.HasField("speed") else None})
    for tid, trip, st, live, stamp in runs(c):
        if not st[0][3] - 120 <= now <= st[-1][2]:
            continue
        item = info(c, tid, trip, live)
        if gps and "Dolno" in item["op"]:
            continue  # GPS zamiast szacunku
        stops = scheds[c]["stops"]
        for i, (sid, plan, arr, dep, _) in enumerate(st):
            if now <= dep:
                a = st[max(i - 1, 0)]
                p, q = stops[a[0]], stops[sid]
                f = 1 if now >= arr else max(0, min(1, (now - a[3]) / max(arr - a[3], 1)))
                item.update(lat=p[1] + (q[1] - p[1]) * f, lon=p[2] + (q[2] - p[2]) * f,
                            next=q[0], eta=arr, delay=round((arr - plan) / 60),
                            origin=stops[st[0][0]][0], dest=stops[st[-1][0]][0],
                            intl=any(not (49 < stops[x[0]][1] < 54.9 and 14.1 < stops[x[0]][2] < 24.2) for x in st))
                result.append(item)
                break
    return {"trains": result + gps, "stamp": stamp}

def route(c, train):
    """Зупинки поїзда від попередньої до кінцевої, для лінії на карті."""
    now, stops = time.time(), None
    for tid, trip, st, live, _ in runs(c):
        if tid != train or not st[0][3] - 120 <= now <= st[-1][2]:
            continue
        stops = scheds[c]["stops"]
        i = next(i for i, x in enumerate(st) if now <= x[3])
        rest = st[max(i - 1, 0):]
        return {"points": [[stops[x[0]][2], stops[x[0]][1]] for x in rest],
                "dep": rest[0][3], "arr": rest[1][2] if len(rest) > 1 else rest[0][2]}
    return {"points": []}

def board(c, query):
    now, found = time.time(), []
    q = query.strip().lower()
    for tid, trip, st, live, _ in runs(c, 3 * 3600):
        for sid, plan, arr, dep, skipped in st:
            stops = scheds[c]["stops"]
            name = stops[sid][0]
            if not skipped and name.lower() == q and now - 120 <= arr <= now + 3 * 3600:
                found.append({**info(c, tid, trip, live), "station": name, "plan": plan, "eta": arr,
                              "origin": stops[st[0][0]][0], "dest": stops[st[-1][0]][0]})
    return sorted(found, key=lambda x: x["eta"])

class Handler(BaseHTTPRequestHandler):
    timeout = 120

    def reply(self, body, kind="application/json", status=200, extra=()):
        self.send_response(status)
        self.send_header("Content-Type", kind + ("; charset=utf-8" if kind.startswith(("text/", "application/json")) else ""))
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        for k, v in extra:
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def send_media(self, name):
        if not re.fullmatch(r"[0-9a-f]{24}\.(jpg|mp4|mov|webm)", name) or not (MEDIA / name).is_file():
            return self.send_error(404)
        path, kind = MEDIA / name, TYPES[name.rsplit(".", 1)[1]]
        size = path.stat().st_size
        m = re.fullmatch(r"bytes=(\d+)-(\d*)", self.headers.get("Range", ""))
        start, end, status, extra = 0, size - 1, 200, [("Accept-Ranges", "bytes")]
        if m and int(m[1]) < size:  # iPhone odtwarza wideo tylko z Range
            start, end, status = int(m[1]), min(int(m[2] or size - 1), size - 1), 206
            extra.append(("Content-Range", f"bytes {start}-{end}/{size}"))
        with path.open("rb") as f:
            f.seek(start)
            self.reply(f.read(end - start + 1), kind, status, extra)

    def do_POST(self):
        if PUBLIC:
            return self.send_error(403)
        url = urlparse(self.path)
        token = self.headers.get("X-Token", "")
        size = int(self.headers.get("Content-Length") or 0)
        args = {k: v[0].strip() for k, v in parse_qs(url.query).items()}
        if url.path != "/api/media" or len(token) < 16 or not args.get("train") or not args.get("user"):
            return self.send_error(400)
        if not 0 < size <= MAX_BYTES:
            return self.send_error(413)
        data = self.rfile.read(size)
        ext = extension(data[:16])
        if len(data) != size or not ext:
            return self.send_error(415)
        name = f"{secrets.token_hex(12)}.{ext}"
        with media_lock:
            MEDIA.mkdir(exist_ok=True)
            (MEDIA / name).write_bytes(data)
            write_index(read_index() + [{"file": name, "train": args["train"][:60], "op": args.get("op", "")[:80],
                                         "user": args["user"][:30], "at": int(time.time()), "owner": owner(token),
                                         "video": ext != "jpg"}])
        self.reply(b"{}")

    def do_DELETE(self):
        url = urlparse(self.path)
        name = parse_qs(url.query).get("id", [""])[0]
        who = owner(self.headers.get("X-Token", ""))
        with media_lock:
            items = read_index()
            item = next((x for x in items if x["file"] == name and x["owner"] == who), None)
            if url.path != "/api/media" or not item:
                return self.send_error(404)
            write_index([x for x in items if x is not item])
            (MEDIA / name).unlink(missing_ok=True)
        self.reply(b"{}")

    def do_GET(self):
        url = urlparse(self.path)
        try:
            if url.path.startswith("/media/"):
                return self.send_media(url.path[7:])
            if url.path == "/api/media":
                args = parse_qs(url.query)
                who = owner(self.headers.get("X-Token", ""))
                with media_lock:
                    items = read_index()
                if "train" in args:
                    items = [x for x in items if x["train"] == args["train"][0]]
                if "mine" in args:
                    items = [x for x in items if x["owner"] == who]
                out = [{**{k: v for k, v in x.items() if k != "owner"}, "mine": x["owner"] == who}
                       for x in reversed(items)][:100]
                return self.reply(json.dumps(out).encode())
            if url.path == "/":
                body, kind = (HERE / "radar.html").read_bytes(), "text/html"
            elif url.path in ("/api/trains", "/api/board", "/api/route"):
                args = parse_qs(url.query)
                c = args.get("c", ["pl"])[0]
                if c not in FEEDS and not (c in GPS and url.path == "/api/trains"):
                    return self.send_error(404)
                with locks[c]:
                    data = ({"trains": remember(c, 15, GPS[c]), "stamp": 0} if c in GPS else trains(c) if url.path.endswith("trains") else route(c, args.get("id", [""])[0]) if url.path.endswith("route")
                            else board(c, args.get("station", [""])[0]))
                body, kind = json.dumps(data).encode(), "application/json"
            else:
                return self.send_error(404)
        except Exception as e:
            print("Błąd:", repr(e))
            return self.send_error(502)
        self.send_response(200)
        self.send_header("Content-Type", kind + "; charset=utf-8")
        self.end_headers()
        self.wfile.write(body)

if __name__ == "__main__":
    if PUBLIC:
        def warm():
            with locks["pl"]:
                load("pl")
        threading.Thread(target=warm, daemon=True).start()
    else:
        print("Otwórz http://localhost:8000")
        threading.Timer(1, __import__("webbrowser").open, ["http://localhost:8000"]).start()
    ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", 8000))), Handler).serve_forever()
