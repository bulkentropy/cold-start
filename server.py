"""MG Program — L0 enrolment funnels + L1 leading-metrics dashboard.

Single-file, stdlib-only web server (same pattern as the MBG TV dashboard):
  GET /         -> dashboard HTML (index.html)
  GET /data     -> current numbers as JSON (served from a 60-min cache)
  GET /refresh  -> force a full re-query now, then return fresh JSON

L0 replicates github.com/kushagraagarwal-11/mbg-tv-wall exactly:
frozen cohort (469 flow-1 + 100 flow-2), CleverTap App Launched / InApp_Shown
via the partner<->identity map, per-screen beacons from mbg_screen_log
intersected with the cohort, opt-ins from mg_optins, audit stages from
campaign_partners scoped to the MG campaign.

L1 is anchored on BOOKING CONFIRM (fct_booking_window, test-LCO excluded): a
booking counts iff its connection's CURRENT TAS task belongs to an enrolled
CSP (opted-in + audit done). Both attribution modes are computed: cohort
(everything on the booking day) and event (each event on its own day).
Only complete IST calendar days are kept.

Secrets from C:\credentials\.env: METABASE_API_KEY,
PROD_SUPABASE_SERVICE_ROLE_KEY (audit db). Portal read uses its public
publishable key unless SUPABASE_PORTAL_SERVICE_KEY is set.
"""
import base64
import gzip
import hashlib
import hmac
import json
import math
import os
import re
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from http.cookies import SimpleCookie
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

try:
    from dotenv import load_dotenv
    load_dotenv(r"C:\credentials\.env")
except ImportError:
    pass  # on Railway the vars come from the service config

# ----------------------------------------------------------------------------
# CONFIG
# ----------------------------------------------------------------------------
PORT = int(os.environ.get("PORT", 8090))
CACHE_TTL_S = 60 * 60
# Background warmer is idle in this IST hour window; a visitor still triggers an
# on-demand rebuild. Cuts ~1/3 of the Snowflake runs nobody reads (Snowflake cost review, Oct 2026).
WARM_QUIET_HOURS = (23, 7)
IST = timezone(timedelta(hours=5, minutes=30))

METABASE_URL = os.environ.get("METABASE_URL", "https://metabase.wiom.in")
METABASE_DB = 113

SUPABASE_AUDIT_URL = os.environ.get("SUPABASE_AUDIT_URL", "https://gonqnxpdtvjydppbrnie.supabase.co")
SUPABASE_PORTAL_URL = os.environ.get("SUPABASE_PORTAL_URL", "https://oobaxfbsmqhdaligebmg.supabase.co")

MG_CAMPAIGN_ID = "108a08d1-749a-4236-a0e9-fd4f1d3c6a27"   # 04-Jun-2026-1080-AllAudit-Kushagra
GOLIVE = "2026-07-01 09:00"                                # IST, as in the TV wall
BANNER_F1 = ["1782846718"]
BANNER_F2 = ["1782823566"]

L1_START = "2026-06-24"        # pre-period start (last 7 days of June)

# In-app HOME-BANNER opens (custom native event `banner_opened`) — the L0 card is a
# reproduction of CleverTap board 1783687017 ("Wiom CSP → MBG Board"), per
# mbg_click_funnel_LOGIC.md. See sql/l0_banner.sql for the full reasoning.
#
# ALL USERS, NO COHORT FILTER: the board's cards carry no CSP segment, and the card
# matches that so portal and board agree. It is therefore not a reach % — there is no
# denominator. (The push-click funnel that used to sit beside this was removed 16 Jul:
# the logic doc covers the banner only. Push reach is no longer computed anywhere.)
#
# SUPERSET: `banner_opened` covers every home banner, not just MBP — its `banner`
# property is a per-CSP uuid, so nothing in CleverTap marks an open as MBP.
BANNER_START = "2026-07-10"          # the board's window: "After Jul 09, 2026"
MBG_BOARD_URL = "https://eu1.dashboard.clevertap.com/44Z-644-777Z/dashboards/custom/1783687017"

# Sehat MG enrollment funnel (sign-up feed) — the second initiative's opt-in tracker,
# a warehouse-computed recreation of vikaswiom.github.io/wiom-csp-guarantee-campaign.
# See sql/sehat_funnel.sql. Awaiting-data until the CleverTap events sync (launch 16 Jul).
SEHAT_START = "2026-07-16"           # campaign go-live
# The six funnel events, in order (key, label, CleverTap event name).
SEHAT_STEPS = [
    ("reached",        "Reached",           "Sehat_View_education"),
    ("learn_more",     "Learn more",        "Sehat_Learn_More"),
    ("view_plan",      "Viewed plan",       "Sehat_View_plan"),
    ("start_quiz",     "Started quiz",      "Sehat_Start_Quiz"),
    ("quiz_complete",  "Completed quiz",    "Sehat_Quiz_Complete"),
    ("enrolled",       "Enrolled (opt-in)", "Sehat_OptIn"),
]
EVENT_TO_STEP = {ev: key for key, _, ev in SEHAT_STEPS}
# Two cohorts. `eligible` is the addressable count from the provision (the 99-CSP
# launch cohort: 61 Track A + 37 Track B; the 1 unclassified CSP has no track).
# creative = the source repo's live in-app flow, embedded as a phone-frame iframe.
SEHAT_COHORTS = [
    {"key": "sehat_optical", "label": "Optical Power", "suffix": "low",
     "desc": "Track A · Ilaaj — CSPs whose Optical Power is low", "color": "#D9008D",
     "eligible": 61,
     "creative": "https://vikaswiom.github.io/wiom-csp-guarantee-campaign/index.html"},
    {"key": "sehat_sla", "label": "Service SLA", "suffix": "poor",
     "desc": "Track B · Fit rakhna — CSPs whose Service SLA is poor", "color": "#2563EB",
     "eligible": 37,
     "creative": "https://vikaswiom.github.io/wiom-csp-guarantee-campaign/sla.html"},
]

# Sehat MG observation layer — day-on-day quality trend per cohort (card 11616 logic,
# rolled per day). Cohort membership + opt-in status come from the "Sehat MG" tab of
# the offer sheet, read LIVE via gviz so the opted-vs-not split lights up the moment
# the "Opted in" column is populated; falls back to data/sehat_cohort.json.
SEHAT_SHEET_ID = "1XHqjybQYKyfCpgdraPiL32GBm2R2wf-CguxlHalmu8M"
SEHAT_SHEET_GID = "1116493306"
SEHAT_SHEET_URL = (f"https://docs.google.com/spreadsheets/d/{SEHAT_SHEET_ID}"
                   f"/edit?gid={SEHAT_SHEET_GID}#gid={SEHAT_SHEET_GID}")

# Install-MG L0 funnel — 'MG Campaign — per-CSP funnel' tab of the same workbook,
# read LIVE via gviz. One row per enrolled/candidate CSP; columns (2 new cols were
# inserted at D=Cohort, E=Has app, so everything from Flow onward shifted right):
#   A Partner ID · B CSP ID · C Name · D Cohort · E Has app · F Flow ·
#   G Furthest screen · H Viewed · I Quiz started · J Opted in ·
#   K Audit started · L Audit done / Enrolled · M Enrolment date
# Enrolled (the L1 base) = col L == 'ENROLLED'. Funnels are split by cohort.
MG_FUNNEL_GID = "1958482217"
MG_FUNNEL_URL = (f"https://docs.google.com/spreadsheets/d/{SEHAT_SHEET_ID}"
                 f"/edit?gid={MG_FUNNEL_GID}#gid={MG_FUNNEL_GID}")
# ---- MG un-enrolment (FPV / Enforcement Hub) -------------------------------
# CSPs removed from the MG programme after a confirmed FPV case resolved with
# recovery (uncontested, or contested and turned down) — see the Enforcement Hub's
# "Remove from MG" list. The pilot sheet carries a tab of the same name; it is read
# LIVE by TAB NAME (not gid) so a newly created tab needs no code change here.
# Expected headers (matched case-insensitively, order-independent):
#   Partner ID · CSP name · Removed on · Reason · Violation · Amount recovered
# A removed CSP drops out of the CURRENT (August//onward) enrolled base, so the gate,
# NSM and payout stop counting them. July stays as-disbursed and is NOT re-scored.
MG_REMOVED_SHEET = "1nr3QGLaKnt_vY_VoMp5_wWyzkhNSRfEqWtjyIsyW4fo"   # Enforcement Hub, synced hourly
MG_REMOVED_GID = "0"
MG_REMOVED_URL = ("https://docs.google.com/spreadsheets/d/%s/edit?gid=%s"
                  % (MG_REMOVED_SHEET, MG_REMOVED_GID))
# The lead's terminal event, in IST, or NULL while it is still running. Substituted as
# {TERMINAL_D} into l1_status.sql and gate_daily.sql so the gate snapshot and the daily
# reconstruction cannot drift apart — they MUST use the same definition. Replaces
# MAX(UPDATED_AT), which moved whenever a row was touched for any reason (BUG-571).
TERMINAL_D_SQL = """IFF(MAX(c.INSTALLATION_COMPLETED_AT) IS NULL
          AND MAX(c.FAILURE_REPORTED_AT) IS NULL
          AND MAX(c.DISMISSED_AT) IS NULL, NULL,
          TO_DATE(DATEADD(minute, 330, GREATEST(
            COALESCE(MAX(c.INSTALLATION_COMPLETED_AT), '1900-01-01'::timestamp_tz),
            COALESCE(MAX(c.FAILURE_REPORTED_AT),       '1900-01-01'::timestamp_tz),
            COALESCE(MAX(c.DISMISSED_AT),              '1900-01-01'::timestamp_tz)))))"""

MG_REMOVED_FALLBACK = "mg_removed.json"       # local dev copy; gitignored, see MG_REMOVED_OBJECT
MG_REMOVED_OBJECT = "enforcement/mg_removed.json"   # snapshot in the private cs-docs bucket
# Share the sheet with this service account (Viewer) to make the read genuinely live:
MG_SHEET_READER = "sheet-device-collection@e-caldron-489406-t5.iam.gserviceaccount.com"

SEHAT_OBS_START = "2026-07-01"        # a pre-launch baseline, then across the cycle
SEHAT_GATE = 80                        # the payout gate on both tracks (≥80%)
# metric spec per cohort: which quality table + columns + rolling window feed the trend
SEHAT_QUALITY = {
    "sehat_optical": {"table": "TELEMETRY_ROLLUP_RECORDS", "good": "OPTICAL_NUMERATOR",
                      "total": "OPTICAL_DENOMINATOR", "datecol": "SIGNAL_DATE", "window": 15,
                      "metric": "Optical Power", "unit": "% in-range pings · 15-day rolling"},
    "sehat_sla":     {"table": "COMPLAINT_RESOLUTION_LEDGER", "good": "IFF(RESOLVED_WITHIN_TAT,1,0)",
                      "total": "1", "datecol": "OPENED_AT", "window": 60,
                      "metric": "Service SLA", "unit": "% resolved in 4h TAT · 60-day rolling"},
}
# Board snapshot from the logic doc, for the card's parity note. STATIC — it is a
# 15-Jul reading, labelled as such on the card; it does not track the live board.
BOARD_SNAPSHOT = {"date": "2026-07-15", "opens": 2394, "users": 398}
PRE_END = "2026-06-30"         # inclusive
POST_START = "2026-07-01"
# Belief-cohort before/after cut: matured pre-window vs the live post-window.
COHORT_BEFORE = ("2026-06-01", "2026-06-15")
# CSP-status (moved/ignition/demand) before vs after: two equal 7-day windows.
IGN_BEFORE = ("2026-06-01", "2026-06-30")   # whole of June
IGN_AFTER = ("2026-07-01", None)            # 1 July to date (end filled at runtime)
# week-on-week ignition windows: (start, end, label, tasks-key, installs-key in l1_status)
NL = chr(10)
WEEK_ANCHOR = "2026-07-01"      # programme go-live; every week window steps from here
WEEK_BASELINE = ("2026-06-24", "2026-06-30")   # the pre-launch week, always kept as reference
WEEK_SHOW = 7                  # recent weeks shown alongside the baseline


def _build_ign_weeks(today=None):
    """Rolling week windows: the pre-launch baseline plus the most recent WEEK_SHOW
    weeks up to and including the one running now. Generated rather than listed so
    the dashboard rolls into a new month on its own — the matching SQL columns are
    generated from this same list (see _week_sql)."""
    today = today or datetime.now(IST).date()
    a0 = datetime.fromisoformat(WEEK_ANCHOR).date()
    wks = []
    d = a0
    while d <= today:
        wks.append((d, d + timedelta(days=6)))
        d += timedelta(days=7)
    wks = wks[-WEEK_SHOW:] if len(wks) > WEEK_SHOW else wks
    out = [(WEEK_BASELINE[0], WEEK_BASELINE[1],
            _wlabel(datetime.fromisoformat(WEEK_BASELINE[0]).date(),
                    datetime.fromisoformat(WEEK_BASELINE[1]).date()), "tb", "ib")]
    for n, (w0, w1) in enumerate(wks):
        out.append((w0.isoformat(), w1.isoformat(), _wlabel(w0, w1), f"tw{n}", f"iw{n}"))
    return out


def _wlabel(w0, w1):
    """'5–11 Aug', or '29 Jul–4 Aug' when the week straddles two months."""
    return (f"{w0.day}–{w1.day} {w1:%b}" if w0.month == w1.month
            else f"{w0.day} {w0:%b}–{w1.day} {w1:%b}")


def _week_sql(weeks):
    """The COUNT_IF block and SELECT list for l1_status.sql, from the same windows."""
    agg, sel = [], []
    for w0, w1, _lbl, tk, ik in weeks:
        hi = (datetime.fromisoformat(w1).date() + timedelta(days=1)).isoformat()
        rng = (f"created_at >= DATEADD(minute,-330,'{w0} 00:00:00'::TIMESTAMP_NTZ)"
               f"{NL}       AND created_at <  DATEADD(minute,-330,'{hi} 00:00:00'::TIMESTAMP_NTZ)")
        agg.append(f"  COUNT_IF({rng}) AS {tk},")
        agg.append(f"  COUNT_IF({rng} AND is_installed) AS {ik},")
        sel.append(f"i.{tk}, i.{ik}")
    return NL.join(agg), "       " + ", ".join(sel) + ","


IGN_WEEKS = _build_ign_weeks()

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Frozen launch cohort + partner<->CleverTap identity map (from mbg-tv-wall)
FC = json.load(open(os.path.join(BASE_DIR, "data", "frozen_cohort.json"), encoding="utf-8"))
MAP = json.load(open(os.path.join(BASE_DIR, "data", "partner_cspid_map.json"), encoding="utf-8"))
F1, F2 = set(FC["flow1"]), set(FC["flow2"])
ID2P = {i: p for p, ids in MAP.items() for i in ids}
ALLIDS = {i for p in F1 | F2 for i in MAP.get(p, [])}

# Engagement campaign (CSP stage movement + banner engagement, 3-10 Jul) — a
# fixed one-off dataset exported from mbg_stage_movement.xlsx; served as-is.
try:
    ENGAGEMENT = json.load(open(os.path.join(BASE_DIR, "data", "mbg_engagement.json"), encoding="utf-8"))
except Exception:
    ENGAGEMENT = None

# July MG settlement — a fixed one-off export of the finance 'MG Payout (prorata)'
# sheet (Gaurantee - Finance.xlsx). Served as-is for the Payout tab; the sheet's
# own computed Total-payout column is displayed, not recomputed here.
try:
    PAYOUT = json.load(open(os.path.join(BASE_DIR, "data", "july_payout.json"), encoding="utf-8"))
except Exception:
    PAYOUT = None

# August MG settlement — the finance-processed file
# (Install_MG_August_Payout_and_Bookings-fin.xlsx). Built on the frozen 31-Aug close,
# so it reproduces on any re-run. 17 CSPs are HELD pending PSF→SD sign-off: they are
# listed with what they would have drawn, but paid nothing this cycle.
AUGUST_OBJECT = "settlements/august_payout.json"
SEHAT_OBJECT = "settlements/sehat_payout.json"
AUGUST = None
SEHAT_PAYOUT = None

# Mumbai restart — bookings tracker + CSP calling queue. Marketing (Meta) went live
# on 13 Sep 2026; the window opens on 1 Aug so the organic baseline is visible and
# the page can show each month on its own (Aug, Sep, Oct, ...).
# The CSP alignment list names partners with their audit/consent status, so it
# lives in the private bucket like the settlements (data/mumbai_csps.json is the
# gitignored dev fallback). Zones are the pack's polygons — derived, no names.
MUMBAI_START = "2026-08-01"
MUMBAI_MKT_START = "2026-09-13"
MUMBAI_CSPS_OBJECT = "mumbai/csps.json"
MUMBAI_TTL_S = 30 * 60
# Audit / consent / ordering flags are overlaid LIVE from the "Final Master | Cold
# Start | Audit | Active CSPs" sheet, Repository tab (the same tab the pack read on
# 9 Sep and froze). Read via gviz CSV like the Sehat sheet; on failure the pack's
# snapshot stands and the payload says so.
MUMBAI_REPO_SHEET_ID = "1i1QQng-yFOmeEEOJ4zoBz-JjBPpfb4iHrhWRbPIcPoA"
MUMBAI_REPO_SHEET_TAB = "Repository"
# Focus zones — offline field activity (RAs + on-ground agency, stickers/flyers, the
# regular ₹23 offer) went live on 12 Oct 2026 in G14 and G8. CSPs per zone are the
# locality-activation zoning (29 Sep 2x2 metrics). The /mumbai/focus page tracks
# their bookings from FOCUS_START against the success benchmarks; the 16 Sep -
# 11 Oct window is the before-read.
MUMBAI_FOCUS_START = "2026-10-12"
MUMBAI_FOCUS_BASE = ("2026-09-16", "2026-10-11")
MUMBAI_FOCUS_ZONES = [
    {"zone": "G14", "offer": "₹23 · 1-day plan",
     "csps": ["a0b8r2", "a0b9o2", "a0b9e0", "a0b8y4"]},
    {"zone": "G8", "offer": "₹23 · 1-day plan",
     "csps": ["a0b6k5", "a0b7a8", "a0b9a7", "a0b9u6"]},
]
# A / non-A marketing plan — from 24 Nov 2026 Meta marketing runs on the revised circle
# plan: 17 A circles (ground where bookings install; most of the budget) and 20 non-A
# circles (keep bookings coming where CSPs need to improve). The circles live in
# data/mumbai_mkt_circles.json (centre + radius, no names). The /mumbai/zones page reads
# bookings by where the customer is, against the 4 weeks before the switch.
# The G14 / G8 focus-zones page (/mumbai/focus) is archived as of this switch.
MUMBAI_PLAN_START = "2026-11-24"
MUMBAI_PLAN_BASE = ("2026-10-27", "2026-11-23")


def _load_settlement(obj, local):
    """Settlements name individual CSPs — August against FPV enforcement reasons — and
    this repo is public, so these files are NOT committed. They live in the private
    cs-docs bucket and are pulled at startup; the local copy is a developer fallback.
    To publish a new one: storage_upload(<OBJECT>, bytes, "application/json"), redeploy."""
    try:
        data, _ = storage_download(obj)
        return json.loads(data)
    except Exception as e:
        print(f"{obj}: storage read failed ({type(e).__name__}: {e}); "
              f"falling back to the local file")
    try:
        return json.load(open(os.path.join(BASE_DIR, "data", local), encoding="utf-8"))
    except Exception:
        return None


def _pack(obj):
    """Serialise once and keep the gzip alongside it. Bodies we hand out many times
    should be built once, not re-encoded and re-compressed on every request."""
    raw = json.dumps(obj).encode()
    try:
        return raw, gzip.compress(raw, 6)
    except Exception:
        return raw, None


# Both settlements are closed one-off uploads: July was frozen on the 31-Jul close and
# August on the 31-Aug close, and neither is recomputed here. They used to ride along
# in /data, which meant ~330KB of unchanging JSON re-serialised on every 30-minute
# rebuild and re-sent on every page load. They now live behind /settlement, packed
# once and served with a day-long private cache. Populated by _init_settlements(),
# which runs at the bottom of the module — August needs storage_download().
SETTLEMENTS = {}

# PUBLIC publishable (anon) key for the mbg-portal project — not a secret, it
# ships inside client apps. RLS permits the reads this dashboard needs. A
# service key in the env (SUPABASE_PORTAL_SERVICE_KEY) overrides it.
PORTAL_PUBLISHABLE_KEY = ("eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6Im9v"
                          "YmF4ZmJzbXFoZGFsaWdlYm1nIiwicm9sZSI6ImFub24iLCJpYXQiOjE3ODI4MTE0MTksImV4"
                          "cCI6MjA5ODM4NzQxOX0.nnurfDvGJ_mNYT_L5aEbvikg5SmZwSMFEPrF7CpRMK4")

KEY_ALIASES = {
    "SUPABASE_AUDIT_SERVICE_KEY": ["SUPABASE_AUDIT_SERVICE_KEY", "PROD_SUPABASE_SERVICE_ROLE_KEY"],
    "SUPABASE_PORTAL_SERVICE_KEY": ["SUPABASE_PORTAL_SERVICE_KEY"],
    "METABASE_API_KEY": ["METABASE_API_KEY"],
    # Service account the Enforcement Hub sheet is shared with. Locally this comes
    # from the split google_client_email / google_private_key pair; on Railway set
    # GOOGLE_SERVICE_ACCOUNT_JSON to the whole key file, since there is no file to read.
    "GOOGLE_SERVICE_ACCOUNT_JSON": ["GOOGLE_SERVICE_ACCOUNT_JSON"],
}
DEFAULTS = {"SUPABASE_PORTAL_SERVICE_KEY": PORTAL_PUBLISHABLE_KEY}


def _require(name):
    for cand in KEY_ALIASES.get(name, [name]):
        v = os.environ.get(cand)
        if v:
            return v
    if name in DEFAULTS:
        return DEFAULTS[name]
    raise RuntimeError(f"{name} missing — add it to C:\\credentials\\.env")


# ----------------------------------------------------------------------------
# Fetchers
# ----------------------------------------------------------------------------
def _http_json(req):
    with urllib.request.urlopen(req, timeout=300) as resp:
        return json.loads(resp.read())


def _service_account_info():
    """The reader identity, from whichever shape the environment supplies.

    Railway has no filesystem to drop a key file on, so GOOGLE_SERVICE_ACCOUNT_JSON
    (the whole key file as one value) is the deployed path. Locally the split
    google_client_email / google_private_key pair in C:\\credentials\\.env is enough,
    and GOOGLE_SERVICE_ACCOUNT_PATH points at the file for anything else."""
    raw = os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON")
    if raw:
        return json.loads(raw)
    path = os.environ.get("GOOGLE_SERVICE_ACCOUNT_PATH") or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if path and os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    email, key = os.environ.get("google_client_email"), os.environ.get("google_private_key")
    if email and key:
        return {"type": "service_account", "client_email": email,
                # .env keeps the PEM on one line with escaped newlines
                "private_key": key.replace("\\n", "\n"),
                "token_uri": "https://oauth2.googleapis.com/token"}
    raise RuntimeError("no Google service account configured")


def sheet_rows(sheet_id, tab=None):
    """Read a Google Sheet as the service account it is shared with.

    The Enforcement Hub sheet is private and its ID is in this public file, so it must
    stay private — this is the only way to read it live. Sheets are read by TAB NAME,
    and with no tab given the first one is used, so adding a tab needs no code change.
    """
    from google.oauth2 import service_account
    import google.auth.transport.requests as _gt
    creds = service_account.Credentials.from_service_account_info(
        _service_account_info(),
        scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"])
    creds.refresh(_gt.Request())

    def api(url):
        return _http_json(urllib.request.Request(
            url, headers={"Authorization": "Bearer " + creds.token}))

    base = f"https://sheets.googleapis.com/v4/spreadsheets/{sheet_id}"
    if not tab:
        meta = api(base + "?fields=sheets.properties.title")
        tabs = [s["properties"]["title"] for s in meta.get("sheets", [])]
        if not tabs:
            raise RuntimeError("spreadsheet has no tabs")
        tab = tabs[0]
    vals = api(f"{base}/values/{urllib.parse.quote(tab)}").get("values") or []
    if len(vals) < 2:
        raise RuntimeError("sheet empty")
    return vals


def supabase_rows(base_url, key_env, path):
    key = _require(key_env)
    rows, page, start = [], 1000, 0
    while True:
        req = urllib.request.Request(
            f"{base_url}/rest/v1/{path}",
            headers={"apikey": key, "Authorization": f"Bearer {key}",
                     "Range": f"{start}-{start + page - 1}"})
        chunk = _http_json(req)
        rows.extend(chunk)
        if len(chunk) < page:
            return rows
        start += page


def metabase_sql(sql):
    key = _require("METABASE_API_KEY")
    body = json.dumps({"database": METABASE_DB, "type": "native",
                       "native": {"query": sql}}).encode()
    req = urllib.request.Request(
        f"{METABASE_URL}/api/dataset", data=body,
        headers={"Content-Type": "application/json", "x-api-key": key})
    out = _http_json(req)
    if out.get("error") or (out.get("status") and out["status"] != "completed"):
        raise RuntimeError(f"metabase: {str(out.get('error') or out.get('status'))[:300]}")
    data = out["data"]
    cols = [c["name"].lower() for c in data["cols"]]
    return [dict(zip(cols, r)) for r in data["rows"]]


def _inlist(xs):
    return "','".join(sorted(xs))


def _to_partners(rows):
    return {ID2P.get(r["identity"]) for r in rows if ID2P.get(r["identity"])}


# ----------------------------------------------------------------------------
# L0 — exact mbg-tv-wall logic
# ----------------------------------------------------------------------------
def clevertap_app_opened():
    rows = metabase_sql(f"""select distinct p.IDENTITY from PROD_DB.CLEVERTAP_CSP_API.EVENTS_DATA e
      join PROD_DB.CLEVERTAP_CSP_API.PROFILE_DATA p on e.CLEVERTAP_ID=p.CLEVERTAP_ID
      where e.EVENT_NAME='App Launched' and e.TIMESTAMP>='{GOLIVE}' and p.IDENTITY in ('{_inlist(ALLIDS)}')""")
    return _to_partners(rows)


def clevertap_banner(camps):
    like = " or ".join(f"PARSE_JSON(e.PROPERTIES):campaign_id::string like '{c}%'" for c in camps)
    rows = metabase_sql(f"""select distinct p.IDENTITY from PROD_DB.CLEVERTAP_CSP_API.EVENTS_DATA e
      join PROD_DB.CLEVERTAP_CSP_API.PROFILE_DATA p on e.CLEVERTAP_ID=p.CLEVERTAP_ID
      where e.EVENT_NAME='InApp_Shown' and e.TIMESTAMP>='{GOLIVE}' and ({like}) and p.IDENTITY in ('{_inlist(ALLIDS)}')""")
    return _to_partners(rows)


# Funnel screen rows (repo labels, mbg_tracker.py). Per user 2 Jul: education/
# quiz detail rows removed; flow-1 also drops Viewed (hero), flow-2 keeps it.
F1_SCREENS = []
F2_SCREENS = [("0", "Viewed (hero)")]


def compute_l0():
    """Install-MG L0 funnel, sourced LIVE from the 'MG Campaign — per-CSP funnel'
    sheet (gid 1958482217) via gviz CSV. Enrolled (the downstream L1 base) = col L
    'Audit done / Enrolled' == ENROLLED. Funnels are split by cohort (Launch, New
    KK, …). Falls back to the legacy Supabase/CleverTap funnel if the sheet is
    unreachable, so a sheet outage never blanks the portal."""
    import csv, io
    url = (f"https://docs.google.com/spreadsheets/d/{SEHAT_SHEET_ID}"
           f"/gviz/tq?tqx=out:csv&gid={MG_FUNNEL_GID}")
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "cold-start-dashboard"})
        with urllib.request.urlopen(req, timeout=20) as r:
            text = r.read().decode("utf-8", "replace")
        if "<html" in text[:200].lower():
            raise RuntimeError("gviz returned HTML (sheet not accessible)")
        allrows = list(csv.reader(io.StringIO(text)))
        hi = next(i for i, r in enumerate(allrows) if r and r[0].strip() == "Partner ID")
        data = [r for r in allrows[hi + 1:] if len(r) > 11 and any(c.strip() for c in r)]
        if not data:
            raise RuntimeError("sheet parsed empty")
    except Exception as e:
        leg = compute_l0_legacy()
        leg.setdefault("l0_errors", []).append(
            f"L0 funnel sheet unreachable ({type(e).__name__}); served legacy source")
        return leg

    # column indices (0-based) after the D/E insertion
    C_PID, C_COHORT, C_APP, C_FLOW, C_VIEW, C_OPT, C_AUDIT, C_ENR = 0, 3, 4, 5, 7, 9, 10, 11
    tick = lambda r, i: len(r) > i and r[i].strip() == "✓"          # ✓
    is_enrolled = lambda r: len(r) > C_ENR and r[C_ENR].strip().upper() == "ENROLLED"

    # cohort order: any "Launch …" first, then others in first-seen order
    seen = []
    for r in data:
        c = r[C_COHORT].strip()
        if c and c not in seen:
            seen.append(c)
    cohorts = sorted(seen, key=lambda c: (0 if c.lower().startswith("launch") else 1, seen.index(c)))

    funnels = []
    for coh in cohorts:
        d = [r for r in data if r[C_COHORT].strip() == coh]
        funnels.append({"title": coh, "rows": [
            {"stage": "Cohort", "csps": len(d)},
            {"stage": "App opened", "csps": sum(tick(r, C_APP) for r in d)},
            {"stage": "Opted in", "csps": sum(tick(r, C_OPT) for r in d)},
            {"stage": "Enrolled", "csps": sum(is_enrolled(r) for r in d)},
        ]})

    # Audit graduation (Flow 2 = audit-pending) → enrolled, across all cohorts
    f2 = [r for r in data if r[C_FLOW].strip() == "Flow 2"]
    grad = sum(is_enrolled(r) for r in f2)
    migration = {"start": len(f2), "graduated": grad,
                 "drained_pct": round(100 * grad / len(f2), 1) if f2 else 0,
                 "remaining": len(f2) - grad}

    enrolled_ids = sorted({r[C_PID].strip() for r in data if is_enrolled(r) and r[C_PID].strip()})
    # Launch-cohort enrolled only — the base for JULY-scoped calculations. The New KK
    # (Aug) cohort joined in August, so it must not dilute July counts; August/current
    # metrics use the full enrolled_partner_ids set.
    launch_ids = sorted({r[C_PID].strip() for r in data if is_enrolled(r) and r[C_PID].strip()
                         and r[C_COHORT].strip().lower().startswith("launch")})
    return {
        "migration": migration,
        "funnels": funnels,
        "engagement": ENGAGEMENT,
        "totals": {"joined": sum(tick(r, C_OPT) for r in data),
                   "enrolled_strict": len(enrolled_ids)},
        "enrolled_partner_ids": enrolled_ids,        # 497 — August / current base
        "enrolled_july_ids": launch_ids,             # Launch only — July base
        "source": "mg_funnel_sheet",
        "sheet_url": MG_FUNNEL_URL,
        "l0_errors": [],
    }


def compute_l0_legacy():
    optins = supabase_rows(
        SUPABASE_AUDIT_URL, "SUPABASE_AUDIT_SERVICE_KEY",
        "mg_optins?select=partner_id&program=eq.MG&first_opted_at=not.is.null")
    opt = {o["partner_id"] for o in optins}

    cps = supabase_rows(
        SUPABASE_AUDIT_URL, "SUPABASE_AUDIT_SERVICE_KEY",
        f"campaign_partners?select=partner_id,audit_status,scan_complete_at&campaign_id=eq.{MG_CAMPAIGN_ID}")
    audit_done = {c["partner_id"] for c in cps if c["scan_complete_at"]} & F2
    audit_started = {c["partner_id"] for c in cps if c["audit_status"] != "not_started"} & F2

    screens = supabase_rows(
        SUPABASE_PORTAL_URL, "SUPABASE_PORTAL_SERVICE_KEY", "mbg_screen_log?select=flow,screen,pid")
    reached = {}
    for s in screens:
        reached.setdefault(str(s["flow"]), {}).setdefault(str(s["screen"]), set()).add(s["pid"])

    def R(fl, sc, coh):
        return len(reached.get(fl, {}).get(sc, set()) & coh)

    # CleverTap stages fail independently (null -> front-end shows a dash)
    app_p, ban1_p, ban2_p = None, None, None
    errors = []
    for name, fn in (("app", clevertap_app_opened),
                     ("ban1", lambda: clevertap_banner(BANNER_F1)),
                     ("ban2", lambda: clevertap_banner(BANNER_F2))):
        try:
            v = fn()
            if name == "app":
                app_p = v
            elif name == "ban1":
                ban1_p = v
            else:
                ban2_p = v
        except Exception as e:
            errors.append(f"L0 CleverTap {name}: {type(e).__name__}")

    f1_enr = len(opt & F1)
    f2_opt = len(opt & F2)
    f2_enr = len(opt & F2 & audit_done)

    def funnel(coh, scr_list, fl, app, ban, tail):
        rows = [{"stage": "Cohort", "csps": len(coh)},
                {"stage": "App Opened", "csps": len(app & coh) if app is not None else None},
                {"stage": "Banner Viewed", "csps": len(ban & coh) if ban is not None else None}]
        rows += [{"stage": lbl, "csps": R(fl, sc, coh)} for sc, lbl in scr_list]
        rows += tail
        return rows

    return {
        "migration": {
            "start": len(F2),
            "graduated": len(audit_done),
            "drained_pct": round(100 * len(audit_done) / len(F2), 1) if F2 else 0,
            "remaining": len(F2) - len(audit_done),
        },
        "funnel1": funnel(F1, F1_SCREENS, "1", app_p, ban1_p,
                          [{"stage": "Enrolled (opted-in)", "csps": f1_enr}]),
        "funnel2": funnel(F2, F2_SCREENS, "2", app_p, ban2_p,
                          [{"stage": "Opted-in", "csps": f2_opt},
                           {"stage": "Audit started", "csps": len(audit_started)},
                           {"stage": "Audit completed", "csps": len(audit_done)},
                           {"stage": "Enrolled (opt-in + audit)", "csps": f2_enr}]),
        "totals": {"joined": f1_enr + f2_opt, "enrolled_strict": f1_enr + f2_enr},
        "engagement": ENGAGEMENT,
        # L1 base: strictly-enrolled CSPs (flow-1 audit was done at launch)
        "enrolled_partner_ids": sorted((opt & F1) | (opt & F2 & audit_done)),
        "l0_errors": errors,
    }


# ----------------------------------------------------------------------------
# L1 — booking-confirm anchored, dual attribution modes
# ----------------------------------------------------------------------------
L1_KEYS = ("bookings", "slot_selected", "slot_pct", "cust_confirmed",
           "confirm_pct", "med_hrs_to_accept", "p90_hrs_to_accept",
           "installs", "install_ratio",
           # technician assigned (depth >= 5) and re-farm (booking passed through >1 CSP).
           # These replace the slot-proposed / slot-confirmed cards on L1: the customer
           # journey now starts AT customer-slot-confirmed, so those two rungs no longer
           # discriminate. slot_* keys are retained for the funnel views below the fold.
           "tech_assigned", "tech_pct", "refarm", "refarm_pct",
           # non-enrolled shadow series (compare overlay)
           "sh_bookings", "sh_slot_selected", "sh_cust_confirmed",
           "sh_slot_pct", "sh_confirm_pct", "sh_med_hrs_to_accept",
           "sh_tech_pct", "sh_refarm_pct",
           "total_bookings")


def _daterange(start, end):
    d = datetime.fromisoformat(start).date()
    e = datetime.fromisoformat(end).date()
    out = []
    while d <= e:
        out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def _leadtime_stats(enrolled_ids):
    # Install lead time = INSTALLATION_COMPLETED_AT - CONFIRMED_SLOT_AT per task,
    # for MG-cohort installs COMPLETED in the last 15 days (dedup to the
    # completing row per connection; drop negatives). Percentiles in hours.
    inlist = ",".join(f"'{p}'" for p in enrolled_ids)
    sql = f"""
    WITH acct AS (
      SELECT CSP_ID, PARTNER_ID::STRING AS pid
      FROM PROD_DB.CSP_GATEWAY_SERVICE_CSP_GATEWAY_SERVICE.CSP_ACCOUNT
      WHERE _fivetran_active = TRUE
      QUALIFY ROW_NUMBER() OVER (PARTITION BY CSP_ID ORDER BY 1) = 1
    ),
    t AS (
      SELECT c.CONNECTION_ID,
        DATEDIFF('minute', c.CONFIRMED_SLOT_AT, c.INSTALLATION_COMPLETED_AT) AS dmin
      FROM PROD_DB.DBT_CSP.TAS_INSTALL_EXECUTION_CANDIDATES c
      JOIN acct a ON a.CSP_ID = c.CSP_ID AND a.pid IN ({inlist})
      WHERE c.ETL_CURRENT = TRUE
        AND c.CONFIRMED_SLOT_AT IS NOT NULL
        AND c.INSTALLATION_COMPLETED_AT IS NOT NULL
        AND c.INSTALLATION_COMPLETED_AT >= DATEADD(day, -15, DATEADD(minute, -330, CURRENT_TIMESTAMP()))
      QUALIFY ROW_NUMBER() OVER (PARTITION BY c.CONNECTION_ID ORDER BY c.INSTALLATION_COMPLETED_AT DESC) = 1
    ),
    pos AS (SELECT dmin FROM t WHERE dmin >= 0)
    SELECT COUNT(*) AS n,
      ROUND(AVG(dmin)/60.0, 1) AS mean_h,
      ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY dmin)/60.0, 1) AS p50_h,
      ROUND(PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY dmin)/60.0, 1) AS p90_h,
      ROUND(PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY dmin)/60.0, 1) AS p99_h,
      COUNT_IF(dmin <= 2880) AS within_2d,
      COUNT_IF(dmin <= 4320) AS within_3d
    FROM pos"""
    rows = metabase_sql(sql)
    return rows[0] if rows and rows[0].get("n") else None


def compute_l1(enrolled_ids):
    if not enrolled_ids:
        raise RuntimeError("no enrolled partners — L1 skipped")
    sql = open(os.path.join(BASE_DIR, "sql", "l1_daily_agg.sql"), encoding="utf-8").read()
    sql = sql.replace("{PARTNER_IN_LIST}", ",".join(f"'{p}'" for p in enrolled_ids))
    sql = sql.replace("{START_DATE}", L1_START)
    raw = metabase_sql(sql)

    yday = (datetime.now(IST).date() - timedelta(days=1)).isoformat()
    days = _daterange(L1_START, yday)

    def bucket(mode):
        return {(str(r["day_ist"])[:10], r["enr"]): r
                for r in raw if r["mode"] == mode and r["day_ist"]}

    coh, eacc, econf = bucket("cohort"), bucket("event_accept"), bucket("event_confirm")
    coh_ever = bucket("cohort_ever")
    coh_task = bucket("cohort_task")   # CSP view (task level, re-farm counted)
    ccoh = bucket("confirm_cohort")
    ccoh_ever = bucket("confirm_cohort_ever")
    tcoh = bucket("tech_cohort")       # day = first technician-assigned day
    csps = {r["enr"]: r["n"] for r in raw if r["mode"] == "csps"}
    total = {str(r["day_ist"])[:10]: r["bookings"] for r in raw
             if r["mode"] == "total" and r["day_ist"]}

    def pct(a, b):
        return round(100 * a / b, 1) if b else None

    def _agg_cohort(src):
        out = []
        for d in days:
            e = src.get((d, 1), {})
            s = src.get((d, 0), {})
            bks, acc, cnf, ins = (e.get("bookings", 0), e.get("accepted", 0),
                                  e.get("confirmed", 0), e.get("installed", 0))
            tch, rfm = e.get("tech", 0) or 0, e.get("refarm", 0) or 0
            out.append({"day_ist": d, "bookings": bks, "slot_selected": acc,
                        "slot_pct": pct(acc, bks), "cust_confirmed": cnf,
                        "confirm_pct": pct(cnf, acc), "installs": ins,
                        "install_ratio": pct(ins, cnf),
                        # technician assigned is read as a share of confirmed bookings —
                        # the rung immediately above it, now that confirmed is the entry point
                        "tech_assigned": tch, "tech_pct": pct(tch, cnf),
                        # re-farm is a share of ALL bookings received
                        "refarm": rfm, "refarm_pct": pct(rfm, bks),
                        "med_hrs_to_accept": e.get("med_hrs"), "p90_hrs_to_accept": e.get("p90_hrs"),
                        "sh_bookings": s.get("bookings"),
                        "sh_slot_pct": pct(s.get("accepted", 0), s.get("bookings", 0)),
                        "sh_confirm_pct": pct(s.get("confirmed", 0), s.get("accepted", 0)),
                        "sh_tech_pct": pct(s.get("tech", 0) or 0, s.get("confirmed", 0)),
                        "sh_refarm_pct": pct(s.get("refarm", 0) or 0, s.get("bookings", 0)),
                        "sh_med_hrs_to_accept": s.get("med_hrs"),
                        "total_bookings": total.get(d)})
        return out

    def agg_cohort():        return _agg_cohort(coh)        # current-state (live pipeline)
    def agg_cohort_ever():   return _agg_cohort(coh_ever)   # ever-reached (progression)
    # CSP view: identical row shape (task counts land in 'bookings'), so the same
    # aggregator applies — only the grain underneath differs.
    def agg_cohort_task():   return _agg_cohort(coh_task)

    def agg_event():
        out = []
        for d in days:
            e, s = coh.get((d, 1), {}), coh.get((d, 0), {})
            ea, sa = eacc.get((d, 1), {}), eacc.get((d, 0), {})
            ec, scf = econf.get((d, 1), {}), econf.get((d, 0), {})
            bks, acc, cnf = e.get("bookings", 0), ea.get("n", 0), ec.get("n", 0)
            # tech / re-farm have no event-day grain of their own (no per-event timestamp
            # for either), so both carry the booking-day figure from the cohort row.
            tch, rfm = e.get("tech", 0) or 0, e.get("refarm", 0) or 0
            ecnf = e.get("confirmed", 0)
            out.append({"day_ist": d, "bookings": bks, "slot_selected": acc,
                        "slot_pct": pct(acc, bks), "cust_confirmed": cnf,
                        "confirm_pct": pct(cnf, acc),
                        "tech_assigned": tch, "tech_pct": pct(tch, ecnf),
                        "refarm": rfm, "refarm_pct": pct(rfm, bks),
                        "med_hrs_to_accept": ea.get("med_hrs"), "p90_hrs_to_accept": ea.get("p90_hrs"),
                        "sh_bookings": s.get("bookings"),
                        "sh_slot_selected": sa.get("n"),
                        "sh_cust_confirmed": scf.get("n"),
                        "sh_tech_pct": pct(s.get("tech", 0) or 0, s.get("confirmed", 0)),
                        "sh_refarm_pct": pct(s.get("refarm", 0) or 0, s.get("bookings", 0)),
                        "sh_med_hrs_to_accept": sa.get("med_hrs"),
                        "total_bookings": total.get(d)})
        return out

    def _agg_confirm(src):   # install ratio by customer-slot-confirmed day
        out = []
        for d in days:
            e, s = src.get((d, 1), {}), src.get((d, 0), {})
            cnf, ins = e.get("confirmed", 0), e.get("installed", 0)
            scnf, sins = s.get("confirmed", 0), s.get("installed", 0)
            out.append({"day_ist": d, "cust_confirmed": cnf, "installs": ins,
                        "install_ratio": pct(ins, cnf),
                        "sh_cust_confirmed": scnf, "sh_installs": sins,
                        "sh_install_ratio": pct(sins, scnf)})
        return out

    def agg_confirm():        return _agg_confirm(ccoh)        # current-state
    def agg_confirm_ever():   return _agg_confirm(ccoh_ever)   # ever-reached
    # L2 Wiom view: install ratio anchored on the day a technician was FIRST assigned.
    # Same payload shape — `cust_confirmed` carries the tech-assigned count.
    def agg_tech_cohort():    return _agg_confirm(tcoh)

    def block(rows):
        def avg(k):
            vals = [r[k] for r in rows if r.get(k) is not None]
            return round(sum(vals) / len(vals), 1) if vals else None
        return {k: avg(k) for k in L1_KEYS}

    # Install ratio uses a UNIFORM 4-day (96h) maturity cap: an install counts
    # only if it completed within 96h of the slot-confirm (see l1_daily_agg.sql),
    # so every confirm-day is measured on an identical window. A confirm-day is
    # only fully observable once its whole cohort has had 96h, i.e. it is >=4 days
    # old, so we hold out confirm-days newer than that from the post average. The
    # daily series ends yesterday (today-1), so the last fully-aged day = today-4;
    # the still-maturing tail stays on the chart, greyed.
    mature_cutoff = (datetime.now(IST).date() - timedelta(days=4)).isoformat()

    modes = {}
    for mode, rows in (("cohort", agg_cohort()), ("cohort_ever", agg_cohort_ever()),
                       ("cohort_task", agg_cohort_task()),
                       ("event", agg_event()),
                       ("confirm_cohort", agg_confirm()),
                       ("confirm_cohort_ever", agg_confirm_ever()),
                       ("tech_cohort", agg_tech_cohort())):
        pre = [r for r in rows if L1_START <= r["day_ist"] <= PRE_END]
        post = [r for r in rows if r["day_ist"] >= POST_START]
        if mode in ("confirm_cohort", "confirm_cohort_ever", "tech_cohort"):
            post = [r for r in post if r["day_ist"] <= mature_cutoff]
        modes[mode] = {"daily": rows, "pre_avg": block(pre), "post_avg": block(post)}
    for _m in ("confirm_cohort", "confirm_cohort_ever", "tech_cohort"):
        modes[_m]["mature_cutoff"] = mature_cutoff

    try:
        leadtime = _leadtime_stats(enrolled_ids)
    except Exception:
        traceback.print_exc()
        leadtime = None

    # task-level: customer-slot-confirmed TASKS (each CSP-task, re-farm counted)
    # vs installs among them, by slot-confirmed day. This is the per-CSP-task
    # basis MG is paid on — confirm_cohort dedups to the customer's latest CSP;
    # here EVERY task counts, so re-farming carries its weight.
    task_confirm = None
    try:
        inlist = ",".join(f"'{p}'" for p in enrolled_ids)
        # Task grain, anchored on TECHNICIAN ASSIGNMENT. TAS carries EXECUTOR_ID per
        # CSP but no assignment timestamp, so the day comes from TASKVANILLA_AUDIT
        # 'ASSIGNED' (verified S5 marker, fires in both apps) and the CSP from that
        # event's own account_id — so a re-farmed booking counts once per CSP that
        # was actually assigned to it. Install = OTP_VERIFIED within 96h of assignment,
        # the same maturity cap the Wiom view uses.
        tsql = f"""
        WITH mgp AS (SELECT DISTINCT TO_VARCHAR(PARTNER_ID) pid
          FROM PROD_DB.CSP_GATEWAY_SERVICE_CSP_GATEWAY_SERVICE.CSP_ACCOUNT
          WHERE _fivetran_active=TRUE AND PARTNER_ID IN ({inlist})),
        ev AS (
          SELECT t.MOBILE mob,
                 REGEXP_REPLACE(TO_VARCHAR(t.ACCOUNT_ID),'[.]0+$','') acct,
                 t.EVENT_NAME en,
                 DATEADD(minute,330,t.ADDED_TIME) ts
          FROM PROD_DB.PUBLIC.TASKVANILLA_AUDIT t
          WHERE t.ADDED_TIME >= DATEADD(minute,-330,'{L1_START} 00:00:00'::TIMESTAMP_NTZ)
            AND t.EVENT_NAME IN ('ASSIGNED','OTP_VERIFIED')),
        asg AS (
          SELECT mob, acct, MIN(ts) assigned_at FROM ev
          WHERE en='ASSIGNED' AND acct IS NOT NULL AND acct NOT IN ('0','')
          GROUP BY 1,2),
        ins AS (SELECT mob, MIN(ts) installed_at FROM ev WHERE en='OTP_VERIFIED' GROUP BY 1)
        SELECT TO_DATE(a.assigned_at)::STRING day,
               COUNT(*) confirmed_tasks,
               SUM(IFF(i.installed_at IS NOT NULL
                       AND i.installed_at <= DATEADD(hour,96,a.assigned_at),1,0)) installs
        FROM asg a JOIN mgp ON mgp.pid = a.acct
        LEFT JOIN ins i ON i.mob = a.mob
        GROUP BY 1"""
        tmap = {str(r["day"])[:10]: r for r in metabase_sql(tsql)}
        tdaily = []
        for d in days:
            r = tmap.get(d, {})
            ct = r.get("confirmed_tasks") or 0
            ins = r.get("installs") or 0
            tdaily.append({"day_ist": d, "confirmed_tasks": ct, "installs": ins, "install_ratio": pct(ins, ct)})
        task_confirm = {"daily": tdaily, "mature_cutoff": mature_cutoff}
    except Exception:
        traceback.print_exc()

    # per-flow daily breakdown (enrolled only) for the L1/L2 flow filter — the
    # frontend sums the selected flows and recomputes rates client-side.
    flows = None
    try:
        fsql = open(os.path.join(BASE_DIR, "sql", "l1_flows.sql"), encoding="utf-8").read()
        fsql = fsql.replace("{PARTNER_IN_LIST}", ",".join(f"'{p}'" for p in enrolled_ids))
        fsql = fsql.replace("{START_DATE}", L1_START)
        frows = [{"mode": r["mode"], "flow": str(r["flow"]), "day": str(r["day_ist"])[:10],
                  "bookings": r.get("bookings") or 0, "accepted": r.get("accepted") or 0,
                  "confirmed": r.get("confirmed") or 0, "installed": r.get("installed") or 0,
                  "accepted_ever": r.get("accepted_ever") or 0, "confirmed_ever": r.get("confirmed_ever") or 0,
                  "installed_ever": r.get("installed_ever") or 0, "n": r.get("n") or 0,
                  "sh_bookings": r.get("sh_bookings") or 0, "sh_accepted": r.get("sh_accepted") or 0,
                  "sh_confirmed": r.get("sh_confirmed") or 0, "sh_accepted_ever": r.get("sh_accepted_ever") or 0,
                  "sh_confirmed_ever": r.get("sh_confirmed_ever") or 0, "sh_n": r.get("sh_n") or 0}
                 for r in metabase_sql(fsql) if r.get("day_ist")]
        flows = {"list": sorted({r["flow"] for r in frows}), "rows": frows}
    except Exception:
        traceback.print_exc()

    return {"modes": modes, "enrolled_n": len(enrolled_ids), "leadtime": leadtime,
            "task_confirm": task_confirm, "flows": flows,
            "csps_receiving": {"enrolled": csps.get(1), "non_enrolled": csps.get(0)},
            "complete_through": yday}


def compute_banner():
    """MBG Board reproduction — in-app home-banner opens (see sql/l0_banner.sql).

    Mirrors CleverTap board 1783687017, whose three cards all read one event,
    `banner_opened`, with NO CSP segment. Takes no cohort: this is deliberately an
    all-users number so the portal and the board agree. There is no denominator, so
    no reach % — do not reintroduce one against the enrolled count.

    SUPERSET, NOT MBP-ONLY: `banner_opened` covers every home banner, and its
    `banner` property is a per-CSP uuid, so MBP cannot be isolated from CleverTap
    alone. Labelled as such on the card. No impression event exists for the native
    banner, so there is no CTR here.

    Also returns last3/prev3 — unique CSPs engaging over the last 3 COMPLETE IST
    days vs the 3 before, the leading-indicator card. Complete days only, so these
    exclude today while the board tiles include it; that divergence is intentional
    (a trend needs like-for-like windows, board parity needs today).
    """
    today = datetime.now(IST).date()
    last3_end = today - timedelta(days=1)           # yesterday = newest complete day
    last3_start = today - timedelta(days=3)
    prev3_end = last3_start - timedelta(days=1)
    prev3_start = last3_start - timedelta(days=3)
    # The prev3 window can only be trusted if it sits fully inside the query window —
    # otherwise the ev CTE silently clips it and the delta reads as a crash rather
    # than as missing data. Suppress the comparison instead of lying about it.
    prev3_valid = prev3_start.isoformat() >= BANNER_START

    sql = open(os.path.join(BASE_DIR, "sql", "l0_banner.sql"), encoding="utf-8").read()
    sql = (sql.replace("{START_DATE}", BANNER_START)
              .replace("{LAST3_START}", last3_start.isoformat())
              .replace("{LAST3_END}", last3_end.isoformat())
              .replace("{PREV3_START}", prev3_start.isoformat())
              .replace("{PREV3_END}", prev3_end.isoformat()))
    raw = metabase_sql(sql)

    daily = sorted(({"day_ist": str(r["k"])[:10], "opens": r["opens"] or 0,
                     "uniq_csps": r["uniq_csps"] or 0, "uniq_users": r["uniq_users"] or 0}
                    for r in raw if r["mode"] == "daily" and r["k"]),
                   key=lambda r: r["day_ist"])
    tot = next((r for r in raw if r["mode"] == "total"), {})
    l3 = next((r for r in raw if r["mode"] == "last3"), {})
    p3 = next((r for r in raw if r["mode"] == "prev3"), {})
    # histogram is per USER (identity), not per CSP — matches the board's card.
    hist = sorted(({"bucket": int(r["k"]), "users": r["uniq_users"] or 0}
                   for r in raw if r["mode"] == "hist" and r["k"]),
                  key=lambda r: r["bucket"])

    opens = tot.get("opens") or 0
    uniq_csps = tot.get("uniq_csps") or 0
    uniq_users = tot.get("uniq_users") or 0

    l3_csps = l3.get("uniq_csps") or 0
    p3_csps = p3.get("uniq_csps") or 0
    l3_opens = l3.get("opens") or 0
    return {
        "opens": opens, "uniq_csps": uniq_csps, "uniq_users": uniq_users,
        "avg_per_user": round(opens / uniq_users, 1) if uniq_users else None,
        "daily": daily, "hist": hist,
        "last3": {
            "csps": l3_csps, "opens": l3_opens,
            "users": l3.get("uniq_users") or 0,
            "avg_per_csp": round(l3_opens / l3_csps, 1) if l3_csps else None,
            "start": last3_start.isoformat(), "end": last3_end.isoformat(),
            # prev3 is None (not 0) when the comparison window falls outside the
            # query window — the card hides the delta rather than showing a fake drop.
            "prev_csps": p3_csps if prev3_valid else None,
            "delta": (l3_csps - p3_csps) if prev3_valid else None,
            "prev_start": prev3_start.isoformat() if prev3_valid else None,
            "prev_end": prev3_end.isoformat() if prev3_valid else None,
        },
        "window_start": BANNER_START, "today_ist": today.isoformat(),
        "board_url": MBG_BOARD_URL, "board": BOARD_SNAPSHOT,
    }


def compute_sehat_funnel():
    """Sehat MG enrollment funnel — the sign-up feed for the second initiative.

    Warehouse recreation of the CSP-Guarantee campaign dashboard: the six opt-in
    events per cohort (offer_id), counted as unique CSPs, plus a daily
    reached/enrolled trend. `live` is False until any event appears, so the tab
    renders 'awaiting sign-up feed' rather than fake zeros — matching the provision.
    Takes no cohort argument: eligibility is the fixed 99-CSP launch cohort, split
    61/37 by track in SEHAT_COHORTS.
    """
    today = datetime.now(IST).date()
    sql = open(os.path.join(BASE_DIR, "sql", "sehat_funnel.sql"), encoding="utf-8").read()
    sql = sql.replace("{START_DATE}", SEHAT_START)
    raw = metabase_sql(sql)

    # index step counts and daily rows by cohort
    steps = {c["key"]: {} for c in SEHAT_COHORTS}       # offer -> {step_key: distinct csps}
    daily = {c["key"]: {} for c in SEHAT_COHORTS}       # offer -> {day: {reached, enrolled}}
    for r in raw:
        offer = r.get("offer")
        if offer not in steps:
            continue
        if r["mode"] == "step":
            step_key = EVENT_TO_STEP.get(r["k"])
            if step_key:
                steps[offer][step_key] = r["a"] or 0
        elif r["mode"] == "daily" and r["k"]:
            daily[offer][str(r["k"])[:10]] = {"reached": r["a"] or 0, "enrolled": r["b"] or 0}

    campaigns = []
    for c in SEHAT_COHORTS:
        funnel = {key: steps[c["key"]].get(key, 0) for key, _, _ in SEHAT_STEPS}
        day_rows = [{"date": d, **v} for d, v in sorted(daily[c["key"]].items())]
        campaigns.append({**{k: c[k] for k in
                             ("key", "label", "suffix", "desc", "color", "eligible", "creative")},
                          "funnel": funnel, "daily": day_rows})

    total_events = sum(sum(cc["funnel"].values()) for cc in campaigns)
    return {
        "live": total_events > 0,
        "steps": [[k, lbl, ev] for k, lbl, ev in SEHAT_STEPS],
        "campaigns": campaigns,
        "eligible_total": sum(c["eligible"] for c in SEHAT_COHORTS),
        "window_start": SEHAT_START, "today_ist": today.isoformat(),
        "source_url": "https://vikaswiom.github.io/wiom-csp-guarantee-campaign/dashboard.html",
    }


def _fetch_sehat_cohort():
    """Cohort + opt-in status from the offer sheet's 'Sehat MG' tab (gid), live via
    gviz CSV. Any non-blank 'Opted in' cell = opted. Falls back to the committed
    snapshot (data/sehat_cohort.json) with no opt-in info if the sheet is unreachable.
    Returns {optical:[ids], sla:[ids], opted_optical:set, opted_sla:set, source}.
    """
    import csv, io
    url = (f"https://docs.google.com/spreadsheets/d/{SEHAT_SHEET_ID}"
           f"/gviz/tq?tqx=out:csv&gid={SEHAT_SHEET_GID}")
    out = {"optical": [], "sla": [], "opted_optical": set(), "opted_sla": set(),
           "names": {}, "source": "sheet"}
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "cold-start-dashboard"})
        with urllib.request.urlopen(req, timeout=20) as r:
            text = r.read().decode("utf-8", "replace")
        if "<html" in text[:200].lower():
            raise RuntimeError("gviz returned HTML (sheet not accessible unauth)")
        for row in csv.DictReader(io.StringIO(text)):
            cid = (row.get("CSP ID") or "").strip()
            iv = (row.get("Sehat Intervention") or "").lower()
            track = "optical" if "optical" in iv else ("sla" if "sla" in iv else None)
            if not cid or not track:
                continue
            out[track].append(cid)
            out["names"][cid] = (row.get("Name") or "").strip()
            if (row.get("Opted in") or "").strip().lower() == "yes":
                out["opted_" + track].add(cid)
        if out["optical"] or out["sla"]:
            return out
        raise RuntimeError("sheet parsed empty")
    except Exception as e:
        snap = json.load(open(os.path.join(BASE_DIR, "data", "sehat_cohort.json"), encoding="utf-8"))
        return {"optical": snap.get("optical", []), "sla": snap.get("sla", []),
                "opted_optical": set(snap.get("opted_optical", [])),
                "opted_sla": set(snap.get("opted_sla", [])),
                "names": snap.get("names", {}), "source": f"snapshot ({type(e).__name__})"}


def compute_sehat_quality():
    """Sehat MG observation layer — day-on-day quality trend per cohort.

    Optical cohort → rolling 15-day Optical Power; SLA cohort → rolling 60-day
    on-time %. Card 11616's metric logic, computed per day (see sql/sehat_quality.sql).
    Splits opted-vs-not when the sheet's opt-in column is populated; until then each
    cohort renders a single whole-cohort line. HIGH = GOOD on both; gate = 80%.
    """
    coh = _fetch_sehat_cohort()
    names = coh.get("names", {})
    today = datetime.now(IST).date()
    obs_end = today - timedelta(days=1)                 # complete IST days only
    obs_start = datetime.strptime(SEHAT_OBS_START, "%Y-%m-%d").date()
    ndays = (obs_end - obs_start).days + 1
    tmpl = open(os.path.join(BASE_DIR, "sql", "sehat_quality.sql"), encoding="utf-8").read()
    mtmpl = open(os.path.join(BASE_DIR, "sql", "sehat_movers.sql"), encoding="utf-8").read()

    FLAT_BAND = 0.5   # |delta| below this = "flat" (not real movement)

    def _median(xs):
        xs = sorted(xs)
        n = len(xs)
        if not n:
            return None
        return xs[n // 2] if n % 2 else round((xs[n // 2 - 1] + xs[n // 2]) / 2, 1)

    def _bucket_movers(rows):
        """rows: per-CSP {csp_id, first_pct, last_pct, delta, days_observed}."""
        up, down, flat = [], [], []
        for r in rows:
            d = r["delta"]
            if d is None:
                continue
            rec = {"csp_id": r["csp_id"], "name": names.get(r["csp_id"], ""),
                   "first": r["first_pct"], "last": r["last_pct"], "delta": d,
                   "days": r["days_observed"]}
            (up if d > FLAT_BAND else down if d < -FLAT_BAND else flat).append(rec)
        up.sort(key=lambda x: -x["delta"]); down.sort(key=lambda x: x["delta"])
        def side(recs):
            deltas = [x["delta"] for x in recs]
            return {"count": len(recs),
                    "total_pts": round(sum(deltas), 1),
                    "median": _median([abs(x) for x in deltas]),
                    "max": round(max(deltas, key=abs), 1) if deltas else None,
                    "top": recs[:6]}
        return {"improved": side(up), "dropped": side(down),
                "flat": {"count": len(flat)},
                "n": len(up) + len(down) + len(flat),
                "net_pts": round(sum(x["delta"] for x in up + down + flat), 1),
                "flat_band": FLAT_BAND}

    # enrollment summary (from the offer sheet) — feeds the P0 sign-up tile
    enroll = {"total_eligible": len(coh["optical"]) + len(coh["sla"]),
              "total_enrolled": len(coh["opted_optical"]) + len(coh["opted_sla"]),
              "optical": {"eligible": len(coh["optical"]), "enrolled": len(coh["opted_optical"])},
              "sla": {"eligible": len(coh["sla"]), "enrolled": len(coh["opted_sla"])}}

    cohorts = []
    for cdef in SEHAT_COHORTS:
        track = "optical" if cdef["key"] == "sehat_optical" else "sla"
        eligible_ids = coh[track]
        # ENROLLED CSPs only — all post-P0 quality is computed on the signed-up set
        ids = sorted(coh["opted_" + track] & set(eligible_ids))
        opted = set(ids)
        q = SEHAT_QUALITY[cdef["key"]]
        split = False
        group_case = "'all'"
        def _fill(t):
            return (t.replace("{TABLE}", q["table"]).replace("{GOOD}", q["good"])
                     .replace("{TOTAL}", q["total"]).replace("{DATECOL}", q["datecol"])
                     .replace("{WINDOW}", str(q["window"]))
                     .replace("{CSP_IN}", ",".join(f"'{c}'" for c in ids))
                     .replace("{GROUP_CASE}", group_case)
                     .replace("{OBS_START}", obs_start.isoformat())
                     .replace("{OBS_END}", obs_end.isoformat())
                     .replace("{NDAYS}", str(ndays)))
        series, movers, at_gate, crossed = {}, None, 0, 0
        if ids and ndays > 0:
            for r in metabase_sql(_fill(tmpl)):
                grp = r["grp"]
                series.setdefault(grp, []).append({
                    "date": str(r["day"])[:10],
                    "median": round(r["median_pct"], 1) if r["median_pct"] is not None else None,
                    "mean": round(r["mean_pct"], 1) if r["mean_pct"] is not None else None,
                    "n": r["n_csps"] or 0})
            for g in series:
                series[g].sort(key=lambda x: x["date"])
            mrows = metabase_sql(_fill(mtmpl))
            movers = _bucket_movers(mrows)
            # snapshot: how many CSPs sit at/above the 80% gate today, and how many
            # newly crossed it (were below on the first observed day, at/above now).
            at_gate = sum(1 for r in mrows if r.get("last_pct") is not None
                          and r["last_pct"] >= SEHAT_GATE)
            crossed = sum(1 for r in mrows if r.get("last_pct") is not None
                          and r["last_pct"] >= SEHAT_GATE
                          and r.get("first_pct") is not None and r["first_pct"] < SEHAT_GATE)
        cohorts.append({
            "key": cdef["key"], "label": cdef["label"], "color": cdef["color"],
            "track": "A · Ilaaj" if track == "optical" else "B · Fit rakhna",
            "metric": q["metric"], "unit": q["unit"], "window": q["window"],
            "gate": SEHAT_GATE, "n": len(ids), "eligible": len(eligible_ids), "n_opted": len(opted),
            "split": split, "series": series, "movers": movers,
            "at_gate": at_gate, "crossed": crossed,
        })

    return {
        "cohorts": cohorts, "obs_start": obs_start.isoformat(), "obs_end": obs_end.isoformat(),
        "today_ist": today.isoformat(), "gate": SEHAT_GATE, "enroll": enroll,
        "cohort_source": coh["source"], "sheet_url": SEHAT_SHEET_URL,
        "split_live": any(c["split"] for c in cohorts),
    }


def compute_feedback(enrolled_ids):
    """Enrolled-CSP belief-check answers (flow-3 beacon on the mbg portal).

    Answers: excited / questions / dontknow (unaware) / dontcare (indifferent).
    f3a_/f3b_ prefixes are an A/B position test — merged. Latest answer per CSP.
    """
    rows = supabase_rows(
        SUPABASE_PORTAL_URL, "SUPABASE_PORTAL_SERVICE_KEY",
        "mbg_screen_log?select=pid,screen,ts&flow=eq.3"
        "&or=(screen.like.f3a_*,screen.like.f3b_*)&order=ts.asc")
    enrolled = set(enrolled_ids)
    latest = {}
    for r in rows:
        pid, ans = r["pid"], str(r["screen"])[4:]
        # flow-3 pids are person-level CleverTap identities (zero-padded, e.g.
        # '009278' for map identity '9278'); resolve to partner
        partner = (pid if pid in enrolled
                   else ID2P.get(pid) or ID2P.get(str(pid).lstrip("0")))
        if partner in enrolled and ans in ("excited", "questions", "dontknow", "dontcare"):
            latest[partner] = ans   # ts ascending — last write wins
    counts = {k: 0 for k in ("excited", "questions", "dontknow", "dontcare")}
    for ans in latest.values():
        counts[ans] += 1
    names = FC.get("names", {})
    call_list = sorted(
        ({"partner_id": p, "name": names.get(p, ""), "answer": a}
         for p, a in latest.items() if a != "excited"),
        key=lambda r: ({"dontcare": 0, "dontknow": 1, "questions": 2}[r["answer"]], r["name"]))
    return {"counts": counts, "answered": len(latest), "enrolled_n": len(enrolled),
            "call_list": call_list, "latest": latest}


# ----------------------------------------------------------------------------
# Belief-cohort segmentation of L1 metrics — how each belief group performs.
# ----------------------------------------------------------------------------
COHORT_ORDER = [("excited", "Excited"), ("questions", "Has questions"),
                ("dontknow", "Unaware"), ("dontcare", "Indifferent"),
                ("no_response", "No response")]
SMALL_COHORT = 30   # flag cohorts below this many CSPs as noisy


def compute_cohort(enrolled_ids, latest):
    """L1 funnel per belief cohort, over the post period, per-CSP-normalised.

    Cohort = the CSP's latest belief answer (response supersedes no-response,
    already enforced by `latest`); enrolled CSPs with no answer = 'no_response'.
    """
    if not enrolled_ids:
        raise RuntimeError("no enrolled partners — cohort view skipped")
    # partner -> cohort key
    cohort_of = {p: latest.get(p, "no_response") for p in enrolled_ids}

    yday = (datetime.now(IST).date() - timedelta(days=1)).isoformat()
    # Install-ratio maturity: bookings from the last 3 days haven't had time to
    # install, so the HEADLINE install ratio holds them out (same rule as L2).
    mature_cutoff = (datetime.now(IST).date() - timedelta(days=4)).isoformat()
    sql = open(os.path.join(BASE_DIR, "sql", "l1_cohort.sql"), encoding="utf-8").read()
    sql = (sql.replace("{PARTNER_IN_LIST}", ",".join(f"'{p}'" for p in enrolled_ids))
              .replace("{START_DATE}", "2026-06-24")
              .replace("{YEST}", yday)
              .replace("{MATURE_CUTOFF}", mature_cutoff))
    raw = metabase_sql(sql)   # AGGREGATED per (partner, flow) — no 2000-row truncation

    after_win = (POST_START, yday)
    after_days = len(_daterange(*after_win))
    BEFORE_WINDOWS = [("a", ("2026-06-24", "2026-06-30"), "24–30 Jun · post-migration (clean baseline)")]
    before_days = {wid: len(_daterange(*win)) for wid, win, _ in BEFORE_WINDOWS}

    # cohort-size denominators (every enrolled CSP has a cohort, even with 0 bookings)
    cohort_size = {k: 0 for k, _ in COHORT_ORDER}
    for p in enrolled_ids:
        cohort_size[cohort_of[p]] += 1

    def fresh():
        return {k: {"bookings": 0, "accepted": 0, "confirmed": 0, "installed": 0,
                    "bookings_mat": 0, "accepted_mat": 0, "confirmed_mat": 0, "installed_mat": 0,
                    "accepted_ever": 0, "confirmed_ever": 0, "installed_ever": 0,
                    "accepted_ever_mat": 0, "confirmed_ever_mat": 0, "installed_ever_mat": 0,
                    "csps": set(), "amin_sum": 0.0, "amin_n": 0} for k, _ in COHORT_ORDER}

    befores = {wid: fresh() for wid, _, _ in BEFORE_WINDOWS}
    after = fresh()
    bwid = BEFORE_WINDOWS[0][0]
    flow_rows = []   # per (cohort, flow, partner) aggregates for the client-side flow filter
    for r in raw:
        pid = str(r["partner_id"])
        ck = cohort_of.get(pid)
        if ck is None:
            continue
        g = lambda k: r.get(k) or 0
        b, a = befores[bwid][ck], after[ck]
        # BEFORE (24-30 Jun) is fully matured, so matured == full
        for src, dst in (("b_bk", "bookings"), ("b_ac", "accepted"), ("b_cf", "confirmed"), ("b_in", "installed"),
                         ("b_ace", "accepted_ever"), ("b_cfe", "confirmed_ever"), ("b_ine", "installed_ever")):
            b[dst] += g(src); b[dst + "_mat"] += g(src)
        if g("b_bk"): b["csps"].add(pid)
        b["amin_sum"] += g("b_amin"); b["amin_n"] += g("b_an")
        # AFTER (1 Jul..yest): full = a_*, matured subset = m_*
        for src, dst in (("a_bk", "bookings"), ("a_ac", "accepted"), ("a_cf", "confirmed"), ("a_in", "installed"),
                         ("a_ace", "accepted_ever"), ("a_cfe", "confirmed_ever"), ("a_ine", "installed_ever")):
            a[dst] += g(src)
        for src, dst in (("m_bk", "bookings_mat"), ("m_ac", "accepted_mat"), ("m_cf", "confirmed_mat"), ("m_in", "installed_mat"),
                         ("m_ace", "accepted_ever_mat"), ("m_cfe", "confirmed_ever_mat"), ("m_ine", "installed_ever_mat")):
            a[dst] += g(src)
        if g("a_bk"): a["csps"].add(pid)
        a["amin_sum"] += g("a_amin"); a["amin_n"] += g("a_an")
        flow_rows.append({"cohort": ck, "flow": str(r["flow"]), "pid": pid, **{k: g(k) for k in
            ("b_bk", "b_ac", "b_cf", "b_in", "b_ace", "b_cfe", "b_ine",
             "a_bk", "a_ac", "a_cf", "a_in", "a_ace", "a_cfe", "a_ine",
             "m_bk", "m_ac", "m_cf", "m_in", "m_ace", "m_cfe", "m_ine")}})

    def pct(a, b):
        return round(100 * a / b, 1) if b else None

    def block(bucket, keys, size, days):
        aks = [bucket[k] for k in keys]
        bk = sum(a["bookings"] for a in aks)
        acc = sum(a["accepted"] for a in aks)
        cnf = sum(a["confirmed"] for a in aks)
        ins = sum(a["installed"] for a in aks)
        bk_m = sum(a["bookings_mat"] for a in aks)
        acc_m = sum(a["accepted_mat"] for a in aks)
        cnf_m = sum(a["confirmed_mat"] for a in aks)
        ins_m = sum(a["installed_mat"] for a in aks)
        acce = sum(a["accepted_ever"] for a in aks)
        cnfe = sum(a["confirmed_ever"] for a in aks)
        inse = sum(a["installed_ever"] for a in aks)
        acce_m = sum(a["accepted_ever_mat"] for a in aks)
        cnfe_m = sum(a["confirmed_ever_mat"] for a in aks)
        inse_m = sum(a["installed_ever_mat"] for a in aks)
        recv = len(set().union(*[a["csps"] for a in aks])) if aks else 0
        asum = sum(a["amin_sum"] for a in aks)
        an = sum(a["amin_n"] for a in aks)
        med = round(asum / an / 60.0, 1) if an else None   # mean hrs to accept (additive across flows)
        return {"csps_receiving": recv, "bookings": bk,
                "bk_per_csp_day": round(bk / size / days, 2) if (size and days) else None,
                # each rate: matured (headline) + full-window total (faint), per basis
                "accept_pct": pct(acc_m, bk_m), "accept_pct_total": pct(acc, bk),
                "confirm_pct": pct(cnf_m, acc_m), "confirm_pct_total": pct(cnf, acc),
                "install_ratio": pct(ins_m, cnf_m), "install_ratio_total": pct(ins, cnf),
                "accept_pct_ever": pct(acce_m, bk_m), "accept_pct_ever_total": pct(acce, bk),
                "confirm_pct_ever": pct(cnfe_m, acce_m), "confirm_pct_ever_total": pct(cnfe, acce),
                "install_ratio_ever": pct(inse_m, cnfe_m), "install_ratio_ever_total": pct(inse, cnfe),
                "med_hrs_to_accept": med}

    def row_for(keys, label, size):
        return {"label": label, "keys": list(keys), "csps": size, "small": size < SMALL_COHORT,
                "befores": {wid: block(befores[wid], keys, size, before_days[wid])
                            for wid, _, _ in BEFORE_WINDOWS},
                "after": block(after, keys, size, after_days)}

    rows = [row_for([k], lbl, cohort_size[k]) for k, lbl in COHORT_ORDER]
    rows.append(row_for([k for k, _ in COHORT_ORDER], "All enrolled", len(enrolled_ids)))
    cohort = {"after_window": list(after_win), "after_days": after_days,
              "before_options": [{"id": wid, "window": list(win), "days": before_days[wid], "label": lbl}
                                 for wid, win, lbl in BEFORE_WINDOWS],
              "rows": rows,
              # per (cohort, flow, partner) aggregates + windows/days for the client-side flow filter
              "flow_rows": flow_rows, "before_days": before_days[bwid], "mature_cutoff": mature_cutoff}

    # ----- comparison rows: eligible-not-enrolled + non-eligible CSPs ----------
    # eligible = frozen launch cohort (offered MG); enrolled is its opted-in
    # subset. Aggregated in Snowflake (l1_groups.sql) so the network-wide
    # non-eligible set stays under the row cap. CSPs shown = distinct receiving.
    try:
        eligible_ids = sorted(F1 | F2)
        gsql = open(os.path.join(BASE_DIR, "sql", "l1_groups.sql"), encoding="utf-8").read()
        gsql = gsql.replace("{ENROLLED_IN_LIST}", ",".join(f"'{p}'" for p in enrolled_ids))
        gsql = gsql.replace("{ELIGIBLE_IN_LIST}", ",".join(f"'{p}'" for p in eligible_ids))
        gsql = gsql.replace("{START_DATE}", "2026-06-24")
        graw = metabase_sql(gsql)
        funnel = {}
        meta = {}
        for r in graw:
            if r["mode"] == "funnel":
                funnel.setdefault(r["grp"], []).append(r)
            elif r["mode"] == "meta" and r.get("win"):
                meta[(r["grp"], r["win"])] = r
        b_wid, b_win, _ = BEFORE_WINDOWS[0]
        b_days = before_days[b_wid]

        def grp_block(grp, win_name, win_range, days, fixed_size=None):
            rs = [x for x in funnel.get(grp, []) if win_range[0] <= x["day_ist"] <= win_range[1]]
            def s(k, mat=False):
                return sum((x[k] or 0) for x in rs if (not mat or x["day_ist"] <= mature_cutoff))
            bk, acc, cnf, ins = s("bookings"), s("accepted"), s("confirmed"), s("installed")
            bk_m, acc_m, cnf_m, ins_m = s("bookings", 1), s("accepted", 1), s("confirmed", 1), s("installed", 1)
            acce, cnfe, inse = s("accepted_ever"), s("confirmed_ever"), s("installed_ever")
            acce_m, cnfe_m, inse_m = s("accepted_ever", 1), s("confirmed_ever", 1), s("installed_ever", 1)
            m = meta.get((grp, win_name), {})
            recv = m.get("csps") or 0
            size = fixed_size if fixed_size is not None else recv   # per-CSP-day denominator
            return {"csps_receiving": recv, "bookings": bk,
                    "bk_per_csp_day": round(bk / size / days, 2) if (size and days) else None,
                    "accept_pct": pct(acc_m, bk_m), "accept_pct_total": pct(acc, bk),
                    "confirm_pct": pct(cnf_m, acc_m), "confirm_pct_total": pct(cnf, acc),
                    "install_ratio": pct(ins_m, cnf_m), "install_ratio_total": pct(ins, cnf),
                    "accept_pct_ever": pct(acce_m, bk_m), "accept_pct_ever_total": pct(acce, bk),
                    "confirm_pct_ever": pct(cnfe_m, acce_m), "confirm_pct_ever_total": pct(cnfe, acce),
                    "install_ratio_ever": pct(inse_m, cnfe_m), "install_ratio_ever_total": pct(inse, cnfe),
                    "med_hrs_to_accept": m.get("med_hrs")}

        # eligible-not-enrolled: fixed universe (offered MG per the sheet, not
        # enrolled). non-eligible: no bounded universe -> distinct receiving CSPs.
        elig_ne_n = len(set(eligible_ids) - set(enrolled_ids))
        extra = [
            {"label": "Non-enrolled · eligible", "csps": elig_ne_n, "small": False, "group": "eligible_ne",
             "befores": {b_wid: grp_block("eligible_ne", "before", b_win, b_days, elig_ne_n)},
             "after": grp_block("eligible_ne", "after", after_win, after_days, elig_ne_n)},
        ]
        ne_after = (meta.get(("non_eligible", "after")) or {}).get("csps") or 0
        extra.append(
            {"label": "Non-eligible", "csps": ne_after, "small": False, "group": "non_eligible",
             "befores": {b_wid: grp_block("non_eligible", "before", b_win, b_days)},
             "after": grp_block("non_eligible", "after", after_win, after_days)})
        cohort["extra_rows"] = extra
        # per (grp, flow, day) funnel counts for the client-side flow filter on the
        # comparison rows (csps stay all-flows; only rates/bookings filter).
        cohort["extra_flow_rows"] = [
            {"grp": r["grp"], "flow": str(r["flow"]), "day": str(r["day_ist"])[:10],
             "bookings": r.get("bookings") or 0, "accepted": r.get("accepted") or 0,
             "confirmed": r.get("confirmed") or 0, "installed": r.get("installed") or 0,
             "accepted_ever": r.get("accepted_ever") or 0, "confirmed_ever": r.get("confirmed_ever") or 0,
             "installed_ever": r.get("installed_ever") or 0}
            for r in graw if r["mode"] == "funnel" and r.get("day_ist")]
    except Exception:
        traceback.print_exc()
        cohort["extra_rows"] = []
        cohort["extra_flow_rows"] = []

    # ----- CSP-status split: TASK-ACTIVITY based (matches the team cross-tab) --
    month_start = datetime.now(IST).date().replace(day=1).isoformat()
    ssql = open(os.path.join(BASE_DIR, "sql", "l1_status.sql"), encoding="utf-8").read()
    ssql = ssql.replace("{PARTNER_IN_LIST}", ",".join(f"'{p}'" for p in enrolled_ids))
    ssql = ssql.replace("{MONTH_START}", month_start)
    ssql = ssql.replace("{TERMINAL_D}", TERMINAL_D_SQL)
    _agg, _sel = _week_sql(IGN_WEEKS)
    ssql = ssql.replace("{WEEK_AGG}", _agg).replace("{WEEK_SELECT}", _sel)
    sraw = {str(r["partner_id"]): r for r in metabase_sql(ssql)}

    def classify(p, tk, ik):
        r = sraw.get(p)
        if r and (r[ik] or 0) > 0:
            return "moved"           # >= 1 install (from tasks created in the window)
        if r and (r[tk] or 0) > 0:
            return "ignition"        # tasks created, none installed
        return "demand"              # 0 tasks — nothing reached the CSP

    # before/after matrix: BEFORE = whole of June (jb/jbi), AFTER = 1 July to date (jd/jdi)
    out_b = {p: classify(p, "jb", "jbi") for p in enrolled_ids}
    out_a = {p: classify(p, "jd", "jdi") for p in enrolled_ids}

    def split(out, keys):
        s = {"moved": 0, "ignition": 0, "demand": 0}
        for p in enrolled_ids:
            if cohort_of[p] in keys:
                s[out[p]] += 1
        return s

    by_belief = []
    for k, lbl in COHORT_ORDER:
        by_belief.append({"cohort": k, "label": lbl, "csps": cohort_size[k],
                          "small": cohort_size[k] < SMALL_COHORT,
                          "before": split(out_b, {k}), "after": split(out_a, {k})})
    allk = {k for k, _ in COHORT_ORDER}

    # installation-behaviour transition: state per window is moved / ignition
    # (available demand, no install) / demand (demand deficit). before -> after.
    STATES = ("moved", "ignition", "demand")
    matrix = {s: {s2: 0 for s2 in STATES} for s in STATES}
    for p in enrolled_ids:
        matrix[out_b[p]][out_a[p]] += 1
    transition = {
        "matrix": matrix,
        "newly_installing": {"from_available": matrix["ignition"]["moved"],
                             "from_deficit": matrix["demand"]["moved"],
                             "total": matrix["ignition"]["moved"] + matrix["demand"]["moved"]},
        "stopped_installing": {"to_available": matrix["moved"]["ignition"],
                               "to_deficit": matrix["moved"]["demand"],
                               "total": matrix["moved"]["ignition"] + matrix["moved"]["demand"]},
        "stayed_installing": matrix["moved"]["moved"]}

    # maturity of a window (tasks created in it; 7-day install runway = the p99
    # booking->install, so a task is treated as fully able to have installed 7 days on)
    today = datetime.now(IST).date()
    runway = 7

    def _week_mat(w0, w1):
        ws = datetime.fromisoformat(w0).date()
        we = datetime.fromisoformat(w1).date()
        fracs, d = [], ws
        while d <= we:
            fracs.append(min(1.0, max(0.0, (today - d).days / runway)))
            d += timedelta(days=1)
        return {"pct": round(100 * sum(fracs) / len(fracs)),
                "fully_on": (we + timedelta(days=runway)).isoformat()}

    # week-on-week: classify every enrolled CSP into moved/ignition/demand per week
    weeks = []
    for w0, w1, lbl, tk, ik in IGN_WEEKS:
        out_w = {p: classify(p, tk, ik) for p in enrolled_ids}
        # A week whose end date has not passed yet is still filling: its task counts
        # cover fewer than 7 days, so its moved count is mechanically low and its
        # demand-failure count mechanically high. That is a SHORT-WINDOW effect and is
        # distinct from install maturity, which the banner already covers.
        wend = datetime.fromisoformat(w1).date()
        # complete days only — `today` is itself still running, so it does not count
        elapsed = min(7, max(0, (today - datetime.fromisoformat(w0).date()).days))
        weeks.append({"window": [w0, w1], "label": lbl,
                      "split": split(out_w, allk), "maturity": _week_mat(w0, w1)["pct"],
                      "partial": wend >= today, "days_elapsed": elapsed})
    maturity = _week_mat(*IGN_WEEKS[-1][:2])   # maturity band references the latest week

    ignition = {"before_window": list(IGN_BEFORE), "after_window": ["2026-07-01", today.isoformat()],
                "days": None,
                "enrolled": len(enrolled_ids), "weeks": weeks,
                "totals_before": split(out_b, allk), "totals_after": split(out_a, allk),
                "by_belief": by_belief, "transition": transition, "maturity": maturity}

    # ----- install-rate gate (TASK level), calendar-month-to-date -------------
    # Aligned to the MG payout logic (MG_calculation_logic.md): denominator =
    # customer-confirmed leads that reached a FINAL state this month (open ones
    # sit in `pending`, not the denominator; true system cancels excluded). Rate
    # = inst / recv. A CSP with recv=0 but pending>0 has leads not yet matured
    # (not "below"); recv=0 and pending=0 = no confirmed leads at all.
    # AUGUST 2026 RULE: denominator = leads that reached TECH ASSIGNED, numerator =
    # of those, installed (any install). One row per (connection, CSP). A confirmed
    # lead that never got a technician is NOT in the denominator — it leaves the metric
    # entirely rather than counting as a miss, so it is surfaced as `not_dispatched`
    # instead of silently vanishing. `pend_tasks` are dispatched-but-unfinished jobs;
    # unlike the old rule these DO sit in the denominator and drag the rate until they
    # land, so a mid-month reading is pessimistic.
    GATE = 0.60
    g = {"above": 0, "below": 0, "in_flight": 0, "not_dispatched": 0, "no_leads": 0,
         "below_zero_install": 0, "one_more": 0, "pending_tasks": 0,
         "nodispatch_leads": 0}
    for p in enrolled_ids:
        r = sraw.get(p)
        recv = (r.get("recv_m") or 0) if r else 0
        inst = (r.get("inst_m") or 0) if r else 0
        pend = (r.get("pend_m") or 0) if r else 0
        nod = (r.get("nodisp_m") or 0) if r else 0
        g["pending_tasks"] += pend
        g["nodispatch_leads"] += nod
        if recv == 0:
            # SEP 2026: an in-flight lead has no terminal event, so it is in no month's
            # denominator. Without this state such a CSP reads as "no leads" when it is
            # actually working — 40 of 479 on the day the rule changed.
            if pend > 0:
                g["in_flight"] += 1
            elif nod > 0:
                g["not_dispatched"] += 1
            else:
                g["no_leads"] += 1
        elif inst / recv >= GATE:
            g["above"] += 1
        else:
            g["below"] += 1
            if inst == 0:
                g["below_zero_install"] += 1
            if (inst + 1) / (recv + 1) >= GATE:   # installing one more lead crosses
                g["one_more"] += 1
    gate = {"gate_pct": int(GATE * 100), "month": today.strftime("%B %Y"),
            "window": [month_start, today.isoformat()], "enrolled": len(enrolled_ids), **g}

    # day-on-day cohort movement (month-to-date): count of enrolled CSPs in each
    # gate state as of each day, reconstructed cumulatively (last day == snapshot).
    try:
        dsql = open(os.path.join(BASE_DIR, "sql", "gate_daily.sql"), encoding="utf-8").read()
        dsql = (dsql.replace("{PARTNER_IN_LIST}", ",".join(f"'{p}'" for p in enrolled_ids))
                    .replace("{MONTH_START}", month_start)
                    .replace("{TERMINAL_D}", TERMINAL_D_SQL)
                    .replace("{WEEK_AGG}", _week_sql(IGN_WEEKS)[0])
                    .replace("{WEEK_SELECT}", _week_sql(IGN_WEEKS)[1])
                    .replace("{TODAY}", today.isoformat())
                    .replace("{ENROLLED_N}", str(len(enrolled_ids))))
        gate["daily"] = [{"day": str(r["day"])[:10], "above": r.get("above") or 0,
                          "below": r.get("below") or 0,
                          "in_flight": r.get("in_flight") or 0,
                          "not_dispatched": r.get("not_dispatched") or 0,
                          "no_leads": r.get("no_leads") or 0} for r in metabase_sql(dsql)]
    except Exception:
        traceback.print_exc()
        gate["daily"] = []

    cohort["_ignition"] = ignition
    cohort["_gate"] = gate
    return cohort


def compute_removed():
    """CSPs un-enrolled from MG after a confirmed FPV case (Enforcement Hub).

    Source of truth = the Hub's "Remove from MG" sheet, which syncs hourly. Every CSP
    with a confirmed FPV resolved WITH RECOVERY (uncontested, or contested and turned
    down) and a live MG programme lands there automatically.

    That sheet is currently NOT link-readable, so this tries it and falls back to the
    committed snapshot in data/. `live` says which one you are looking at — a stale
    snapshot must never be mistaken for the live list, because the whole point is that
    removals land here as cases resolve.

    A removed CSP drops out of the CURRENT enrolled base, so the gate, NSM and payout
    stop counting them. July is NOT re-scored: those CSPs were paid under the rules
    that applied then and that settlement is closed.
    """
    rows, live, note = [], False, ""
    try:
        # The sheet is shared with MG_SHEET_READER, so read it as that account. It
        # stays private, which it must: its ID is in this public file.
        raw = [r for r in sheet_rows(MG_REMOVED_SHEET) if any(str(c).strip() for c in r)]
        if len(raw) < 2:
            raise RuntimeError("sheet empty")
        hdr = [h.strip().lower() for h in raw[0]]

        def col(*names):
            for n in names:
                for i, h in enumerate(hdr):
                    if n in h:
                        return i
            return None

        ix = {k: col(*v) for k, v in {
            "partner_id": ("partner_account_id", "partner id", "partner"),
            "csp_id": ("csp_id",), "name": ("csp_name", "name"),
            "mobile": ("mobile",), "zone": ("zone",),
            "active_base": ("active_base",), "mg_type": ("mg_type",),
            "fpv_types": ("fpv_types", "violation"), "cases": ("recovered_cases", "cases"),
            "amount": ("amount_recovered", "amount"), "contested": ("contested",),
            "listed_on": ("listed_on", "removed on", "date"),
        }.items()}
        get = lambda r, i: (str(r[i]).strip() if i is not None and len(r) > i else "")
        for r in raw[1:]:
            if get(r, ix["partner_id"]):
                rows.append({k: get(r, i) for k, i in ix.items()})
        live = True
    except Exception as e:
        # The Hub sheet is not link-readable, and its ID sits in this public repo, so
        # making it public is not an option. Until it is shared with the service
        # account, fall back to a snapshot held in the private cs-docs bucket — the
        # committed file cannot carry this list (names, mobiles, emails, FPV reasons).
        note = "live sheet unreachable (%s)" % type(e).__name__
        snap = None
        try:
            data, _ = storage_download(MG_REMOVED_OBJECT)
            snap = json.loads(data)
            note += " — showing the stored snapshot"
        except Exception:
            try:
                with open(os.path.join(BASE_DIR, "data", MG_REMOVED_FALLBACK), encoding="utf-8") as fh:
                    snap = json.load(fh)
                note += " — showing the local snapshot"
            except Exception as e2:
                note = "no source available (%s / %s)" % (type(e).__name__, type(e2).__name__)
        if snap:
            rows = snap.get("rows") or []
            note += "; captured %s" % snap.get("captured_on", "?")
        else:
            rows = []

    for r in rows:
        try:
            r["amount"] = float(r.get("amount") or 0)
        except (TypeError, ValueError):
            r["amount"] = 0.0
        try:
            r["active_base"] = int(float(r.get("active_base") or 0))
        except (TypeError, ValueError):
            r["active_base"] = 0
    rows.sort(key=lambda x: (str(x.get("listed_on") or ""), str(x.get("name") or "")), reverse=True)
    return {"live": live, "note": note, "rows": rows,
            "ids": [r["partner_id"] for r in rows if r.get("partner_id")],
            "n": len(rows),
            "recovered": round(sum(r["amount"] for r in rows), 2),
            "install_mg": sum(1 for r in rows if "install" in str(r.get("mg_type", "")).lower()),
            "sheet_url": MG_REMOVED_URL}


def compute_nsm(enrolled_ids, july_ids=None):
    """Installs/day by enrolled CSPs: today (partial) + last 15 complete days.
    The live trend, today and month-to-date use the full enrolled set (August /
    current — includes the New KK cohort's August installs); the July toggle block
    uses july_ids (Launch cohort only) so July stays the launch-cohort figure."""
    if not enrolled_ids:
        raise RuntimeError("no enrolled partners — NSM skipped")
    july_ids = july_ids or enrolled_ids
    sql = open(os.path.join(BASE_DIR, "sql", "nsm_installs.sql"), encoding="utf-8").read()
    sql = sql.replace("{PARTNER_IN_LIST}", ",".join(f"'{p}'" for p in enrolled_ids))
    by_day = {str(r["day_ist"])[:10]: r for r in metabase_sql(sql)}
    today = datetime.now(IST).date()

    def row(d):
        r = by_day.get(d, {})
        return {"day_ist": d, "installs": r.get("installs", 0),
                "total_installs": r.get("total_installs", 0)}

    trend = [row((today - timedelta(days=i)).isoformat()) for i in range(15, 0, -1)]
    t = row(today.isoformat())

    # month-to-date (calendar month, IST) — computed independently of the 17-day
    # trend window so it stays correct late in the month.
    inlist = ",".join(f"'{p}'" for p in enrolled_ids)
    msql = f"""
    WITH mg_csp AS (SELECT DISTINCT CSP_ID
        FROM PROD_DB.CSP_GATEWAY_SERVICE_CSP_GATEWAY_SERVICE.CSP_ACCOUNT
        WHERE _fivetran_active = TRUE AND PARTNER_ID IN ({inlist}))
    SELECT COUNT(DISTINCT IFF(CSP_ID IN (SELECT CSP_ID FROM mg_csp), CONNECTION_ID, NULL)) AS mg_installs,
           COUNT(DISTINCT CONNECTION_ID) AS total_installs
    FROM PROD_DB.DBT_CSP.TAS_INSTALL_EXECUTION_CANDIDATES
    WHERE ETL_CURRENT = TRUE AND INSTALLATION_COMPLETED_AT IS NOT NULL
      AND TO_DATE(DATEADD(minute, 330, INSTALLATION_COMPLETED_AT))
          >= DATE_TRUNC('month', TO_DATE(DATEADD(minute, 330, CURRENT_TIMESTAMP())))"""
    mrow = (metabase_sql(msql) or [{}])[0]

    # July view (fixed historical month) — feeds the NSM strip's Live/July toggle,
    # so leadership can look back at July install performance. July is complete and
    # sits well before the source's current-day ETL, so these numbers are final.
    # Launch cohort only (july_ids) — the New KK cohort didn't exist in July.
    jinlist = ",".join(f"'{p}'" for p in july_ids)
    jsql = f"""
    WITH mg_csp AS (SELECT DISTINCT CSP_ID
        FROM PROD_DB.CSP_GATEWAY_SERVICE_CSP_GATEWAY_SERVICE.CSP_ACCOUNT
        WHERE _fivetran_active = TRUE AND PARTNER_ID IN ({jinlist}))
    SELECT TO_DATE(DATEADD(minute, 330, INSTALLATION_COMPLETED_AT))::STRING AS day_ist,
           COUNT(DISTINCT IFF(CSP_ID IN (SELECT CSP_ID FROM mg_csp), CONNECTION_ID, NULL)) AS installs,
           COUNT(DISTINCT CONNECTION_ID) AS total_installs
    FROM PROD_DB.DBT_CSP.TAS_INSTALL_EXECUTION_CANDIDATES
    WHERE ETL_CURRENT = TRUE AND INSTALLATION_COMPLETED_AT IS NOT NULL
      AND TO_DATE(DATEADD(minute, 330, INSTALLATION_COMPLETED_AT))
          BETWEEN '2026-07-01' AND '2026-07-31'
    GROUP BY 1 ORDER BY 1"""
    jby = {str(r["day_ist"])[:10]: r for r in metabase_sql(jsql)}
    jstart = datetime(2026, 7, 1)
    jtrend = []
    for i in range(31):
        d = (jstart + timedelta(days=i)).date().isoformat()
        r = jby.get(d, {})
        jtrend.append({"day_ist": d, "installs": r.get("installs", 0),
                       "total_installs": r.get("total_installs", 0)})
    july = {"label": "Jul 2026", "trend": jtrend,
            "month_mg": sum(r["installs"] for r in jtrend),
            "month_total": sum(r["total_installs"] for r in jtrend)}

    return {"today": t["installs"], "today_total": t["total_installs"],
            "today_date": today.isoformat(), "trend": trend,
            "month_label": today.strftime("%b"),
            "month_mg": mrow.get("mg_installs", 0),
            "month_total": mrow.get("total_installs", 0),
            "july": july}


# ----------------------------------------------------------------------------
# Auth — whole app is gated when COLDSTART_PASSWORD is set (Railway); the gate
# is off locally when the env var is absent.
# ----------------------------------------------------------------------------
GATE_PASSWORD = os.environ.get("COLDSTART_PASSWORD")
SESSION_DAYS = 30
EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+-]+@wiom\.in$", re.IGNORECASE)


def _sign(msg):
    return hmac.new(GATE_PASSWORD.encode(), msg.encode(), hashlib.sha256).hexdigest()[:32]


def make_token(email):
    exp = str(int(time.time()) + SESSION_DAYS * 86400)
    e64 = base64.urlsafe_b64encode(email.encode()).decode().rstrip("=")
    return f"{exp}.{e64}.{_sign(exp + '.' + e64)}"


def token_email(tok):
    """Return the signed-in email, or None if the token is invalid/expired."""
    try:
        exp, e64, sig = tok.split(".")
        if int(exp) < time.time() or not hmac.compare_digest(sig, _sign(exp + "." + e64)):
            return None
        return base64.urlsafe_b64decode(e64 + "=" * (-len(e64) % 4)).decode()
    except Exception:
        return None


LOGIN_HTML = """<!DOCTYPE html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Cold-start Project</title>
<style>body{font-family:-apple-system,'Segoe UI',Roboto,sans-serif;background:#F1EDF7;display:flex;
align-items:center;justify-content:center;height:100vh;margin:0}
.card{background:#FAF9FC;border-radius:16px;box-shadow:0 4px 24px rgba(22,16,33,.07);padding:36px;width:340px}
.label{font-size:11px;font-weight:700;letter-spacing:1.5px;text-transform:uppercase;color:#665E75}
h1{font-size:1.4rem;font-weight:800;color:#161021;margin:4px 0 18px}
input{width:100%;box-sizing:border-box;border:1px solid #D7D3E0;border-radius:8px;padding:12px;font-size:15px;margin-bottom:14px}
button{width:100%;background:#D9008D;color:#fff;border:none;border-radius:40px;padding:12px;font-size:15px;font-weight:600;cursor:pointer}
.err{color:#E01E00;font-size:13px;margin-bottom:10px}</style></head><body>
<form class="card" method="POST" action="/login"><input type="hidden" name="next" value="{NEXT}">
<div class="label">WIOM · Cold-start Project</div><h1>Team access</h1>
{ERR}<input type="email" name="email" placeholder="you@wiom.in" required
  pattern="[A-Za-z0-9._%+-]+@wiom\\.in" title="Use your @wiom.in email" autofocus>
<input type="password" name="password" placeholder="Access password" required>
<button>Enter</button></form></body></html>"""


def _login_html(err, nxt="/"):
    return LOGIN_HTML.replace("{ERR}", err).replace("{NEXT}", nxt)


# ----------------------------------------------------------------------------
# Content CRUD (Supabase, service key, server-side only)
# ----------------------------------------------------------------------------
CS_KINDS = {
    "tasks": ("cs_tasks", "created_at.desc",
              ("title", "owner", "status", "due_date", "blocked_by", "notes")),
    "actions": ("cs_actions", "created_at.desc",
                ("title", "kind", "initiative", "owner", "due_date", "status",
                 "blocker", "notes", "options", "resolution")),
    "decisions": ("cs_decisions", "decided_at.desc",
                  ("title", "context", "decision", "reasoning", "owner", "decided_at", "status", "tags")),
    "documents": ("cs_documents", "shared_at.desc.nullslast",
                  ("title", "url", "doc_type", "summary", "summary_source", "source",
                   "channel", "shared_by", "shared_at", "body_md", "file_path")),
    "changelog": ("cs_changelog", "changed_at.desc",
                  ("title", "description", "category", "impact", "owner", "changed_at")),
    "content": ("cs_content", "order_index.asc",
                ("slug", "title", "section", "body_md", "order_index")),
    "call_logs": ("cs_call_logs", "created_at.desc",
                  ("partner_id", "partner_name", "reason", "called_by", "called_at",
                   "outcome", "learning", "belief_after")),
    "mumbai_calls": ("cs_mumbai_calls", "created_at.desc",
                     ("booking_key", "mobile", "cust_name", "csp_id", "csp_name", "stage_at_call",
                      "called_by", "called_at", "outcome", "next_step", "follow_up_on", "notes")),
}


def supabase_write(method, path, body=None):
    key = _require("SUPABASE_AUDIT_SERVICE_KEY")
    req = urllib.request.Request(
        f"{SUPABASE_AUDIT_URL}/rest/v1/{path}",
        data=json.dumps(body).encode() if body is not None else None, method=method,
        headers={"apikey": key, "Authorization": f"Bearer {key}",
                 "Content-Type": "application/json", "Prefer": "return=representation"})
    return _http_json(req)


def cs_list(kind):
    table, order, _ = CS_KINDS[kind]
    return supabase_rows(SUPABASE_AUDIT_URL, "SUPABASE_AUDIT_SERVICE_KEY",
                         f"{table}?select=*&order={order}")


# ----------------------------------------------------------------------------
# Smart synopsis — when a document is added without a summary, fetch the URL
# (best effort) and have Claude write the 2-3 sentence card.
# ----------------------------------------------------------------------------
def _fetch_page_text(url, cap=8000):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (coldstart-hub)"})
        with urllib.request.urlopen(req, timeout=15) as resp:
            if "text" not in (resp.headers.get("Content-Type") or "text"):
                return None
            html = resp.read(400_000).decode("utf-8", "replace")
        text = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", html, flags=re.S | re.I)
        text = re.sub(r"<[^>]+>", " ", text)
        text = re.sub(r"\s+", " ", text).strip()
        if len(text) < 200 or "accounts.google.com" in text[:2000].lower():
            return None            # empty page or a login wall — nothing useful
        return text[:cap]
    except Exception:
        return None


SYNOPSIS_INSTRUCTIONS = (
    "You write synopsis cards for WIOM's Cold-start project knowledge "
    "repository (the Minimum Guarantee program for CSP partners). "
    "Given a document's metadata and content, write 2-3 plain sentences: "
    "what the document contains and who on the team should read it for what. "
    "No preamble, no markdown, no quotes around the output.")


def _synopsis_context(doc):
    page = _fetch_page_text(doc.get("url")) if doc.get("url") else None
    context = (f"Title: {doc.get('title')}\nType: {doc.get('doc_type')}\n"
               f"Shared by: {doc.get('shared_by') or 'unknown'}"
               f"{' in ' + doc['channel'] if doc.get('channel') else ''}\n")
    if page:
        context += f"\nExtracted page content (may be partial):\n{page}"
    else:
        context += ("\nThe document content could not be fetched (private link). "
                    "Write the card from the title and metadata only, and end with "
                    "'(contents unverified)'.")
    return context


def _synopsis_via_cli(context):
    """Primary path: the claude CLI runs on the user's Claude subscription."""
    import shutil
    import subprocess
    exe = shutil.which("claude")
    if not exe:
        return None
    r = subprocess.run([exe, "-p", "--model", "claude-opus-4-8"],
                       input=f"{SYNOPSIS_INSTRUCTIONS}\n\n{context}",
                       capture_output=True, text=True, encoding="utf-8",
                       errors="replace", timeout=180)
    out = (r.stdout or "").strip()
    return out if r.returncode == 0 and out else None


def _synopsis_via_api(context):
    """Backup path: the Anthropic API (ANTHROPIC_API_KEY)."""
    import anthropic
    client = anthropic.Anthropic()
    resp = client.messages.create(
        model="claude-opus-4-8", max_tokens=300,
        system=SYNOPSIS_INSTRUCTIONS,
        messages=[{"role": "user", "content": context}],
    )
    return next((b.text for b in resp.content if b.type == "text"), "").strip() or None


def synopsize_document(doc, file_text=None):
    """Return (summary, source): subscription CLI first, API as backup."""
    try:
        if file_text:
            context = (f"Title: {doc.get('title')}\nType: {doc.get('doc_type')}\n"
                       f"Uploaded by: {doc.get('shared_by') or 'unknown'}\n"
                       f"\nFile content (may be partial):\n{file_text[:8000]}")
        else:
            context = _synopsis_context(doc)
    except Exception:
        traceback.print_exc()
        return None, None
    for fn in (_synopsis_via_cli, _synopsis_via_api):
        try:
            text = fn(context)
            if text:
                return text, "auto"
        except Exception:
            traceback.print_exc()
    return None, None


def _synopsis_pdf_api(title, pdf_b64):
    """PDF synopsis via the API's document input (backup-path only)."""
    import anthropic
    client = anthropic.Anthropic()
    resp = client.messages.create(
        model="claude-opus-4-8", max_tokens=300,
        system=SYNOPSIS_INSTRUCTIONS,
        messages=[{"role": "user", "content": [
            {"type": "document",
             "source": {"type": "base64", "media_type": "application/pdf", "data": pdf_b64}},
            {"type": "text", "text": f"Write the synopsis card for this document, titled: {title}"},
        ]}],
    )
    return next((b.text for b in resp.content if b.type == "text"), "").strip() or None


# ----------------------------------------------------------------------------
# File uploads — Supabase Storage (private bucket); downloads stream through
# this server so files stay behind the portal's login.
# ----------------------------------------------------------------------------
UPLOAD_BUCKET = "cs-docs"
MAX_UPLOAD = 15 * 1024 * 1024
DOC_TYPES = {"pdf": "pdf", "doc": "doc", "docx": "doc", "xls": "sheet", "xlsx": "sheet",
             "csv": "sheet", "ppt": "deck", "pptx": "deck", "md": "doc", "txt": "doc"}


def storage_upload(path, data, content_type, upsert=False):
    key = _require("SUPABASE_AUDIT_SERVICE_KEY")
    req = urllib.request.Request(
        f"{SUPABASE_AUDIT_URL}/storage/v1/object/{UPLOAD_BUCKET}/{urllib.parse.quote(path)}",
        data=data, method="POST",
        headers={"Authorization": f"Bearer {key}", "Content-Type": content_type,
                 "x-upsert": "true" if upsert else "false"})
    return _http_json(req)


def storage_download(path):
    key = _require("SUPABASE_AUDIT_SERVICE_KEY")
    req = urllib.request.Request(
        f"{SUPABASE_AUDIT_URL}/storage/v1/object/{UPLOAD_BUCKET}/{urllib.parse.quote(path)}",
        headers={"Authorization": f"Bearer {key}"})
    resp = urllib.request.urlopen(req, timeout=120)
    return resp.read(), resp.headers.get("Content-Type", "application/octet-stream")


def handle_upload(body, editor):
    import base64 as b64
    import uuid
    filename = os.path.basename(body.get("filename") or "file")
    data = b64.b64decode(body.get("data_b64") or "")
    if not data:
        raise ValueError("empty file")
    if len(data) > MAX_UPLOAD:
        raise ValueError("file exceeds 15 MB limit")
    ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
    path = f"{uuid.uuid4().hex[:12]}-{re.sub(r'[^A-Za-z0-9._-]', '_', filename)}"
    ctype = {"pdf": "application/pdf", "csv": "text/csv", "txt": "text/plain",
             "md": "text/markdown"}.get(ext, "application/octet-stream")
    storage_upload(path, data, ctype)

    doc = {"title": body.get("title") or filename,
           "doc_type": DOC_TYPES.get(ext, "other"), "source": "upload",
           "shared_by": body.get("shared_by") or editor or None,
           "shared_at": datetime.now(IST).date().isoformat(),
           "url": f"/files/{path}", "file_path": path}
    summary = (body.get("summary") or "").strip()
    if summary:
        doc["summary"], doc["summary_source"] = summary, "manual"
    else:
        text = None
        if ext in ("txt", "md", "csv"):
            text = data.decode("utf-8", "replace")
        s, src = synopsize_document(doc, file_text=text) if (text or ext != "pdf") else (None, None)
        if not s and ext == "pdf":
            try:
                s, src = _synopsis_pdf_api(doc["title"], b64.b64encode(data).decode()), "auto"
            except Exception:
                traceback.print_exc()
                s = None
        if s:
            doc["summary"], doc["summary_source"] = s, src
    return cs_create("documents", {**doc, "_editor": editor})


def _audit(kind, entity_id, title, change, editor):
    """Silent append-only activity trail; a log failure never blocks the edit."""
    try:
        supabase_write("POST", "cs_activity_log",
                       {"entity_kind": kind, "entity_id": entity_id,
                        "entity_title": (title or "")[:200], "change": change[:2000],
                        "changed_by": editor or None})
    except Exception:
        traceback.print_exc()


def cs_activity():
    return supabase_rows(SUPABASE_AUDIT_URL, "SUPABASE_AUDIT_SERVICE_KEY",
                         "cs_activity_log?select=*&order=changed_at.desc&limit=50")


def cs_create(kind, data):
    table, _, fields = CS_KINDS[kind]
    editor = data.pop("_editor", None)
    clean = {k: v for k, v in data.items() if k in fields and v not in ("", None)}
    if kind == "documents" and not clean.get("summary"):
        summary, src = synopsize_document(clean)
        if summary:
            clean["summary"], clean["summary_source"] = summary, src
    out = supabase_write("POST", table, clean)
    row = out[0] if isinstance(out, list) and out else {}
    _audit(kind, row.get("id"), clean.get("title") or clean.get("slug"),
           "created: " + "; ".join(f"{k}={v}" for k, v in clean.items() if k != "body_md"),
           editor)
    return out


def cs_update(kind, row_id, data):
    table, _, fields = CS_KINDS[kind]
    editor = data.pop("_editor", None)
    clean = {k: v for k, v in data.items() if k in fields}
    old_rows = supabase_rows(SUPABASE_AUDIT_URL, "SUPABASE_AUDIT_SERVICE_KEY",
                             f"{table}?select=*&id=eq.{urllib.parse.quote(row_id)}")
    old = old_rows[0] if old_rows else {}
    diffs = [f"{k}: {old.get(k) if old.get(k) not in (None, '') else '—'} → {v if v not in (None, '') else '—'}"
             for k, v in clean.items() if (old.get(k) or "") != (v or "")]
    if kind != "changelog":
        clean["updated_at"] = datetime.now(timezone.utc).isoformat()
    out = supabase_write("PATCH", f"{table}?id=eq.{urllib.parse.quote(row_id)}", clean)
    if diffs:
        _audit(kind, row_id, old.get("title") or old.get("slug"), "; ".join(diffs), editor)
    return out


def cs_delete(kind, row_id, editor=None):
    table, _, _ = CS_KINDS[kind]
    out = supabase_write("DELETE", f"{table}?id=eq.{urllib.parse.quote(row_id)}")
    row = out[0] if isinstance(out, list) and out else {}
    _audit(kind, row_id, row.get("title") or row.get("slug"), "deleted", editor)
    return out


# ----------------------------------------------------------------------------
# Cache with last-good merge
# ----------------------------------------------------------------------------
_cache = {"payload": None, "at": 0.0, "light": None, "heavy": None}
_lock = threading.Lock()
_building = threading.Event()

# cohort and l1 are 1.6 MB of the ~2 MB payload and nothing on the landing tab needs
# them, so they are served separately and fetched after first paint. Everything else
# — NSM, L0, gate, ignition, banner, failures, feedback — is small and goes up front.
HEAVY_KEYS = ("cohort", "l1")


FAIL_STATES = "('DECLINED','CANCELLED_BY_UPSTREAM','CANCELLED_BY_CUSTOMER'," \
              "'INSTALLATION_REPORTED_FAILED','INSTALLATION_EXPIRED')"


def _fail_owner(reason):
    """Map a terminal-failure reason -> (owner, bucket, plain-English why)."""
    k = (reason or "").upper()
    if "SUPERSEDED" in k or "REOPEN" in k: return ("exclude", "", "")
    if "NO_SHOW" in k: return ("csp", "CSP no-show", "Technician assigned but did not show up.")
    if "TIMEOUT" in k or "RETRY_EXHAUST" in k: return ("csp", "Timeout / inaction", "CSP did not accept/act within the SLA window; the booking timed out.")
    if "ROUTING" in k: return ("wiom", "Routing failure", "Platform failed to route the booking to a CSP.")
    if "DEVICE" in k: return ("wiom", "Device unavailable", "Required device was unavailable (device ordering held).")
    if "SCHEDUL" in k: return ("wiom", "Scheduling", "Installation could not be scheduled.")
    if "SERVICE NOT AVAILABLE" in k or "COVERAGE" in k: return ("wiom", "No coverage", "Declared not serviceable at the address — booking routed where it cannot be served (serviceability / planning gap).")
    if "NETWORK SETUP" in k: return ("wiom", "Network setup not possible", "Network setup not possible at the location.")
    if "BACKHAUL" in k: return ("wiom", "Backhaul not ready", "Backhaul / network not ready.")
    if "PRICE" in k or "PLAN PRI" in k: return ("customer", "Price", "Customer did not agree with the plan price.")
    if "NOT INTERESTED" in k: return ("customer", "Not interested", "Customer reported not interested.")
    if "CANCEL" in k: return ("customer", "Cancelled", "Customer cancelled the booking.")
    return ("unclassified", str(reason or "?"), "")


def compute_failures(days_n=15):
    """Daily failed installs by owner (CSP/Wiom/Customer), absolute-terminal per
    Connection ID (last transition is a terminal failure, never installed), plus
    the full Wiom-attributed booking list. Re-farm aware."""
    today = datetime.now(IST).date()
    start = (today - timedelta(days=days_n)).isoformat()
    yday = (today - timedelta(days=1)).isoformat()
    cte = f"""
    WITH cc AS (SELECT DISTINCT EXECUTION_CANDIDATE_ID, CONNECTION_ID FROM PROD_DB.DBT_CSP.TAS_INSTALL_EXECUTION_CANDIDATES),
    inst AS (SELECT DISTINCT CONNECTION_ID FROM PROD_DB.DBT_CSP.TAS_INSTALL_EXECUTION_CANDIDATES WHERE INSTALLATION_COMPLETED_AT IS NOT NULL),
    tr AS (SELECT cc.CONNECTION_ID, t.TO_STATE, t.REASON_CODE, t.OCCURRED_AT
           FROM PROD_DB.CSP_TAS_SERVICE_CSP_TAS_SERVICE.INSTALL_STATE_TRANSITION_LOG t
           JOIN cc ON cc.EXECUTION_CANDIDATE_ID = t.EXECUTION_CANDIDATE_ID
           WHERE t._FIVETRAN_DELETED = FALSE AND t.OCCURRED_AT >= DATEADD(day, -35, CURRENT_TIMESTAMP())),
    final AS (SELECT CONNECTION_ID, TO_STATE, REASON_CODE, OCCURRED_AT FROM tr
              QUALIFY ROW_NUMBER() OVER (PARTITION BY CONNECTION_ID ORDER BY OCCURRED_AT DESC) = 1),
    failed AS (SELECT CONVERT_TIMEZONE('Asia/Kolkata', f.OCCURRED_AT)::DATE::STRING AS day,
                      f.CONNECTION_ID::STRING AS conn, f.REASON_CODE AS reason
               FROM final f
               WHERE f.CONNECTION_ID NOT IN (SELECT CONNECTION_ID FROM inst)
                 AND f.TO_STATE IN {FAIL_STATES}
                 AND CONVERT_TIMEZONE('Asia/Kolkata', f.OCCURRED_AT)::DATE >= '{start}')"""
    agg = metabase_sql(cte + " SELECT day, reason, COUNT(DISTINCT conn) n FROM failed GROUP BY 1,2")

    days = _daterange(start, yday)
    daily = {d: {"day": d, "csp": 0, "wiom": 0, "customer": 0} for d in days}
    for r in agg:
        owner = _fail_owner(r["reason"])[0]
        d = str(r["day"])[:10]
        if d in daily and owner in ("csp", "wiom", "customer"):
            daily[d][owner] += r["n"] or 0
    for v in daily.values():
        v["total"] = v["csp"] + v["wiom"] + v["customer"]

    lst = metabase_sql(cte + f""" SELECT day, conn, reason FROM failed
        WHERE day = '{yday}' AND (reason ILIKE '%service not available%' OR reason ILIKE '%network setup%'
           OR reason ILIKE '%device%' OR reason ILIKE '%schedul%' OR reason ILIKE '%coverage%'
           OR reason ILIKE '%backhaul%' OR reason ILIKE '%routing%')
        ORDER BY conn""")
    wiom = []
    for r in lst:
        owner, bucket, why = _fail_owner(r["reason"])
        if owner != "wiom":
            continue
        wiom.append({"day": str(r["day"])[:10], "conn": r["conn"], "bucket": bucket,
                     "reason": r["reason"], "why": why})
    return {"daily": [daily[d] for d in days], "wiom_list": wiom, "through": yday}


# ----------------------------------------------------------------------------
# Mumbai restart — every MMR booking since MUMBAI_START, staged, with its CSP.
# ----------------------------------------------------------------------------
# TAS current-state -> stage. Stuck stages sort first: the current candidate has
# gone terminal without an install or a customer cancellation, so the customer is
# most likely still waiting and nobody is working the booking.
_MUM_OPEN = {
    "AWAITING_SLOT_PROPOSAL": "received",
    "AWAITING_CUSTOMER_SLOT_CONFIRMATION": "slot_proposed",
    "AWAITING_TECHNICIAN_ASSIGNMENT": "slot_confirmed",
    "TECHNICIAN_ASSIGNED": "tech_assigned", "ARRIVED_AT_SITE": "tech_assigned",
    "INSTALLATION_IN_PROGRESS_PRE_FEE": "tech_assigned",
    "INSTALLATION_IN_PROGRESS_POST_FEE": "tech_assigned",
    "FEE_COLLECTION_PENDING": "tech_assigned", "AWAITING_CUSTOMER_OTP": "tech_assigned",
}
_MUM_STUCK = {"CANCELLED_BY_UPSTREAM": "stuck_timeout", "DECLINED": "stuck_declined",
              "INSTALLATION_REPORTED_FAILED": "stuck_failed"}
MUM_OPEN_STAGES = {"no_csp", "received", "slot_proposed", "slot_confirmed", "tech_assigned"}
MUM_STAGE_ORDER = ["stuck_timeout", "stuck_declined", "stuck_failed", "no_csp", "received",
                   "slot_proposed", "slot_confirmed", "tech_assigned", "installed", "cancelled"]
MUM_DAY_PRIORITY = {"tech_assigned": 6, "slot_confirmed": 5, "slot_proposed": 4, "received": 3,
                    "no_csp": 3, "stuck_timeout": 2, "stuck_declined": 2, "stuck_failed": 2,
                    "installed": 1, "cancelled": 0}
_mum_zones = None
_mum_csps = None


def _mum_load_zones():
    global _mum_zones
    if _mum_zones is None:
        try:
            _mum_zones = json.load(open(os.path.join(BASE_DIR, "data", "mumbai_zones.json"),
                                        encoding="utf-8"))["zones"]
        except Exception as e:
            print("mumbai zones unavailable:", e)
            _mum_zones = []
    return _mum_zones


_mum_circles = None


def _mum_load_circles():
    global _mum_circles
    if _mum_circles is None:
        try:
            _mum_circles = json.load(open(os.path.join(BASE_DIR, "data", "mumbai_mkt_circles.json"),
                                          encoding="utf-8"))
        except Exception as e:
            print("mumbai marketing circles unavailable:", e)
            _mum_circles = []
    return _mum_circles


def _mum_circle(lat, lng):
    """The plan circle a customer sits in. Circles overlap, so A wins over non-A, then the
    nearest centre. None when outside every circle; 'nolocation' when no lat/lng."""
    try:
        lat, lng = float(lat), float(lng)
    except (TypeError, ValueError):
        return "nolocation"
    best = None
    for c in _mum_load_circles():
        dy = (lat - c["lat"]) * 111.32
        dx = (lng - c["lng"]) * 111.32 * math.cos(math.radians(c["lat"]))
        d = math.hypot(dx, dy)
        if d <= c["radius_km"]:
            k = (c["cat"] != "A", d)
            if best is None or k < best[0]:
                best = (k, c)
    return best[1] if best else None


def _mum_load_csps():
    global _mum_csps
    if _mum_csps is None:
        d = _load_settlement(MUMBAI_CSPS_OBJECT, "mumbai_csps.json") or {}
        _mum_csps = {r["csp_id"]: r for r in d.get("rows") or [] if r.get("csp_id")}
    return _mum_csps


def _mum_with_psl(csps):
    """/mumbai shows each CSP's PSL (Sandeep / Prashant, from the Unblocking CSP tagging in
    MUMBAI_PSL_OBJECT) where it used to show the AM. Untagged CSPs show none. Copies, so the
    cached CSP list (also used by /tasklist) keeps its AM."""
    try:
        psl = _mum_psl_map()
    except Exception:
        traceback.print_exc()
        psl = {}
    return {cid: dict(c, am=_mum_psl_for(c.get("csp_name"), psl, fallback=""))
            for cid, c in csps.items()}


_MUM_ALIGN_LABEL = {"A_audit_consent": "Audit + consent", "B_audit_only": "Audit only",
                    "C_not_audited": "Not audited", "D_not_in_active_list": "Not in active CSP list"}


def _mum_refresh_alignment():
    """Overlay today's audit / consent / ordering flags from the Repository tab onto
    the pack's CSP list. Returns (changed, error). Only CSPs already in the pack are
    touched - the sheet is all-India and carries no zone or AM for the rest."""
    import csv, io
    url = (f"https://docs.google.com/spreadsheets/d/{MUMBAI_REPO_SHEET_ID}"
           f"/gviz/tq?tqx=out:csv&sheet={urllib.parse.quote(MUMBAI_REPO_SHEET_TAB)}")
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "cold-start-dashboard"})
        with urllib.request.urlopen(req, timeout=20) as r:
            text = r.read().decode("utf-8", "replace")
        if "<html" in text[:200].lower():
            raise RuntimeError("gviz returned HTML (sheet not accessible)")
        live = {(r.get("CSP id") or "").strip(): r for r in csv.DictReader(io.StringIO(text))}
        if not live:
            raise RuntimeError("sheet parsed empty")
    except Exception as e:
        return 0, f"{type(e).__name__}: {e}"
    csps = _mum_load_csps()
    # CSPs the sheet places in Mumbai but the pack's 9-Sep active list missed: seed a
    # row so they get an alignment instead of showing blank in the queue and being
    # skipped by every alignment filter and count.
    for cid, l in live.items():
        if cid and cid not in csps and (l.get("City") or "").strip().lower() == "mumbai":
            csps[cid] = {"csp_id": cid, "partner_id": (l.get("Partner ID") or "").strip(),
                         "csp_name": (l.get("Name") or "").strip(), "region": "", "am": "",
                         "csp_state": "", "live_plan_base": "", "installs_jun_aug_2026": "",
                         "home_zone_name": "", "from_sheet": True}
    changed = 0
    for cid, c in csps.items():
        l = live.get(cid)
        if not l:
            continue
        audit = (l.get("Audit Status") or "").strip()
        consent = "Yes" if (l.get("Consent Signed") or "").strip().lower() == "yes" else "No"
        ordering = "Yes" if (l.get("Ordering enabled") or "").strip().lower() == "yes" else "No"
        if c.get("alignment") == "D_not_in_active_list":
            align = "D_not_in_active_list"          # the pack's activity cut, not the sheet's
        elif audit in ("Scan Complete", "Not in audit scope (PSF only)"):
            align = "A_audit_consent" if consent == "Yes" else "B_audit_only"
        else:
            align = "C_not_audited"
        new = {"audit_status": audit, "consent_signed": consent, "ordering_enabled": ordering,
               "alignment": align, "alignment_label": _MUM_ALIGN_LABEL[align]}
        if any(c.get(k) != v for k, v in new.items()):
            changed += 1
        c.update(new)
    return changed, None


def _in_ring(lng, lat, ring):
    inside = False
    j = len(ring) - 1
    for i in range(len(ring)):
        xi, yi = ring[i]
        xj, yj = ring[j]
        if (yi > lat) != (yj > lat) and lng < (xj - xi) * (lat - yi) / ((yj - yi) or 1e-12) + xi:
            inside = not inside
        j = i
    return inside


def _mum_zone(lat, lng):
    if lat is None or lng is None:
        return None
    for z in _mum_load_zones():
        x0, y0, x1, y1 = z["bbox"]
        if x0 <= lng <= x1 and y0 <= lat <= y1 and any(_in_ring(lng, lat, r) for r in z["rings"]):
            return z
    return None


def _ist(s):
    """Metabase timestamp string -> 'YYYY-MM-DD HH:MM' in IST. TAS columns come
    through as UTC ('... Z'); fct_booking_window / DynamoDB ones are already IST."""
    if not s:
        return None
    raw = str(s)
    t = raw.replace("T", " ").replace("Z", "").strip()
    try:
        dt = datetime.fromisoformat(t[:19])
    except ValueError:
        return None
    if raw.rstrip().endswith("Z"):
        dt = dt + timedelta(hours=5, minutes=30)
    return dt.strftime("%Y-%m-%d %H:%M")


def _mum_source(r):
    """(group, label, detail). Three layers, most specific first:
    1. Branch's last attributed touch in the 7 days before the confirm — the ad
       network, campaign and adset, and whether it was a click or a view.
    2. The dbt attribution journey at booking confirm (Online / CC / BDO / Organic)
       — read from ATTRIBUTION_ACC_BOOKING_CONF1 directly, because FINAL_SOURCE on
       the fct row we keep was computed before the click synced and says Organic
       for ~30% of ad-driven bookings.
    3. Non-paid Branch links (WhatsApp inbound, website-to-app, marketing links).
    The first-touch lead source rides along as detail ("lead via CC")."""
    feat = (r.get("touch_feature") or "").strip()
    partner = (r.get("touch_partner") or "").strip()
    ttype = (r.get("touch_type") or "").upper()
    adset = r.get("touch_adset") or r.get("touch_campaign") or ""
    att = (r.get("att_source") or "").strip()
    chan = (r.get("att_channel") or "").strip()
    lead = (r.get("lead_source") or "").strip()
    detail = []
    if feat == "paid advertising" and partner:
        net = ("Meta" if "facebook" in partner.lower() or "meta" in partner.lower()
               else "Google" if "google" in partner.lower() else partner)
        mum = "MUMBAI" in adset.upper()
        label = f"{net} ad · {'Mumbai' if mum else 'other'} campaign"
        if ttype == "IMPRESSION":
            label += " (view-through)"
        detail.append(f"{ttype.lower() or 'touch'} {_ist(r.get('touch_at')) or ''}".strip())
        if adset:
            detail.append(adset)
        if r.get("touch_ad"):
            detail.append("ad: " + r["touch_ad"])
        group = "paid"
    elif att == "CC" or (r.get("source") or "") == "CC":
        group, label = "cc", "Call centre"
        if r.get("att_last_call"):
            detail.append("call " + str(r["att_last_call"])[:16])
    elif att == "BDO":
        group, label = "bdo", "BDO"
    elif att == "Online" and chan:
        group, label = "paid", f"{chan} (dbt journey, no Branch touch)"
    elif feat == "WhatsappInbound":
        group, label = "organic", "Organic · WhatsApp inbound"
    elif feat == "website_to_app":
        group, label = "organic", "Organic · website"
    elif feat == "marketing":
        group, label = "organic", "Organic · marketing link"
    else:
        group, label = "organic", "Organic"
    if lead and lead.lower() not in label.lower():
        detail.append(f"lead via {lead}")
    return group, label, " · ".join(detail)


def compute_mumbai():
    sql = open(os.path.join(BASE_DIR, "sql", "mumbai_bookings.sql"), encoding="utf-8").read()
    raw = metabase_sql(sql.replace("{START_DATE}", MUMBAI_START))
    align_changed, align_err = _mum_refresh_alignment()
    csps = _mum_with_psl(_mum_load_csps())
    now = datetime.now(IST).replace(tzinfo=None)
    today = now.date().isoformat()
    rows = []
    for r in raw:
        state = r.get("tas_state") or ""
        installed = (r.get("inst_any") == 1 or r.get("fct_installed") == 1
                     or state in ("CONNECTION_ACTIVE", "RATING_PENDING"))
        cust_cancel = bool(r.get("cancelled_at")) or state == "CANCELLED_BY_CUSTOMER"
        if installed:
            stage = "installed"
        elif cust_cancel:
            stage = "cancelled"
        elif state in _MUM_STUCK:
            stage = _MUM_STUCK[state]
        elif state in _MUM_OPEN:
            stage = _MUM_OPEN[state]
        elif state or r.get("csp_id"):
            stage = "received"
        else:
            stage = "no_csp"
        booked = _ist(r.get("booked_at"))
        bdt = datetime.strptime(booked, "%Y-%m-%d %H:%M") if booked else now
        moved = _ist(r.get("last_moved")) or _ist(r.get("task_updated")) or booked
        mdt = datetime.strptime(moved, "%Y-%m-%d %H:%M") if moved else bdt
        z = _mum_zone(r.get("lat"), r.get("lng"))
        c = csps.get(r.get("csp_id") or "") or {}
        owner, bucket, why = (_fail_owner(r.get("last_reason")) if stage.startswith("stuck")
                              else ("", "", ""))
        sgroup, slabel, sdetail = _mum_source(r)
        rows.append({
            "key": r.get("connection_id") or f"{r.get('mobile')}|{r.get('booked_at')}",
            "mobile": r.get("mobile"), "name": r.get("cust_name") or "",
            "booking_id": r.get("booking_id"),
            "booked_at": booked, "booked_on": (r.get("booked_on") or "")[:10],
            "age_days": max(0, (now - bdt).days), "idle_days": max(0, (now - mdt).days),
            "is_mkt": (r.get("booked_on") or "")[:10] >= MUMBAI_MKT_START,
            "source": slabel, "source_group": sgroup, "source_detail": sdetail,
            "source_raw": r.get("source") or "", "lead_source": r.get("lead_source") or "",
            "flow": r.get("flow") or "",
            "city": r.get("city") or "", "locality": r.get("locality") or "",
            "pincode": r.get("pincode") or "", "address": r.get("address") or "",
            "lat": r.get("lat"), "lng": r.get("lng"),
            "zone": z["name"] if z else None, "zone_id": z["id"] if z else None,
            "tier": z["tier"] if z else None, "cell": z["cell"] if z else None,
            "pref_install": (r.get("pref_install") or "")[:10] or None,
            "stage": stage, "tas_state": state or None,
            "task_created": _ist(r.get("task_created")),
            "slot_proposed": (r.get("slot_proposed") or "")[:10] or None,
            "slot_confirmed": _ist(r.get("slot_confirmed")),
            "tech_assigned": r.get("tech_assigned") == 1,
            "tech_assigned_at": _ist(r.get("tech_assigned_at")),
            "installed_at": _ist(r.get("installed_at")) or _ist(r.get("fct_install")),
            "cancelled_at": _ist(r.get("cancelled_at")), "cancel_reason": r.get("cancel_reason"),
            "last_reason": r.get("last_reason"), "last_moved": moved,
            "fail_owner": owner, "fail_bucket": bucket, "fail_why": why,
            "refarms": max(0, (r.get("n_candidates") or 1) - 1),
            "csp_id": r.get("csp_id"), "csp_name": r.get("csp_name") or c.get("csp_name") or "",
            "csp_poc": r.get("csp_poc") or "", "csp_mobile": r.get("csp_mobile") or "",
            "csp_group": r.get("csp_group") or "", "csp_status": r.get("csp_status") or "",
            "partner_id": r.get("partner_id") or c.get("partner_id"),
            "csp_region": c.get("region") or "", "csp_am": c.get("am") or "",
            "csp_alignment": c.get("alignment") or "",
            "csp_align_label": c.get("alignment_label") or "",
            "csp_ordering": c.get("ordering_enabled") or "",
            "csp_state": c.get("csp_state") or "",
        })
    # One entry per customer x CSP. A customer who times out and re-books lands on
    # the same CSP as a new connection, so the SQL hands back one journey per
    # re-booking and the same person shows up under "timed out" AND "installed".
    # Keep the latest journey (its stage is the truth today); remember the earlier
    # keys so call logs filed against them still attach, and count the journeys.
    # Demand is dated from the FIRST booking - a re-booking is not new demand.
    rows.sort(key=lambda r: r["booked_at"] or "")
    merged = {}
    for r in rows:
        k = (r["mobile"], r["csp_id"] or "")
        prev = merged.get(k)
        if prev is None:
            r["journeys"], r["prev_keys"] = 1, []
            r["first_booked_on"], r["first_booked_at"] = r["booked_on"], r["booked_at"]
        else:
            r["journeys"] = prev["journeys"] + 1
            r["prev_keys"] = prev["prev_keys"] + [prev["key"]]
            r["first_booked_on"], r["first_booked_at"] = prev["first_booked_on"], prev["first_booked_at"]
        r["is_mkt"] = r["first_booked_on"] >= MUMBAI_MKT_START
        merged[k] = r
    rows = list(merged.values())
    # Latest booking day first; within a day the ones closest to an install come
    # first (technician assigned > slot confirmed > proposed/received > stuck), so
    # the caller protects today's near-installs before chasing timeouts.
    rows.sort(key=lambda r: (r["booked_on"], MUM_DAY_PRIORITY.get(r["stage"], 0),
                             r["booked_at"] or ""), reverse=True)

    def _count(pred):
        return sum(1 for r in rows if pred(r))
    summary = {
        "total": len(rows), "mkt": _count(lambda r: r["is_mkt"]),
        "today": _count(lambda r: r["booked_on"] == today),
        "installed": _count(lambda r: r["stage"] == "installed"),
        "tech": _count(lambda r: r["tech_assigned"] or r["stage"] == "installed"),
        "cancelled": _count(lambda r: r["stage"] == "cancelled"),
        "open": _count(lambda r: r["stage"] in MUM_OPEN_STAGES),
        "stuck": _count(lambda r: r["stage"].startswith("stuck")),
        "by_stage": {s: _count(lambda r, s=s: r["stage"] == s) for s in MUM_STAGE_ORDER},
        "by_source": {}, "by_source_group": {},
    }
    for r in rows:
        summary["by_source"][r["source"]] = summary["by_source"].get(r["source"], 0) + 1
        summary["by_source_group"][r["source_group"]] = summary["by_source_group"].get(r["source_group"], 0) + 1
    # booked/paid/installed are keyed by the booking day (cohort view: how many of
    # that day's bookings ended up installed). installs_on/installs_on_paid are
    # keyed by the INSTALL day - what actually got activated each day.
    daily = {d: {"day": d, "booked": 0, "paid": 0, "installed": 0, "installs_on": 0, "installs_on_paid": 0}
             for d in _daterange(MUMBAI_START, today)}
    for r in rows:
        d = daily.get(r["first_booked_on"])   # demand counted once, on the day it first arrived
        if d:
            d["booked"] += 1
            d["paid"] += 1 if r["source_group"] == "paid" else 0
            d["installed"] += 1 if r["stage"] == "installed" else 0
        if r["stage"] == "installed":
            di = daily.get((r["installed_at"] or "")[:10])
            if di:
                di["installs_on"] += 1
                di["installs_on_paid"] += 1 if r["source_group"] == "paid" else 0
    by_csp = {}
    for r in rows:
        if not r["csp_id"]:
            continue
        c = by_csp.setdefault(r["csp_id"], {
            "csp_id": r["csp_id"], "csp_name": r["csp_name"], "csp_poc": r["csp_poc"],
            "csp_mobile": r["csp_mobile"], "partner_id": r["partner_id"],
            "region": r["csp_region"], "am": r["csp_am"], "alignment": r["csp_alignment"],
            "align_label": r["csp_align_label"], "ordering": r["csp_ordering"],
            "total": 0, "open": 0, "stuck": 0,
            "installed": 0, "cancelled": 0, "oldest_open": 0})
        c["total"] += 1
        if r["stage"] in MUM_OPEN_STAGES:
            c["open"] += 1
            c["oldest_open"] = max(c["oldest_open"], r["age_days"])
        elif r["stage"].startswith("stuck"):
            c["stuck"] += 1
            c["oldest_open"] = max(c["oldest_open"], r["age_days"])
        elif r["stage"] == "installed":
            c["installed"] += 1
        elif r["stage"] == "cancelled":
            c["cancelled"] += 1
    csp_rows = sorted(by_csp.values(), key=lambda c: (-(c["open"] + c["stuck"]), -c["oldest_open"]))
    return {"asof": datetime.now(IST).isoformat(timespec="seconds"),
            "focus": _mum_focus(rows, csps, today),
            "plan": _mum_plan(rows, today),
            "start": MUMBAI_START, "mkt_start": MUMBAI_MKT_START,
            "ttl_min": MUMBAI_TTL_S // 60, "csps_loaded": len(csps),
            "alignment_live": align_err is None, "alignment_changed": align_changed,
            "alignment_error": align_err,
            "zones_loaded": len(_mum_load_zones()),
            "summary": summary, "daily": sorted(daily.values(), key=lambda d: d["day"]),
            "csps": csp_rows, "rows": rows}


_MUM_PROPOSED_ON = {"slot_proposed", "slot_confirmed", "tech_assigned", "installed"}


def _mum_focus(rows, csps, today):
    """Focus-zone funnel per CSP: bookings the CSP holds whose (latest) booking day is
    on or after MUMBAI_FOCUS_START, and how far each got. Tech assigned counts an
    install too (it had one); installs_done counts installs completed since the start
    on ANY booking, so pre-activity bookings closing now show up as work done."""
    start = MUMBAI_FOCUS_START
    b0, b1 = MUMBAI_FOCUS_BASE
    days = max(1, (date.fromisoformat(today) - date.fromisoformat(start)).days + 1)
    base_days = (date.fromisoformat(b1) - date.fromisoformat(b0)).days + 1
    names = {r["csp_id"]: r["csp_name"] for r in rows if r["csp_id"] and r["csp_name"]}

    # rows is one entry per customer x CSP, so a customer one CSP declined and the
    # next CSP installed would count twice. Count each customer once, on the CSP
    # holding their latest booking (its stage is the truth today).
    focus_ids = {cid for z in MUMBAI_FOCUS_ZONES for cid in z["csps"]}

    def per_customer(rs):
        latest = {}
        for r in sorted(rs, key=lambda r: r["booked_at"] or ""):
            latest[r["mobile"] or r["key"]] = r
        return list(latest.values())

    frows = [r for r in rows if r["csp_id"] in focus_ids]
    cur_all = per_customer([r for r in frows if r["booked_on"] >= start])
    base_all = per_customer([r for r in frows if b0 <= r["first_booked_on"] <= b1])

    def funnel(rs):
        f = {"bookings": len(rs),
             "proposed": sum(1 for r in rs if r["stage"] in _MUM_PROPOSED_ON or r["slot_proposed"]),
             "tech": sum(1 for r in rs if r["tech_assigned"] or r["stage"] == "installed"),
             "installed": sum(1 for r in rs if r["stage"] == "installed"),
             "open": sum(1 for r in rs if r["stage"] in MUM_OPEN_STAGES),
             "lost": sum(1 for r in rs if r["stage"].startswith("stuck")),
             "cancelled": sum(1 for r in rs if r["stage"] == "cancelled")}
        return f

    zones, bookings = [], []
    for z in MUMBAI_FOCUS_ZONES:
        ids = set(z["csps"])
        zrows = [r for r in rows if r["csp_id"] in ids]
        cur = [r for r in cur_all if r["csp_id"] in ids]
        out = []
        for cid in z["csps"]:
            mine = [r for r in cur if r["csp_id"] == cid]
            base = [r for r in base_all if r["csp_id"] == cid]
            c = csps.get(cid) or {}
            out.append({"csp_id": cid, "csp_name": names.get(cid) or c.get("csp_name") or cid,
                        "align_label": c.get("alignment_label") or "", "am": c.get("am") or "",
                        **funnel(mine),
                        "installs_done": sum(1 for r in zrows if r["csp_id"] == cid and r["stage"] == "installed"
                                             and (r["installed_at"] or "")[:10] >= start),
                        "base_per_day": round(len(base) / base_days, 2)})
        daily = {d: {"day": d, "bookings": 0, "tech": 0, "installs_done": 0}
                 for d in _daterange(start, today)}
        for r in cur:
            if r["booked_on"] in daily:
                daily[r["booked_on"]]["bookings"] += 1
                daily[r["booked_on"]]["tech"] += 1 if (r["tech_assigned"] or r["stage"] == "installed") else 0
        for r in zrows:
            d = daily.get((r["installed_at"] or "")[:10]) if r["stage"] == "installed" else None
            if d:
                d["installs_done"] += 1
        tot = funnel(cur)
        tot["installs_done"] = sum(c["installs_done"] for c in out)
        tot["base_per_day"] = round(sum(c["base_per_day"] for c in out), 2)
        zones.append({"zone": z["zone"], "offer": z["offer"], "csps": out, "total": tot,
                      "daily": sorted(daily.values(), key=lambda d: d["day"])})
        for r in cur:
            bookings.append({"zone": z["zone"], "booked_at": r["booked_at"], "name": r["name"],
                             "locality": r["locality"] or r["address"], "csp_name": r["csp_name"],
                             "stage": r["stage"], "last_reason": r["last_reason"],
                             "source": r["source"], "key": r["key"]})
    bookings.sort(key=lambda b: b["booked_at"] or "", reverse=True)
    return {"start": start, "days": days, "base": [b0, b1], "zones": zones, "bookings": bookings,
            "benchmarks": {"per_csp_day": 1.1, "tech_rate": 0.5, "install_of_tech": 0.6,
                           "install_rate": [0.45, 0.5]}}


_MUM_PLAN_CATS = (("A", "A zones"), ("N", "Non-A zones"), ("O", "Outside the circles"))


def _mum_plan(rows, today):
    """A / non-A marketing-plan funnel, by where the customer is (not by CSP). Same
    counting rules as the focus page: each customer once, on their latest booking;
    a booking counts when booked on or after the plan start; installs_done counts
    installs completed since the start on ANY booking located in the circle."""
    start = MUMBAI_PLAN_START
    b0, b1 = MUMBAI_PLAN_BASE
    days = max(1, (date.fromisoformat(today) - date.fromisoformat(start)).days + 1)
    base_days = (date.fromisoformat(b1) - date.fromisoformat(b0)).days + 1

    def per_customer(rs):
        latest = {}
        for r in sorted(rs, key=lambda r: r["booked_at"] or ""):
            latest[r["mobile"] or r["key"]] = r
        return list(latest.values())

    def place(r):
        c = _mum_circle(r["lat"], r["lng"])
        if c == "nolocation":
            return "O", None, False
        return (c["cat"], c["circle"], True) if c else ("O", None, True)

    def funnel(rs):
        return {"bookings": len(rs),
                "proposed": sum(1 for r in rs if r["stage"] in _MUM_PROPOSED_ON or r["slot_proposed"]),
                "tech": sum(1 for r in rs if r["tech_assigned"] or r["stage"] == "installed"),
                "installed": sum(1 for r in rs if r["stage"] == "installed"),
                "open": sum(1 for r in rs if r["stage"] in MUM_OPEN_STAGES),
                "lost": sum(1 for r in rs if r["stage"].startswith("stuck")),
                "cancelled": sum(1 for r in rs if r["stage"] == "cancelled")}

    cur = [dict(r, _p=place(r)) for r in per_customer([r for r in rows if r["booked_on"] >= start])]
    base = [dict(r, _p=place(r)) for r in per_customer([r for r in rows if b0 <= r["first_booked_on"] <= b1])]
    done = [dict(r, _p=place(r)) for r in per_customer(
        [r for r in rows if r["stage"] == "installed" and (r["installed_at"] or "")[:10] >= start])]
    no_location = sum(1 for r in cur if not r["_p"][2])

    cats, bookings = [], []
    for cat, label in _MUM_PLAN_CATS:
        names = [c["circle"] for c in _mum_load_circles() if c["cat"] == cat]
        radius = {c["circle"]: c["radius_km"] for c in _mum_load_circles()}
        ccur = [r for r in cur if r["_p"][0] == cat]
        cbase = [r for r in base if r["_p"][0] == cat]
        cdone = [r for r in done if r["_p"][0] == cat]
        circles = []
        for n in names:
            mine = [r for r in ccur if r["_p"][1] == n]
            by_csp = {}
            for r in mine:
                if r["csp_name"]:
                    by_csp[r["csp_name"]] = by_csp.get(r["csp_name"], 0) + 1
            circles.append({"circle": n, "radius_km": radius[n], **funnel(mine),
                            "installs_done": sum(1 for r in cdone if r["_p"][1] == n),
                            "base_per_day": round(sum(1 for r in cbase if r["_p"][1] == n) / base_days, 2),
                            "csps": sorted(by_csp.items(), key=lambda x: -x[1])[:3]})
        tot = funnel(ccur)
        tot["installs_done"] = len(cdone)
        tot["base_per_day"] = round(len(cbase) / base_days, 2)
        daily = {d: {"day": d, "bookings": 0, "tech": 0, "installs_done": 0}
                 for d in _daterange(start, today)}
        for r in ccur:
            if r["booked_on"] in daily:
                daily[r["booked_on"]]["bookings"] += 1
                daily[r["booked_on"]]["tech"] += 1 if (r["tech_assigned"] or r["stage"] == "installed") else 0
        for r in cdone:
            d = daily.get((r["installed_at"] or "")[:10])
            if d:
                d["installs_done"] += 1
        cats.append({"cat": cat, "label": label, "circles": circles, "total": tot,
                     "daily": sorted(daily.values(), key=lambda d: d["day"])})
        for r in ccur:
            bookings.append({"cat": cat, "circle": r["_p"][1] or "", "booked_at": r["booked_at"],
                             "name": r["name"], "locality": r["locality"] or r["address"],
                             "csp_name": r["csp_name"], "stage": r["stage"],
                             "last_reason": r["last_reason"], "source": r["source"], "key": r["key"]})
    bookings.sort(key=lambda b: b["booked_at"] or "", reverse=True)
    return {"start": start, "days": days, "base": [b0, b1], "base_days": base_days,
            "cats": cats, "bookings": bookings, "no_location": no_location,
            "benchmarks": {"tech_rate": 0.5, "install_of_tech": 0.6, "install_rate": [0.45, 0.5]}}


_mum_cache = {"packed": None, "at": 0.0}
_mum_lock = threading.Lock()
_mum_building = threading.Event()


def _mum_build():
    try:
        packed = _pack(compute_mumbai())
        with _mum_lock:
            _mum_cache["packed"] = packed
            _mum_cache["at"] = time.time()
    except Exception:
        traceback.print_exc()
    finally:
        _mum_building.clear()


def serve_mumbai(force=False):
    """Same shape as serve(): last-good bytes straight away, rebuild off the request
    path once the TTL lapses. Only a cold start or a forced refresh waits on Metabase."""
    stale = time.time() - _mum_cache["at"] >= MUMBAI_TTL_S
    if _mum_cache["packed"] is None or force:
        if not _mum_building.is_set():
            _mum_building.set()
            _mum_build()
    elif stale and not _mum_building.is_set():
        _mum_building.set()
        threading.Thread(target=_mum_build, daemon=True).start()
    return _mum_cache["packed"] or _pack({"error": "mumbai data unavailable"})


# ----------------------------------------------------------------------------
# Mumbai offline QRs (/mumbai/qr): flyer and sticker QR funnel per QR per IST day, from
# the Branch copies in Snowflake. Own cache: Branch is a different source from the
# bookings, and this page must not slow /mumbai.json.
# ----------------------------------------------------------------------------
MUMBAI_QR_START = "2026-12-08"           # A-zone offline launch; the page shows this day on
MUMBAI_OFFLINE_A_START = "2026-12-08"    # A-zone flyer + sticker deployment began
MUMBAI_QR_TTL_S = 30 * 60
MUMBAI_QR_LABELS = {
    "flyer_mumbai_nov26": "P2 flyer (23 Nov)",
    "wiom23offer_sticker_S1_MUM": "Sticker S1",
    "wiom23offer_flyer_QR3_MUM": "Older flyer QR3",
}
_MUM_QR_COLS = ("scans", "app_installs", "reinstalls", "app_opens", "checked",
                "check_passed", "booking_fee_paid", "bookings_confirmed")
_mum_qr_cache = {"packed": None, "at": 0.0}
_mum_qr_lock = threading.Lock()


def compute_mumbai_qr():
    sql = open(os.path.join(BASE_DIR, "sql", "mumbai_qr.sql"), encoding="utf-8").read()
    raw = metabase_sql(sql.replace("{START_DATE}", MUMBAI_QR_START))
    rows, latest = [], None
    for r in raw:
        r = {k.lower(): v for k, v in r.items()}
        latest = latest or r.get("latest_click")
        if not any(r.get(c) for c in _MUM_QR_COLS):
            continue
        rows.append({"qr": r["qr"], "day": r["ist_date"],
                     **{c: int(r.get(c) or 0) for c in _MUM_QR_COLS}})
    data_through = None
    if latest:
        try:
            ts = datetime.fromisoformat(str(latest).replace("+0000", "+00:00"))
            data_through = ts.astimezone(IST).isoformat(timespec="minutes")
        except ValueError:
            data_through = str(latest)
    qrs = sorted({r["qr"] for r in rows}, key=lambda q: (q not in MUMBAI_QR_LABELS, q))
    return {"asof": datetime.now(IST).isoformat(timespec="seconds"),
            "start": MUMBAI_QR_START, "a_start": MUMBAI_OFFLINE_A_START,
            "today": datetime.now(IST).date().isoformat(),
            "data_through": data_through, "ttl_min": MUMBAI_QR_TTL_S // 60,
            "qrs": [{"qr": q, "label": MUMBAI_QR_LABELS.get(q, q)} for q in qrs],
            "cols": list(_MUM_QR_COLS), "rows": rows}


# CSP rate card (same for every CSP), shown on /tasklist for CSP calls. The PDF lives in
# the private bucket, not the repo (the repo is public). To replace it, upload the new
# PDF to RATECARD_OBJECT (upsert) and restart; the bytes are cached for the process.
RATECARD_OBJECT = "ratecards/csp-rate-card-2026-06-17.pdf"
_ratecard = {"pdf": None}


def ratecard_pdf():
    if _ratecard["pdf"] is None:
        _ratecard["pdf"] = storage_download(RATECARD_OBJECT)[0]
    return _ratecard["pdf"]


def serve_mumbai_qr(force=False):
    with _mum_qr_lock:
        if force or _mum_qr_cache["packed"] is None or time.time() - _mum_qr_cache["at"] >= MUMBAI_QR_TTL_S:
            try:
                _mum_qr_cache["packed"] = _pack(compute_mumbai_qr())
                _mum_qr_cache["at"] = time.time()
            except Exception:
                traceback.print_exc()
        return _mum_qr_cache["packed"] or _pack({"error": "QR data unavailable"})


# ----------------------------------------------------------------------------
# Mumbai -> Slack: every hour, rebuild /mumbai and post what changed since the last
# post — new bookings, re-bookings, and bookings that moved to another CSP — with
# the lead's current stage. Posts as the user (SLACK_USER_TOKEN) because the target
# is a group DM, which a bot cannot join. Off unless MUMBAI_SLACK_NOTIFY=1, so a
# local server never double-posts or races the deployed one on the saved state.
# ----------------------------------------------------------------------------
MUMBAI_SLACK_CHANNEL = os.environ.get("MUMBAI_SLACK_CHANNEL", "C0C2QG9JGTA")
MUMBAI_NOTIFY_STATE = "mumbai/notify_state.json"
MUMBAI_PAGE_URL = "https://mg-dashboard-production-c9be.up.railway.app/mumbai"
_MUM_STAGE_TEXT = {
    "stuck_timeout": "Lost · CSP timed out", "stuck_declined": "Lost · CSP declined",
    "stuck_failed": "Lost · install failed", "no_csp": "No CSP yet",
    "received": "CSP received", "slot_proposed": "Slot proposed",
    "slot_confirmed": "Slot confirmed", "tech_assigned": "Technician assigned",
    "installed": "Installed", "cancelled": "Cancelled by customer"}
_MUM_CATEGORIES = ["New booking", "Re-booking", "CSP change", "Re-booking · CSP change"]


def _mum_customer_key(r):
    # Hashed so the state file in storage carries no phone numbers.
    return hashlib.sha256((r["mobile"] or r["key"] or "").encode()).hexdigest()[:20]


def _mum_snapshot(rows):
    """Per customer: the connection, CSP and stage of their latest booking — the same
    'latest booking holds the truth' rule as the focus page."""
    latest = {}
    for r in sorted(rows, key=lambda r: r["booked_at"] or ""):
        latest[_mum_customer_key(r)] = r
    return latest


def _mum_changes(prev, latest):
    out = []
    for h, r in latest.items():
        p = prev.get(h)
        if p is None:
            cat = "New booking"
        else:
            rebooked = r["key"] != p["key"]
            moved = (r["csp_id"] or "") != (p["csp"] or "")
            if rebooked and moved:
                cat = "Re-booking · CSP change"
            elif moved:
                cat = "CSP change"
            elif rebooked:
                cat = "Re-booking"
            else:
                continue
        out.append({"cat": cat, "row": r, "prev_csp": (p or {}).get("csp_name") or ""})
    return out


def _mum_line(c):
    r = c["row"]
    csp = r["csp_name"] or r["csp_id"] or "No CSP yet"
    if "CSP change" in c["cat"]:
        csp = f"{c['prev_csp'] or 'No CSP'} → {csp}"
    where = r["locality"] or r["zone"] or ""
    bits = [f"*{csp}*", _MUM_STAGE_TEXT.get(r["stage"], r["stage"])]
    if r["name"]:
        bits.append(r["name"])
    if where:
        bits.append(where)
    if r["booked_at"]:
        bits.append("booked " + datetime.strptime(r["booked_at"], "%Y-%m-%d %H:%M").strftime("%d %b %H:%M"))
    return "• " + " · ".join(bits)


def _mum_messages(changes, since, now):
    counts = {k: sum(1 for c in changes if c["cat"] == k) for k in _MUM_CATEGORIES}
    head = (f"*Mumbai bookings — changes {since:%d %b %H:%M} to {now:%d %b %H:%M} IST*\n"
            + "  ·  ".join(f"{k}: {n}" for k, n in counts.items() if n))
    lines = []
    for k in _MUM_CATEGORIES:
        group = sorted((c for c in changes if c["cat"] == k),
                       key=lambda c: c["row"]["booked_at"] or "", reverse=True)
        if group:
            lines.append(f"\n*{k}* ({len(group)})")
            lines.extend(_mum_line(c) for c in group)
    lines.append(f"\n<{MUMBAI_PAGE_URL}|Open the Mumbai dashboard>")
    # Slack truncates long messages; split into chunks of ~40 lines.
    msgs, cur = [], [head]
    for ln in lines:
        if len(cur) >= 40:
            msgs.append("\n".join(cur))
            cur = ["_(continued)_"]
        cur.append(ln)
    msgs.append("\n".join(cur))
    return msgs


def _slack_call(token, method, payload):
    req = urllib.request.Request(
        "https://slack.com/api/" + method, data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json; charset=utf-8",
                 "Authorization": "Bearer " + token})
    with urllib.request.urlopen(req, timeout=30) as resp:
        out = json.loads(resp.read())
    if not out.get("ok"):
        raise RuntimeError(f"Slack {method} failed: {out.get('error')}")
    return out


def _mum_alert(text):
    """Best-effort failure DM to the owner via the bot (cron_alert pattern). Never raises."""
    try:
        tok, email = os.environ.get("SLACK_BOT_TOKEN"), os.environ.get("SLACK_ALERT_EMAIL")
        if not (tok and email):
            return
        q = urllib.parse.urlencode({"email": email})
        req = urllib.request.Request(f"https://slack.com/api/users.lookupByEmail?{q}",
                                     headers={"Authorization": "Bearer " + tok})
        with urllib.request.urlopen(req, timeout=20) as resp:
            u = json.loads(resp.read())
        if u.get("ok"):
            _slack_call(tok, "chat.postMessage", {"channel": u["user"]["id"], "text": text})
    except Exception as e:
        print("mumbai notify: alert not delivered:", type(e).__name__, e)


def mumbai_notify_once():
    """Rebuild the Mumbai data (this IS the dashboard refresh), diff against the last
    posted state, post the changes, then save the new state. State is saved only
    after a successful post, so a failed hour is retried — not lost — next hour."""
    token = _require("SLACK_USER_TOKEN")
    data = compute_mumbai()
    packed = _pack(data)
    with _mum_lock:
        _mum_cache["packed"] = packed
        _mum_cache["at"] = time.time()
    latest = _mum_snapshot(data["rows"])
    now = datetime.now(IST).replace(tzinfo=None, second=0, microsecond=0)
    try:
        prev_doc = json.loads(storage_download(MUMBAI_NOTIFY_STATE)[0])
    except urllib.error.HTTPError as e:
        if e.code not in (400, 404):
            raise
        prev_doc = None   # first run: take a baseline, post nothing
    posted = 0
    if prev_doc is not None:
        changes = _mum_changes(prev_doc["customers"], latest)
        if changes:
            since = datetime.fromisoformat(prev_doc["asof"])
            for text in _mum_messages(changes, since, now):
                _slack_call(token, "chat.postMessage",
                            {"channel": MUMBAI_SLACK_CHANNEL, "text": text,
                             "unfurl_links": False, "unfurl_media": False})
            posted = len(changes)
    state = {"asof": now.isoformat(timespec="minutes"),
             "customers": {h: {"key": r["key"], "csp": r["csp_id"] or "",
                               "csp_name": r["csp_name"] or "", "stage": r["stage"]}
                           for h, r in latest.items()}}
    storage_upload(MUMBAI_NOTIFY_STATE, json.dumps(state).encode(), "application/json", upsert=True)
    print(f"mumbai notify: {'baseline saved' if prev_doc is None else f'{posted} change(s) posted'}")
    return posted


# ----------------------------------------------------------------------------
# /tasklist — one CSP's pending app tasks (install, service, pickup, claim), pulled
# live from the CSP-app service tables on demand. No cache and no schedule for the
# tasks; only the CSP dropdown is cached. Scope for now: active Mumbai CSPs.
# ----------------------------------------------------------------------------
_CSP_ID_RE = re.compile(r"^[a-z0-9]{3,16}$")


def tasklist_csps():
    """The dropdown: Mumbai CSPs from the stored CSP list. No Metabase call — this is a
    relationship-management page, so Metabase is only ever asked about the one CSP
    picked (live status and exit are checked in tasklist_tasks)."""
    rows = [{"csp_id": cid, "name": c.get("csp_name") or cid, "partner_id": c.get("partner_id"),
             "region": c.get("region") or "", "am": c.get("am") or ""}
            for cid, c in _mum_load_csps().items() if _CSP_ID_RE.match(cid)]
    return sorted(rows, key=lambda r: r["name"].lower())


TASKLIST_TTL_S = 10 * 60
_tasklist_cache = {}      # csp_id -> (built_at, result); filled only by on-demand pulls


def tasklist_tasks(csp_id, force=False):
    allowed = {r["csp_id"]: r for r in tasklist_csps()}
    if csp_id not in allowed:     # also what keeps the id safe to put in the SQL
        raise ValueError("unknown CSP")
    hit = _tasklist_cache.get(csp_id)
    if hit and not force and time.time() - hit[0] < TASKLIST_TTL_S:
        return hit[1]

    # The three CSP-scoped reads go to Snowflake as ONE statement. Each runs in ~1s, but
    # METABASE_WH (X-Small, shared company-wide) often queues queries for 10s-4min under
    # overload; three parallel queries meant waiting on the unluckiest of three queues.
    # Each part's rows travel as a JSON object tagged with the part name.
    def part(tag, name):
        sql = open(os.path.join(BASE_DIR, "sql", name), encoding="utf-8").read()
        return (f"select '{tag}' as part, object_construct_keep_null(*) as j from (\n"
                f"{sql.replace('{CSP_ID}', csp_id).strip()}\n)")
    sql = "\nunion all\n".join(part(t, n) for t, n in (
        ("profile", "csp_profile.sql"), ("task", "csp_tasks.sql"), ("metric", "csp_metrics.sql")))
    got = {"profile": [], "task": [], "metric": []}
    for r in metabase_sql(sql):
        j = json.loads(r["j"]) if isinstance(r["j"], str) else r["j"]
        got[r["part"]].append({k.lower(): v for k, v in j.items()})
    prof = (got["profile"] or [{}])[0]
    rows = sorted(got["task"], key=lambda r: r.get("created_ist") or "")
    metrics = sorted(got["metric"], key=lambda r: r.get("day") or "")
    synced = max((r["synced_ist"] for r in rows if r.get("synced_ist")), default=None)
    keep = ("kind", "type_label", "state", "task_id", "ref_id", "customer_name", "device_id",
            "place", "assignee", "detail", "created_ist", "deadline_ist", "updated_ist")
    csp = dict(allowed[csp_id], status=prof.get("status") or "NOT FOUND",
               exiting=bool(prof.get("exit_state")))
    out = {"asof": datetime.now(IST).isoformat(timespec="seconds"), "synced": synced,
           "csp": csp, "rows": [{k: r.get(k) for k in keep} for r in rows], "metrics": metrics}
    _tasklist_cache[csp_id] = (time.time(), out)
    return out


def _mum_notifier():
    """Runs at the top of every IST hour outside WARM_QUIET_HOURS. Overnight changes
    are not lost: the 07:00 run diffs against the 22:00 state and posts them all."""
    while True:
        now = datetime.now(IST)
        nxt = (now + timedelta(hours=1)).replace(minute=0, second=30, microsecond=0)
        time.sleep(max(1, (nxt - now).total_seconds()))
        hr = datetime.now(IST).hour
        if hr >= WARM_QUIET_HOURS[0] or hr < WARM_QUIET_HOURS[1]:
            continue
        try:
            mumbai_notify_once()
        except Exception as e:
            traceback.print_exc()
            _mum_alert(f":red_circle: *Mumbai booking updates — hourly post failed*\n"
                       f"{datetime.now(IST):%d %b %Y %H:%M} IST\n*{type(e).__name__}:* {str(e)[:300]}\n"
                       f"Nothing was posted this hour; the changes will be retried at the next run.")


# ----------------------------------------------------------------------------
# Mumbai leave agent: while the owner is on leave, every morning
#   10:00  DM Sandeep and Prashant their follow-ups (bookings at their tagged CSPs that are
#          still open, callbacks due, CSP losses of the last 3 days) and the offline task;
#   10:00  post a draft of Nishit's update in the owner's private draft channel. The owner
#          replies in the thread: "send", edit commands, or "final:" + the exact text. Approved text goes to Nishit at 11:00, or on approval
#          if that is later. Nothing goes to Nishit without approval. Edits are short commands
#          (replace / add / remove / final), applied exactly as written; no model is involved.
# Off unless MUMBAI_AGENT=1, and only between MUMBAI_AGENT_FROM and MUMBAI_AGENT_UNTIL.
# The CSP -> PSL tagging and the Slack user IDs are not in this file (the repo is public):
# the tagging is a private storage object, the IDs are in MUMBAI_AGENT_PEOPLE and MUMBAI_NISHIT_DM.
# State is saved in storage after every send, so a restart never sends a message twice.
# ----------------------------------------------------------------------------
MUMBAI_AGENT_FROM = os.environ.get("MUMBAI_AGENT_FROM", "2026-12-11")
MUMBAI_AGENT_UNTIL = os.environ.get("MUMBAI_AGENT_UNTIL", "2026-12-21")
MUMBAI_AGENT_STATE = "mumbai/agent_state.json"
MUMBAI_PSL_OBJECT = "mumbai/psl_tagging.json"   # {"CSP name": "Sandeep" | "Prashant"}
MUMBAI_AGENT_SEND_AT = "10:00"
MUMBAI_NISHIT_AT = "11:00"
MUMBAI_DRAFT_CUTOFF = "20:00"
MUMBAI_OFFLINE_FIELD_END = "2026-12-12"   # plan B: 10 people x 5 days from 8 Dec
MUMBAI_OFFLINE_CIRCLES = {"C1+C8-1", "C1+C8-2", "C2-1", "C2-2", "C2-3", "C3-1",
                          "S2", "C5-1", "C5-2", "C6-1", "C6-2", "C6-3"}
MUMBAI_REPORTEES = ("Sandeep", "Prashant")
MUMBAI_PSL_FALLBACK = "Sandeep"   # bookings at untagged CSPs, or with no CSP yet
_MUM_OPEN_STAGES = ("no_csp", "received", "slot_proposed", "slot_confirmed", "tech_assigned")
_MUM_APPROVE = {"send", "send it", "ok", "okay", "yes", "approve", "approved", "go", "lgtm",
                "looks good", "good to go", ":+1:", ":thumbsup:"}
_MUM_EDIT_HELP = ("Reply in this thread (or in the channel):\n"
                  "• *send* to approve it as it is\n"
                  "• *replace:* old text => new text\n"
                  "• *add:* a new line, put at the end\n"
                  "• *remove:* text (removes every line that contains it)\n"
                  "• *final:* followed by the exact message, which is then approved\n"
                  "Put several edits in one reply, one per line.")
_mum_agent_alerted = {"at": 0.0}


def _slack_get(token, method, params):
    q = urllib.parse.urlencode(params)
    req = urllib.request.Request(f"https://slack.com/api/{method}?{q}",
                                 headers={"Authorization": "Bearer " + token})
    with urllib.request.urlopen(req, timeout=30) as resp:
        out = json.loads(resp.read())
    if not out.get("ok"):
        raise RuntimeError(f"Slack {method} failed: {out.get('error')}")
    return out


def _mum_csp_key(name):
    return re.sub(r"[^a-z0-9]", "", (name or "").lower())


def _mum_psl_map():
    raw = json.loads(storage_download(MUMBAI_PSL_OBJECT)[0])
    return {_mum_csp_key(k): v for k, v in raw.items() if _mum_csp_key(k)}


def _mum_psl_for(csp_name, psl, fallback=MUMBAI_PSL_FALLBACK):
    """The CSV writes some names shorter than the app does ('Flexinet' vs 'Flexinet
    Broadband'), so a long-enough prefix match counts too."""
    k = _mum_csp_key(csp_name)
    if k in psl:
        return psl[k]
    for kk, who in psl.items():
        if k and len(min(k, kk, key=len)) >= 6 and (k.startswith(kk) or kk.startswith(k)):
            return who
    return fallback


def _mum_day(s):
    try:
        return datetime.fromisoformat(str(s)[:10]).strftime("%d %b")
    except ValueError:
        return str(s or "?")


def _mum_booking_line(r, today):
    place = (r.get("locality") or r.get("zone") or "").split(",")[0].strip()
    line = f"• `{r.get('booking_id') or '?'}` {r.get('csp_name') or 'No CSP yet'} · {place} · booked {_mum_day(r.get('booked_on'))}"
    if r["stage"] == "tech_assigned":
        line += f" · tech assigned {_mum_day(r.get('tech_assigned_at'))}"
    pref = (r.get("pref_install") or "")[:10]
    if pref:
        line += f" · install wanted {_mum_day(pref)}"
        if pref < today and r["stage"] in _MUM_OPEN_STAGES:
            line += " :warning: date passed"
    return line


def _mum_capped(lines, cap=15):
    if len(lines) <= cap:
        return lines
    return lines[:cap] + [f"   _…and {len(lines) - cap} more on the dashboard_"]


def _mum_qr_totals(qr):
    tot = {}
    for r in qr.get("rows") or []:
        t = tot.setdefault(r["qr"], {c: 0 for c in _MUM_QR_COLS})
        for c in _MUM_QR_COLS:
            t[c] += r.get(c) or 0
    labels = {q["qr"]: q["label"] for q in qr.get("qrs") or []}
    return [(labels.get(q, q), t) for q, t in tot.items()]


def _mum_reportee_message(name, data, calls, qr, psl, now):
    today = now.date().isoformat()
    yday = (now.date() - timedelta(days=1)).isoformat()
    since = (now.date() - timedelta(days=3)).isoformat()
    other = [p for p in MUMBAI_REPORTEES if p != name][0]
    rows = data["rows"]
    mine = [r for r in rows if _mum_psl_for(r.get("csp_name"), psl) == name]
    by_key = {r["key"]: r for r in rows}

    tech = sorted((r for r in mine if r["stage"] == "tech_assigned"),
                  key=lambda r: r.get("pref_install") or "")
    waiting = sorted((r for r in mine if r["stage"] in _MUM_OPEN_STAGES and r["stage"] != "tech_assigned"),
                     key=lambda r: r.get("booked_at") or "")
    lost = sorted((r for r in mine if r["stage"].startswith("stuck_")
                   and (r.get("last_moved") or "")[:10] >= since),
                  key=lambda r: r.get("last_moved") or "", reverse=True)

    # Callbacks this person promised: the latest call per booking, due today or earlier,
    # on a booking that is still open.
    latest = {}
    for c in calls or []:
        k = c.get("booking_key")
        if k and (k not in latest or (c.get("called_at") or "") > (latest[k].get("called_at") or "")):
            latest[k] = c
    week = (now.date() - timedelta(days=7)).isoformat()
    due, older = [], 0
    for k, c in latest.items():
        r = by_key.get(k)
        fu = (c.get("follow_up_on") or "")[:10]
        if (fu and fu <= today and name.lower() in (c.get("called_by") or "").lower()
                and r and r["stage"] in _MUM_OPEN_STAGES + ("stuck_timeout", "stuck_declined", "stuck_failed")):
            if fu < week:
                older += 1
                continue
            due.append(f"• `{r.get('booking_id')}` {r.get('csp_name') or 'No CSP yet'} · due {_mum_day(fu)}"
                       f" · last outcome: {c.get('outcome') or '?'}"
                       + (f" · next: {c['next_step'][:60]}" if c.get("next_step") else ""))
    ycalls = [c for c in calls or [] if (c.get("called_at") or "")[:10] == yday
              and name.lower() in (c.get("called_by") or "").lower()]

    t = f":clipboard: *Mumbai follow-ups for {now:%a %d %b}*, {name}\n"
    t += "_Bookings at the CSPs tagged to you in the Unblocking CSP sheet._\n\n"
    t += f"*1. Tech assigned, not installed yet ({len(tech)})*. Confirm the visit happens today.\n"
    t += "\n".join(_mum_capped([_mum_booking_line(r, today) for r in tech])) or "• None"
    t += f"\n\n*2. Waiting for the CSP to assign a tech ({len(waiting)})*\n"
    t += "\n".join(_mum_capped([_mum_booking_line(r, today) for r in waiting])) or "• None"
    t += f"\n\n*3. Your callbacks due in the last 7 days ({len(due)})*\n"
    t += "\n".join(_mum_capped(due)) or "• None"
    if older:
        t += f"\n   _Plus {older} callbacks more than 7 days overdue: close or reschedule them on the dashboard._"
    t += f"\n\n*4. Lost by the CSP in the last 3 days ({len(lost)})*. Call the CSP and try to recover.\n"
    t += "\n".join(_mum_capped([_mum_booking_line(r, today) + f" · {_MUM_STAGE_TEXT.get(r['stage'], r['stage'])}"
                                for r in lost])) or "• None"
    t += f"\n\n*5. Offline deployment*\n• Collate today's progress with {other}: stickers and flyers done by zone and circle."
    t += ("\n• Send it to Nishit as a DM by end of day." if name == "Sandeep"
          else "\n• Give your zones' numbers to Sandeep by end of day. Sandeep sends the combined update to Nishit.")
    qt = _mum_qr_totals(qr)
    if qt:
        t += "\n• QR scans since 8 Dec: " + ", ".join(f"{lbl} {v['scans']}" for lbl, v in qt)
    t += f"\n\n_Your calls yesterday: {len(ycalls)}. Full queue: <{MUMBAI_PAGE_URL}|/mumbai>._"
    summary = (f"{len(tech)} tech assigned, {len(waiting)} waiting for a tech, "
               f"{len(due)} callbacks due, {len(lost)} lost by the CSP")
    return t, summary


def _mum_nishit_draft(data, qr, now, note=None):
    yday = now.date() - timedelta(days=1)
    yd = yday.isoformat()
    rows = data["rows"]
    booked = [r for r in rows if r.get("booked_on") == yd]
    src = {}
    for r in booked:
        src[r.get("source_group")] = src.get(r.get("source_group"), 0) + 1
    installs = next((d.get("installs_on", 0) for d in data.get("daily") or [] if d.get("day") == yd), 0)

    t = f"*Mumbai restart: update for {yday:%a %d %b}*\n\n"
    t += (f"*Bookings:* {len(booked)} (paid {src.get('paid', 0)}, organic {src.get('organic', 0)}, "
          f"call centre {src.get('cc', 0)})\n")
    t += f"*Installs done:* {installs}\n"

    qt = _mum_qr_totals(qr)
    t += f"\n*Offline QR funnel, 8 Dec to {yday:%d %b}*\n"
    if qt:
        for lbl, v in qt:
            t += (f"• {lbl}: {v['scans']} scans → {v['app_installs']} app installs → "
                  f"{v['checked']} serviceability checks ({v['check_passed']} passed) → "
                  f"{v['booking_fee_paid']} booking fee paid → {v['bookings_confirmed']} bookings\n")
    else:
        t += "• No scans yet\n"

    if yd > MUMBAI_OFFLINE_FIELD_END:
        start = date.fromisoformat(MUMBAI_OFFLINE_A_START)
        n = min((yday - start).days + 1, 14)   # the plan data starts 24 Nov: 14 days before 8 Dec
        after = (start.isoformat(), (start + timedelta(days=n - 1)).isoformat())
        before = ((start - timedelta(days=n)).isoformat(), (start - timedelta(days=1)).isoformat())
        keys = {b["key"] for b in (data.get("plan") or {}).get("bookings") or []
                if b.get("circle") in MUMBAI_OFFLINE_CIRCLES}
        zr = [r for r in rows if r["key"] in keys]
        cnt = lambda f, w: sum(1 for r in zr if w[0] <= (r.get(f) or "")[:10] <= w[1])
        t += (f"\n*Offline zones (C1, C2, C3, C5, C6), {n} days from 8 Dec vs the {n} days before*\n"
              f"• Bookings: {cnt('booked_on', after)} vs {cnt('booked_on', before)}\n"
              f"• Installs: {cnt('installed_at', after)} vs {cnt('installed_at', before)}\n")

    if note:    # a one-off note the owner left for this day's update (agent state, "nishit_note")
        t += f"\n{note}\n"
    t += "\n_Field progress (stickers and flyers by zone) comes from Sandeep each evening._"
    return t


def _mum_apply_edits(draft, reply):
    """Apply the owner's edit commands (one per line) to the draft, exactly as written.
    Returns (new text, problems). Lines that are not a command are reported, not guessed at."""
    text, problems = draft, []
    for line in reply.splitlines():
        cmd, _, arg = line.strip().partition(":")
        cmd, arg = cmd.strip().lower().strip("*_"), arg.strip()
        if not line.strip():
            continue
        if cmd == "replace" and "=>" in arg:
            old, new = (s.strip() for s in arg.split("=>", 1))
            if old and old in text:
                text = text.replace(old, new)
            else:
                problems.append(f"not found in the draft: {old}")
        elif cmd == "add" and arg:
            text = text.rstrip("\n") + "\n" + arg
        elif cmd == "remove" and arg:
            kept = [ln for ln in text.splitlines() if arg not in ln]
            if len(kept) == len(text.splitlines()):
                problems.append(f"no line contains: {arg}")
            text = "\n".join(kept)
        else:
            problems.append(f"not a command: {line.strip()[:80]}")
    return text, problems


def _mum_agent_state():
    try:
        return json.loads(storage_download(MUMBAI_AGENT_STATE)[0])
    except urllib.error.HTTPError as e:
        if e.code not in (400, 404):
            raise
        return {}


def _mum_agent_save(st):
    for d in sorted(st)[:-14]:     # keep two weeks
        del st[d]
    storage_upload(MUMBAI_AGENT_STATE, json.dumps(st).encode(), "application/json", upsert=True)


def _mum_dm(token, user_id, text):
    ch = _slack_call(token, "conversations.open", {"users": user_id})["channel"]["id"]
    return _slack_call(token, "chat.postMessage", {"channel": ch, "text": text, "unfurl_links": False})["ts"]


def mumbai_agent_tick(now=None):
    now = now or datetime.now(IST)
    today, hm = now.date().isoformat(), now.strftime("%H:%M")
    if not (MUMBAI_AGENT_FROM <= today <= MUMBAI_AGENT_UNTIL) or hm < MUMBAI_AGENT_SEND_AT:
        return
    tok = _require("SLACK_BOT_TOKEN")
    people = json.loads(_require("MUMBAI_AGENT_PEOPLE"))   # {"owner": "U..", "Sandeep": "U..", "Prashant": "U.."}
    owner = people["owner"]
    channel = _require("MUMBAI_DRAFT_CHANNEL")
    st = _mum_agent_state()
    day = st.setdefault(today, {})
    sent = day.setdefault("reportees", {})

    data = qr = None
    if len(sent) < len(MUMBAI_REPORTEES) or "draft" not in day:
        data, qr = compute_mumbai(), compute_mumbai_qr()

    if len(sent) < len(MUMBAI_REPORTEES):
        calls, psl = cs_list("mumbai_calls"), _mum_psl_map()
        for name in MUMBAI_REPORTEES:
            if name not in sent:
                text, summary = _mum_reportee_message(name, data, calls, qr, psl, now)
                sent[name] = _mum_dm(tok, people[name], text)
                _mum_agent_save(st)
                # Proof for the owner, who cannot see the bot's DMs to others.
                _slack_call(tok, "chat.postMessage", {"channel": channel, "text":
                            f":outbox_tray: {datetime.now(IST):%H:%M} follow-up list sent to {name}: {summary}."})

    if "draft" not in day:
        text = _mum_nishit_draft(data, qr, now, day.get("nishit_note"))
        head = (f"<@{owner}> Draft of today's update for Nishit. It goes to Nishit at "
                f"{MUMBAI_NISHIT_AT} once you approve it.\n{_MUM_EDIT_HELP}\n\n———\n")
        ts = _slack_call(tok, "chat.postMessage", {"channel": channel, "text": head + text})["ts"]
        day["draft"] = {"ts": ts, "text": text, "seen": ts, "approved": False}
        _mum_agent_save(st)

    dr = day["draft"]
    if dr.get("sent") or dr.get("closed"):
        return
    say = lambda msg: _slack_call(tok, "chat.postMessage", {"channel": channel, "thread_ts": dr["ts"], "text": msg})
    # Replies count in the draft's thread or straight in the channel (the channel holds only
    # these drafts, and on a phone a reply easily lands outside the thread).
    replies = _slack_get(tok, "conversations.replies", {"channel": channel, "ts": dr["ts"], "limit": 200})
    posts = _slack_get(tok, "conversations.history", {"channel": channel, "oldest": dr["ts"], "limit": 200})
    msgs = {m["ts"]: m for m in (replies.get("messages") or []) + [
        m for m in posts.get("messages") or [] if not m.get("thread_ts") and not m.get("subtype")]}
    for m in sorted(msgs.values(), key=lambda m: float(m["ts"])):
        if m.get("user") != owner or float(m["ts"]) <= float(dr["seen"]):
            continue
        dr["seen"] = m["ts"]
        # Slack escapes &, < and > in message text.
        reply = (m.get("text") or "").strip().replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&")
        if reply.lower().startswith("final:"):
            dr.update(text=reply[6:].strip(), approved=True, told=False)
        elif reply.lower().strip(" .!") in _MUM_APPROVE:
            dr.update(approved=True, told=False)
        else:
            new, problems = _mum_apply_edits(dr["text"], reply)
            dr.update(text=new, approved=False)
            note = ("\n\n:warning: Not applied:\n" + "\n".join("• " + p for p in problems)) if problems else ""
            say(f"Revised draft:\n\n{new}{note}\n\nReply *send* to approve, or send more edits.")
        _mum_agent_save(st)

    if dr["approved"] and hm >= MUMBAI_NISHIT_AT:
        # Posted as the owner (user token) into the owner's own DM with Nishit.
        _slack_call(_require("SLACK_USER_TOKEN"), "chat.postMessage",
                    {"channel": _require("MUMBAI_NISHIT_DM"), "text": dr["text"], "unfurl_links": False})
        dr["sent"] = now.isoformat(timespec="minutes")
        say(f":white_check_mark: Sent to Nishit at {hm}.")
    elif dr["approved"] and not dr.get("told"):
        dr["told"] = True
        say(f"Approved. It goes to Nishit at {MUMBAI_NISHIT_AT}.")
    elif not dr["approved"] and hm >= MUMBAI_DRAFT_CUTOFF:
        dr["closed"] = True
        say(f"Not sent today: no approval by {MUMBAI_DRAFT_CUTOFF}.")
    elif not dr["approved"] and hm >= MUMBAI_NISHIT_AT and not dr.get("nudged"):
        dr["nudged"] = True
        say(f"<@{owner}> It is {MUMBAI_NISHIT_AT} and this is not approved yet, so it has not gone to Nishit.")
    _mum_agent_save(st)


def _mum_agent_alert(e):
    """At most one alert every 2 hours, to the owner and to Sandeep (the fallback)."""
    if time.time() - _mum_agent_alerted["at"] < 2 * 3600:
        return
    _mum_agent_alerted["at"] = time.time()
    text = (f":red_circle: *Mumbai daily-update agent failed* at {datetime.now(IST):%d %b %H:%M} IST\n"
            f"*{type(e).__name__}:* {str(e)[:300]}\n"
            f"If this morning's follow-up list did not arrive, work from the <{MUMBAI_PAGE_URL}|/mumbai> queue. "
            f"The agent tries again every 5 minutes.")
    people = json.loads(os.environ.get("MUMBAI_AGENT_PEOPLE") or "{}")
    for who in ("owner", "Sandeep"):
        try:
            if people.get(who):
                _mum_dm(_require("SLACK_BOT_TOKEN"), people[who], text)
        except Exception as e2:
            print(f"mumbai agent: alert to {who} not delivered:", type(e2).__name__, e2)


def _mum_agent_loop():
    """Every 5 minutes, 09:00-21:00 IST."""
    while True:
        time.sleep(300 - time.time() % 300 + 5)
        if not 9 <= datetime.now(IST).hour < 21:
            continue
        try:
            mumbai_agent_tick()
        except Exception as e:
            traceback.print_exc()
            _mum_agent_alert(e)


def refresh(force=False):
    with _lock:
        if (not force and _cache["payload"]
                and time.time() - _cache["at"] < CACHE_TTL_S):
            return _cache["payload"]

        prev = _cache["payload"] or {}
        payload = {"meta": {"asof": datetime.now(IST).isoformat(timespec="seconds"),
                            "golive": GOLIVE, "pre": [L1_START, PRE_END],
                            "post_start": POST_START, "cache_ttl_min": CACHE_TTL_S // 60,
                            "errors": []}}
        try:
            payload["l0"] = compute_l0()
            payload["meta"]["errors"].extend(payload["l0"].pop("l0_errors", []))
        except Exception as e:
            traceback.print_exc()
            payload["meta"]["errors"].append(f"L0: {type(e).__name__}: {e}")
            payload["l0"] = prev.get("l0")

        # enrolled = full set (August / current); enrolled_july = Launch cohort only.
        # July-program cards (install-ratio, ignition/activation, payout gate) run on
        # the Launch set so the New KK (Aug) cohort doesn't dilute July figures; the
        # NSM install strip's live/current numbers use the full set (August installs
        # by New KK count), with its July toggle held to Launch.
        enrolled = (payload["l0"] or {}).get("enrolled_partner_ids") or []
        enrolled_july = (payload["l0"] or {}).get("enrolled_july_ids") or enrolled

        # FPV un-enrolments: out of the programme, so out of the CURRENT base (gate,
        # NSM, payout). July is left as-disbursed — those CSPs were paid under the
        # rules that applied then and that settlement is not reopened here.
        try:
            payload["removed"] = compute_removed()
        except Exception as e:
            traceback.print_exc()
            payload["meta"]["errors"].append(f"removed: {type(e).__name__}: {e}")
            payload["removed"] = prev.get("removed") or {"live": False, "rows": [], "ids": []}
        _rm = set(payload["removed"].get("ids") or [])
        if _rm:
            payload["removed"]["enrolled_before"] = len(enrolled)
            enrolled = [p for p in enrolled if p not in _rm]
            payload["removed"]["enrolled_after"] = len(enrolled)
            payload["removed"]["matched"] = payload["removed"]["enrolled_before"] - len(enrolled)
        # July and August settlements are NOT in this payload — they are closed
        # one-off uploads served from /settlement, so a 30-minute rebuild never
        # touches them and a page load never carries them. See SETTLEMENTS.

        # These sections share no state and spend nearly all their time waiting on
        # Metabase, so fan them out instead of running one after another (~12s ->
        # ~4s). cohort is chained behind feedback because it needs feedback's
        # `latest`. Each keeps its own fallback to the previous payload, so one
        # failing section still can't blank the rest of the dashboard.
        def _guard(label, fn, prev_key):
            try:
                return fn()
            except Exception as e:
                traceback.print_exc()
                payload["meta"]["errors"].append(f"{label}: {type(e).__name__}: {e}")
                return prev.get(prev_key)

        def _feedback_then_cohort():
            out = {}
            try:
                fb = compute_feedback(enrolled)
                latest = fb.pop("latest", {})
                out["feedback"] = fb
            except Exception as e:
                traceback.print_exc()
                payload["meta"]["errors"].append(f"feedback: {type(e).__name__}: {e}")
                out["feedback"], latest = prev.get("feedback"), {}
            try:
                # Always computed — the moved/ignition/demand + install-behaviour
                # analysis is task-activity based and needs no belief data. Only the
                # by-belief split degrades to 'no_response' when the belief-check
                # source (mbg_screen_log) is empty; don't blank the card for it.
                coh = compute_cohort(enrolled_july, latest or {})   # July program -> Launch cohort
                out["ignition"] = coh.pop("_ignition", None)
                out["gate"] = coh.pop("_gate", None)
                out["cohort"] = coh
            except Exception as e:
                traceback.print_exc()
                payload["meta"]["errors"].append(f"cohort: {type(e).__name__}: {e}")
                out["cohort"] = prev.get("cohort")
                out["ignition"] = prev.get("ignition")
                out["gate"] = prev.get("gate")
            return out

        with ThreadPoolExecutor(max_workers=6) as ex:
            f_fc   = ex.submit(_feedback_then_cohort)
            f_nsm  = ex.submit(_guard, "NSM", lambda: compute_nsm(enrolled, enrolled_july), "nsm")
            # No cohort argument by design — the board this reproduces has no CSP
            # segment, so this reads all users.
            f_ban  = ex.submit(_guard, "banner", compute_banner, "banner")
            # Observation layer — day-on-day OP/SLA trend per Sehat cohort on the
            # ENROLLED set; also carries the enrollment summary feeding the P0 tile.
            f_seh  = ex.submit(_guard, "sehat_quality", compute_sehat_quality, "sehat_quality")
            f_l1   = ex.submit(_guard, "L1", lambda: compute_l1(enrolled_july), "l1")
            f_fail = ex.submit(_guard, "failures", compute_failures, "failures")

        payload.update(f_fc.result())
        payload["nsm"] = f_nsm.result()
        payload["banner"] = f_ban.result()
        payload["sehat_quality"] = f_seh.result()
        payload["l1"] = f_l1.result()          # install-ratio is the July program -> Launch
        payload["failures"] = f_fail.result()

        if payload.get("l0") is not None:
            payload["l0"].pop("enrolled_partner_ids", None)
            payload["l0"].pop("enrolled_july_ids", None)
        _cache["payload"] = payload
        _cache["at"] = time.time()
        heavy = {k: payload[k] for k in HEAVY_KEYS if k in payload}
        _cache["light"] = _pack({k: v for k, v in payload.items() if k not in HEAVY_KEYS})
        _cache["heavy"] = _pack(heavy)
        return payload


def _stale():
    return not _cache["payload"] or time.time() - _cache["at"] >= CACHE_TTL_S


def _kick():
    """Rebuild off the request path. A rebuild is ~10s and holds _lock the whole time;
    letting a visitor trigger it inline is what made the dashboard hang for whoever
    happened to arrive first after the TTL lapsed."""
    if _building.is_set():
        return
    _building.set()

    def run():
        try:
            refresh(force=True)
        except Exception:
            traceback.print_exc()
        finally:
            _building.clear()

    threading.Thread(target=run, daemon=True).start()


def serve(which):
    """Last-good bytes, straight away. Only a cold start can block."""
    if _cache["payload"] is None:
        refresh()
    elif _stale():
        _kick()
    return _cache.get(which) or _pack({})


def _warmer():
    """Re-warm before the TTL lapses so no request ever meets a stale cache —
    except overnight (WARM_QUIET_HOURS), when serve() rebuilds on demand instead."""
    while True:
        time.sleep(60)
        try:
            hr = datetime.now(IST).hour
            if hr >= WARM_QUIET_HOURS[0] or hr < WARM_QUIET_HOURS[1]:
                continue
            if _cache["payload"] and time.time() - _cache["at"] >= CACHE_TTL_S - 120:
                refresh(force=True)
        except Exception:
            traceback.print_exc()


# ----------------------------------------------------------------------------
# HTTP
# ----------------------------------------------------------------------------
class Handler(BaseHTTPRequestHandler):
    # HTTP/1.1 + a real Content-Length lets the browser reuse the connection and
    # know when the body ends, instead of waiting for a close.
    protocol_version = "HTTP/1.1"

    def _send(self, code, body, ctype, extra=None, gz=None, cache="no-store"):
        # The /data payload gzips ~15x and index.html ~5x. Transport, not query time,
        # is what makes this dashboard feel slow. `gz` lets a caller hand over a body
        # that was compressed once at build time instead of on every request.
        wants_gzip = "gzip" in (self.headers.get("Accept-Encoding") or "").lower()
        enc = None
        if gz is not None and wants_gzip:
            body, enc = gz, "gzip"
        elif len(body) > 1400 and wants_gzip:
            try:
                body, enc = gzip.compress(body, 6), "gzip"
            except Exception:
                enc = None
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", cache)
        if enc:
            self.send_header("Content-Encoding", enc)
            self.send_header("Vary", "Accept-Encoding")
        self.send_header("Content-Length", str(len(body)))
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass                      # client navigated away mid-response

    def _email(self):
        """Signed-in email; None when unauthenticated; '' when gate is off (local dev)."""
        if not GATE_PASSWORD:
            return ""
        cookie = SimpleCookie(self.headers.get("Cookie", ""))
        tok = cookie.get("cs_auth")
        return token_email(tok.value) if tok else None

    def _authed(self):
        return self._email() is not None

    def _json_body(self):
        n = int(self.headers.get("Content-Length", 0) or 0)
        return json.loads(self.rfile.read(n) or b"{}")

    def do_GET(self):
        path = self.path.split("?")[0]
        try:
            nxt = path if path in ("/mumbai", "/mumbai/zones", "/mumbai/focus", "/mumbai/installs", "/mumbai/qr", "/tasklist") else "/"
            if path == "/login":
                return self._send(200, _login_html("", nxt).encode(), "text/html; charset=utf-8")
            if not self._authed():
                if (path.startswith("/api") or path.startswith("/tasklist/")
                        or path in ("/data", "/data/heavy", "/refresh", "/settlement", "/mumbai.json", "/mumbai/qr.json")):
                    return self._send(401, b'{"error":"auth required"}', "application/json")
                return self._send(200, _login_html("", nxt).encode(), "text/html; charset=utf-8")
            if path in ("/", "/mumbai", "/mumbai/zones", "/mumbai/focus", "/mumbai/installs", "/mumbai/qr"):
                # /mumbai is the standalone Mumbai-restart page (and /mumbai/focus its
                # focus-zones page): same file, the script reads location.pathname and
                # hides everything but that initiative.
                html = open(os.path.join(BASE_DIR, "index.html"), "rb").read()
                self._send(200, html, "text/html; charset=utf-8")
            elif path == "/tasklist":
                html = open(os.path.join(BASE_DIR, "tasklist.html"), "rb").read()
                self._send(200, html, "text/html; charset=utf-8")
            elif path == "/tasklist/ratecard.pdf":
                self._send(200, ratecard_pdf(), "application/pdf",
                           extra={"Content-Disposition": 'inline; filename="wiom-csp-rate-card.pdf"'},
                           cache="private, max-age=3600")
            elif path == "/tasklist/csps.json":
                self._send(200, json.dumps({"csps": tasklist_csps()}).encode(), "application/json")
            elif path == "/tasklist/tasks.json":
                qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
                try:
                    out = tasklist_tasks(qs.get("csp", [""])[0], force=qs.get("force", ["0"])[0] == "1")
                except ValueError as e:
                    return self._send(400, json.dumps({"error": str(e)}).encode(), "application/json")
                self._send(200, json.dumps(out).encode(), "application/json")
            elif path == "/data":
                raw, gz = serve("light")
                self._send(200, raw, "application/json", gz=gz)
            elif path == "/data/heavy":
                raw, gz = serve("heavy")
                self._send(200, raw, "application/json", gz=gz)
            elif path == "/settlement":
                qs = urllib.parse.urlparse(self.path).query
                month = urllib.parse.parse_qs(qs).get("m", ["july"])[0]
                packed = SETTLEMENTS.get(month)
                if not packed:
                    return self._send(404, b'{"error":"unknown month"}', "application/json")
                raw, gz = packed
                # Closed settlement: the bytes cannot change without a redeploy.
                self._send(200, raw, "application/json", gz=gz,
                           cache="private, max-age=86400")
            elif path == "/mumbai.json":
                qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
                raw, gz = serve_mumbai(force=qs.get("force", ["0"])[0] == "1")
                self._send(200, raw, "application/json", gz=gz)
            elif path == "/mumbai/qr.json":
                qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
                raw, gz = serve_mumbai_qr(force=qs.get("force", ["0"])[0] == "1")
                self._send(200, raw, "application/json", gz=gz)
            elif path == "/refresh":
                refresh(force=True)
                raw, gz = _cache["light"]
                self._send(200, raw, "application/json", gz=gz)
            elif path.startswith("/files/"):
                data, ctype = storage_download(path[len("/files/"):])
                self._send(200, data, ctype)
            elif path == "/api/me":
                self._send(200, json.dumps({"email": self._email() or None}).encode(), "application/json")
            elif path == "/api/activity":
                self._send(200, json.dumps(cs_activity()).encode(), "application/json")
            elif path.startswith("/api/"):
                kind = path.split("/")[2]
                if kind not in CS_KINDS:
                    return self._send(404, b'{"error":"unknown kind"}', "application/json")
                self._send(200, json.dumps(cs_list(kind)).encode(), "application/json")
            else:
                self._send(404, b"not found", "text/plain")
        except Exception as e:
            traceback.print_exc()
            self._send(500, json.dumps({"error": str(e)}).encode(), "application/json")

    def do_POST(self):
        path = self.path.split("?")[0]
        try:
            if path == "/login":
                n = int(self.headers.get("Content-Length", 0) or 0)
                form = urllib.parse.parse_qs(self.rfile.read(n).decode())
                email = (form.get("email") or [""])[0].strip().lower()
                pw = (form.get("password") or [""])[0]
                nxt = (form.get("next") or ["/"])[0]
                nxt = nxt if nxt in ("/", "/mumbai", "/mumbai/zones", "/mumbai/focus", "/mumbai/installs", "/mumbai/qr", "/tasklist") else "/"     # never an open redirect
                if not EMAIL_RE.match(email):
                    err = '<div class="err">Use your @wiom.in email.</div>'
                elif GATE_PASSWORD and hmac.compare_digest(pw, GATE_PASSWORD):
                    return self._send(302, b"", "text/plain",
                                      {"Location": nxt,
                                       "Set-Cookie": f"cs_auth={make_token(email)}; Path=/; Max-Age={SESSION_DAYS*86400}; HttpOnly; SameSite=Lax"})
                else:
                    err = '<div class="err">Wrong password.</div>'
                return self._send(200, _login_html(err, nxt).encode(), "text/html; charset=utf-8")
            if not self._authed():
                return self._send(401, b'{"error":"auth required"}', "application/json")
            if path == "/api/upload":
                out = handle_upload(self._json_body(), self._email() or None)
                return self._send(200, json.dumps(out).encode(), "application/json")
            parts = path.split("/")
            if len(parts) >= 3 and parts[1] == "api" and parts[2] in CS_KINDS:
                kind = parts[2]
                body = self._json_body()
                if self._email():          # signed-in email is the authoritative editor
                    body["_editor"] = self._email()
                    if kind == "mumbai_calls":     # caller identity comes from the login, never the form
                        body["called_by"] = self._email()
                if len(parts) == 3:
                    out = cs_create(kind, body)
                else:
                    out = cs_update(kind, parts[3], body)
                return self._send(200, json.dumps(out).encode(), "application/json")
            self._send(404, b"not found", "text/plain")
        except Exception as e:
            traceback.print_exc()
            self._send(500, json.dumps({"error": str(e)}).encode(), "application/json")

    def do_DELETE(self):
        path = self.path.split("?")[0]
        try:
            if not self._authed():
                return self._send(401, b'{"error":"auth required"}', "application/json")
            parts = path.split("/")
            if len(parts) == 4 and parts[1] == "api" and parts[2] in CS_KINDS:
                out = cs_delete(parts[2], parts[3], self._email() or None)
                return self._send(200, json.dumps(out).encode(), "application/json")
            self._send(404, b"not found", "text/plain")
        except Exception as e:
            traceback.print_exc()
            self._send(500, json.dumps({"error": str(e)}).encode(), "application/json")

    def log_message(self, fmt, *args):
        print(f"[{datetime.now(IST):%H:%M:%S}] {fmt % args}")


def _init_settlements():
    """Pull the private settlements and pack every one for serving. Runs on import so
    the bytes are ready before the first request."""
    global AUGUST, SEHAT_PAYOUT
    AUGUST = _load_settlement(AUGUST_OBJECT, "august_payout.json")
    SEHAT_PAYOUT = _load_settlement(SEHAT_OBJECT, "sehat_payout.json")
    SETTLEMENTS["july"] = _pack(PAYOUT)
    SETTLEMENTS["august"] = _pack(AUGUST)
    SETTLEMENTS["sehat"] = _pack(SEHAT_PAYOUT)
    n = lambda d: len((d or {}).get("rows") or [])
    print("settlements ready — july: %s rows, august: %s rows, sehat: %s rows"
          % (n(PAYOUT), n(AUGUST), n(SEHAT_PAYOUT)))


_init_settlements()


if __name__ == "__main__":
    print(f"MG dashboard on http://localhost:{PORT}  (refresh every {CACHE_TTL_S // 60} min; GET /refresh to force)")
    threading.Thread(target=refresh, daemon=True).start()
    threading.Thread(target=_warmer, daemon=True).start()
    if os.environ.get("MUMBAI_SLACK_NOTIFY") == "1":
        threading.Thread(target=_mum_notifier, daemon=True).start()
    if os.environ.get("MUMBAI_AGENT") == "1":
        threading.Thread(target=_mum_agent_loop, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
