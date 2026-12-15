import json
import os
import re
import sqlite3
from datetime import datetime, timezone, timedelta
from pathlib import Path

import requests
from flask import Flask, jsonify, render_template, request, abort

app = Flask(__name__)
BASE_URL = os.environ.get("CATCHMAIL_API_BASE", "https://api.catchmail.io/api/v1").rstrip("/")
API_KEY = os.environ.get("CATCHMAIL_API_KEY", "").strip()
REQUEST_TIMEOUT = float(os.environ.get("UPSTREAM_TIMEOUT", "12"))
DATA_DIR = Path(os.environ.get("DATA_DIR", "/var/data" if os.environ.get("RENDER") else "./data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "workmail.sqlite3"

# Catchmail's observed limit is 1 upstream request per 20 seconds.
# Keep a safety margin and share the throttle across inbox + message requests.
UPSTREAM_MIN_INTERVAL = max(22, int(os.environ.get("UPSTREAM_MIN_INTERVAL", "22")))
CACHE_TTL = max(25, int(os.environ.get("INBOX_CACHE_TTL", "25")))

def db():
    conn = sqlite3.connect(DB_PATH, timeout=15)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    with db() as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS saved_messages (
            email TEXT NOT NULL, message_id TEXT NOT NULL, payload TEXT NOT NULL,
            saved_at TEXT NOT NULL, PRIMARY KEY (email, message_id))""")
        conn.execute("""CREATE TABLE IF NOT EXISTS inbox_cache (
            email TEXT PRIMARY KEY, payload TEXT NOT NULL, updated_at TEXT NOT NULL)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS upstream_throttle (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            last_request_at REAL NOT NULL DEFAULT 0,
            blocked_until REAL NOT NULL DEFAULT 0)""")
        conn.execute("INSERT OR IGNORE INTO upstream_throttle (id, last_request_at, blocked_until) VALUES (1, 0, 0)")

def valid_email(value):
    return bool(re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", (value or "").strip()))

def message_has_body(message):
    """Return True only when a message contains usable body content."""
    if not isinstance(message, dict):
        return False
    body = message.get("body")
    if isinstance(body, str) and body.strip():
        return True
    if isinstance(body, dict) and any(
        isinstance(body.get(k), str) and body.get(k).strip()
        for k in ("html", "text", "content", "plain", "plain_text")
    ):
        return True
    return any(
        isinstance(message.get(k), str) and message.get(k).strip()
        for k in ("html", "text", "content", "htmlBody", "bodyHtml", "bodyText", "body_html", "body_text")
    )

def _find_message_object(payload):
    """Unwrap common API envelopes without discarding the original fields."""
    if not isinstance(payload, dict):
        return {}
    current = payload
    for key in ("message", "data", "result", "item"):
        nested = current.get(key)
        if isinstance(nested, dict):
            # Prefer the nested object when it looks like the actual message.
            if any(k in nested for k in ("id", "message_id", "body", "html", "text", "subject")):
                current = nested
                break
    return current

def _find_body(payload, depth=0):
    """Find HTML/text body in common nested Catchmail response shapes."""
    if depth > 5 or not isinstance(payload, dict):
        return None
    body = payload.get("body")
    if isinstance(body, str) and body.strip():
        return {"text": body}
    if isinstance(body, dict):
        html = next((body.get(k) for k in ("html", "htmlBody", "bodyHtml") if isinstance(body.get(k), str) and body.get(k).strip()), None)
        txt = next((body.get(k) for k in ("text", "plain", "plain_text", "bodyText") if isinstance(body.get(k), str) and body.get(k).strip()), None)
        if html or txt:
            result = {}
            if html: result["html"] = html
            if txt: result["text"] = txt
            return result
        found = _find_body(body, depth + 1)
        if found: return found
    for key in ("html", "htmlBody", "bodyHtml", "body_html"):
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return {"html": value}
    for key in ("text", "bodyText", "body_text", "plain", "plain_text", "content"):
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return {"text": value}
    for key in ("message", "data", "result", "item", "payload", "content"):
        nested = payload.get(key)
        if isinstance(nested, dict):
            found = _find_body(nested, depth + 1)
            if found: return found
    return None

def save_message(email, message):
    """Save full messages without allowing a metadata-only poll to overwrite them."""
    if not valid_email(email) or not isinstance(message, dict):
        return
    normalized = dict(message)
    body = _find_body(message)
    if body and not message_has_body(normalized):
        normalized["body"] = body
    mid = str(normalized.get("id") or normalized.get("message_id") or "")
    if not mid:
        mid = str(abs(hash(json.dumps(normalized, sort_keys=True, default=str))))
    encoded = json.dumps(normalized, ensure_ascii=False)
    with db() as conn:
        row = conn.execute(
            "SELECT payload FROM saved_messages WHERE email=? AND message_id=?",
            (email.lower(), mid)
        ).fetchone()
        if row:
            try:
                old = json.loads(row["payload"])
            except (TypeError, json.JSONDecodeError):
                old = {}
            # Keep the existing full body if the new poll only contains headers.
            if message_has_body(old) and not message_has_body(normalized):
                return
            # If the API wraps the body deeper, preserve it in a canonical body field.
            if body and not message_has_body(normalized):
                normalized["body"] = body
                encoded = json.dumps(normalized, ensure_ascii=False)
        conn.execute(
            "INSERT OR REPLACE INTO saved_messages VALUES (?, ?, ?, ?)",
            (email.lower(), mid, encoded, datetime.now(timezone.utc).isoformat())
        )

def cached_inbox(email):
    with db() as conn:
        row = conn.execute("SELECT payload, updated_at FROM inbox_cache WHERE email=?", (email.lower(),)).fetchone()
    if not row:
        return [], None
    try:
        return json.loads(row["payload"]), datetime.fromisoformat(row["updated_at"])
    except (TypeError, json.JSONDecodeError, ValueError):
        return [], None

def headers():
    h = {"User-Agent": "WorkMail.bond/1.0"}
    if API_KEY:
        h["X-API-Key"] = API_KEY
    return h

def reserve_upstream_slot():
    """Atomically reserve one Catchmail request slot across all app workers."""
    now = datetime.now(timezone.utc).timestamp()
    with db() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT last_request_at, blocked_until FROM upstream_throttle WHERE id=1"
        ).fetchone()
        last_request_at = float(row["last_request_at"] or 0) if row else 0
        blocked_until = float(row["blocked_until"] or 0) if row else 0
        next_allowed = max(last_request_at + UPSTREAM_MIN_INTERVAL, blocked_until)
        wait = max(0, next_allowed - now)
        if wait > 0:
            conn.rollback()
            return int(wait + 0.999)
        conn.execute(
            "UPDATE upstream_throttle SET last_request_at=?, blocked_until=0 WHERE id=1",
            (now,)
        )
        conn.commit()
    return 0

def mark_upstream_rate_limited(response=None):
    """Remember a provider 429 so every worker respects its cooldown."""
    retry_after = UPSTREAM_MIN_INTERVAL
    if response is not None:
        raw = response.headers.get("Retry-After")
        if raw:
            try:
                retry_after = max(retry_after, int(float(raw)))
            except (TypeError, ValueError):
                pass
        try:
            detail = response.json().get("detail", "")
            match = re.search(r"(\d+)\s*second", str(detail), re.I)
            if match:
                retry_after = max(retry_after, int(match.group(1)))
        except (ValueError, AttributeError):
            pass
    until = datetime.now(timezone.utc).timestamp() + retry_after
    with db() as conn:
        conn.execute("UPDATE upstream_throttle SET blocked_until=? WHERE id=1", (until,))
    return retry_after

def cleanup_old_messages():
    """Delete messages older than 20 days."""
    cutoff = (datetime.now(timezone.utc) - timedelta(days=20)).isoformat()
    with db() as conn:
        conn.execute("DELETE FROM saved_messages WHERE saved_at < ?", (cutoff,))
        conn.execute("DELETE FROM inbox_cache WHERE updated_at < ?", (cutoff,))

def get_saved_messages(email, limit=200):
    with db() as conn:
        rows = conn.execute(
            "SELECT payload FROM saved_messages WHERE email=? ORDER BY saved_at DESC LIMIT ?",
            (email.lower(), limit)
        ).fetchall()
    messages = []
    for row in rows:
        try:
            messages.append(json.loads(row["payload"]))
        except:
            pass
    return messages

init_db()
cleanup_old_messages()

# ── Blog posts (20 SEO-focused articles for workmail.bond) ──
BLOG_POSTS = [
    {"slug": "what-is-temp-mail", "title": "What Is Temporary Email and Why You Need It in 2026", "excerpt": "Learn how disposable email addresses protect your real inbox from spam, trackers, and unwanted sign-ups.", "content": """<p>Temporary email (also called disposable email or temp mail) gives you a throwaway address that receives messages for a short time and then disappears. Services like <strong>workmail.bond</strong> let you create an address in seconds without registration.</p><p>Use it when signing up for free trials, downloading resources, testing forms, or receiving one-time verification codes. Your primary inbox stays clean.</p><p>At workmail.bond you get instant addresses on a custom domain, automatic refresh, and zero tracking.</p>"""},
    {"slug": "how-to-use-workmail-bond", "title": "How to Use WorkMail.bond – Instant Temporary Email Guide", "excerpt": "Step-by-step: generate an address, receive emails, and keep your privacy with workmail.bond.", "content": """<p>Visit workmail.bond, click Generate, and copy the address. Paste it anywhere you need a temporary inbox. New messages appear automatically every few seconds.</p><p>No account, no password, no personal data required. Perfect for quick OTPs, newsletters you don’t want long-term, and developer testing.</p>"""},
    {"slug": "temp-mail-vs-real-email", "title": "Temp Mail vs Real Email: When to Use Each", "excerpt": "Know the difference so you protect your primary address while still receiving important messages.", "content": """<p>Real email is for banking, work, and long-term accounts. Temporary email is for everything else that might generate spam or data collection.</p><p>workmail.bond is ideal for the second category — fast, private, and disposable.</p>"""},
    {"slug": "best-temp-mail-2026", "title": "Best Temporary Email Services in 2026 (Including workmail.bond)", "excerpt": "A practical comparison of disposable email providers and why workmail.bond stands out.", "content": """<p>Many temp-mail sites are slow, ad-heavy, or rate-limited. workmail.bond focuses on speed, clean design, and reliable custom-domain delivery via Catchmail infrastructure.</p><p>You get multi-inbox support, automatic 5-second polling (with API key), and persistent local storage.</p>"""},
    {"slug": "protect-inbox-spam", "title": "How Temporary Email Protects You from Spam and Trackers", "excerpt": "Stop giving your real address to every website. Use a disposable inbox instead.", "content": """<p>Every time you sign up with your real email you risk spam, phishing, and data brokers. A temp address on workmail.bond isolates that risk completely.</p>"""},
    {"slug": "otp-verification-temp-mail", "title": "Receive OTP and Verification Codes Instantly with Temp Mail", "excerpt": "Perfect for 2FA codes, account confirmations, and one-time links without exposing your main email.", "content": """<p>workmail.bond refreshes quickly so verification codes appear within seconds. Ideal for developers testing signup flows or users who want extra privacy.</p>"""},
    {"slug": "custom-domain-temp-mail", "title": "Why Custom Domain Temporary Email Matters", "excerpt": "Using your own domain (like workmail.bond) looks more professional and avoids public temp-mail blacklists.", "content": """<p>Public domains like mailinator or 10minutemail are often blocked. A custom domain routed through a trusted MX gives higher deliverability while remaining fully disposable.</p>"""},
    {"slug": "privacy-temp-email", "title": "Privacy Benefits of Using Disposable Email Addresses", "excerpt": "Reduce your digital footprint and avoid long-term data collection.", "content": """<p>No signup means no personal information stored. Messages expire. Your real identity stays private when you use workmail.bond.</p>"""},
    {"slug": "developers-temp-mail", "title": "Temporary Email for Developers and QA Testing", "excerpt": "Automate signup tests, email flows, and multi-account scenarios without polluting real inboxes.", "content": """<p>The workmail.bond API-friendly backend (Catchmail) lets you create many addresses and poll them programmatically. Perfect for CI/CD and form testing.</p>"""},
    {"slug": "free-temp-mail-no-signup", "title": "Free Temp Mail with No Signup – How workmail.bond Works", "excerpt": "Zero registration, zero tracking, instant access.", "content": """<p>Open the site, get an address, start receiving. That’s it. workmail.bond keeps the experience frictionless.</p>"""},
    {"slug": "temp-mail-for-trials", "title": "Use Temporary Email for Free Trials and Downloads", "excerpt": "Grab software, courses, or newsletters without committing your real address.", "content": """<p>Many sites require email for downloads. Use workmail.bond so the trial ends cleanly and spam never reaches you.</p>"""},
    {"slug": "multi-inbox-temp-mail", "title": "Managing Multiple Temporary Inboxes at Once", "excerpt": "workmail.bond’s multi mode lets you watch several addresses simultaneously.", "content": """<p>Useful for testing different signup paths or keeping separate contexts. Each row refreshes independently.</p>"""},
    {"slug": "email-privacy-tips", "title": "5 Email Privacy Tips Using Temporary Addresses", "excerpt": "Simple habits that dramatically reduce spam and tracking.", "content": """<p>1. Never use your main email for random sign-ups. 2. Use workmail.bond for one-off needs. 3. Delete messages after reading. 4. Rotate addresses. 5. Check the domain’s reputation.</p>"""},
    {"slug": "disposable-email-explained", "title": "Disposable Email Explained in Plain English", "excerpt": "What it is, how it works, and why it’s safe for everyday use.", "content": """<p>A disposable email is simply a short-lived mailbox. workmail.bond creates one instantly on the workmail.bond domain and shows incoming mail in real time.</p>"""},
    {"slug": "avoid-spam-signups", "title": "How to Avoid Spam After Signing Up for Services", "excerpt": "The easiest method is never giving your real email in the first place.", "content": """<p>Generate a fresh address on workmail.bond for every new site. When the trial or download is done, forget the address.</p>"""},
    {"slug": "temp-mail-security", "title": "Is Temporary Email Secure? What You Need to Know", "excerpt": "Public inboxes have trade-offs — use them wisely.", "content": """<p>Anyone who knows the address can read the mail. Never use temp mail for banking, passwords, or sensitive data. For everything else, workmail.bond is excellent.</p>"""},
    {"slug": "workmail-bond-features", "title": "Key Features of workmail.bond Temporary Email", "excerpt": "Clean UI, fast refresh, founder-built, SEO-friendly, and developer-friendly.", "content": """<p>Modern design, Founder page, Blog for ranking, automatic polling, multi-inbox, and SQLite persistence so messages survive restarts.</p>"""},
    {"slug": "temp-mail-vs-alias", "title": "Temporary Email vs Email Aliases – Which Is Better?", "excerpt": "Aliases still point to your real inbox; temp mail does not.", "content": """<p>Aliases (plus addressing or services like SimpleLogin) forward to you. Temp mail never touches your primary inbox. Choose based on whether you want the mail later.</p>"""},
    {"slug": "create-temp-email-seconds", "title": "Create a Temporary Email Address in Seconds", "excerpt": "No forms, no captchas, no waiting — just workmail.bond.", "content": """<p>Click, copy, paste. Messages appear automatically. That’s the promise of a well-built temp-mail service.</p>"""},
    {"slug": "future-of-temp-mail", "title": "The Future of Temporary Email Services", "excerpt": "Custom domains, faster APIs, and better privacy will dominate.", "content": """<p>workmail.bond is built for that future: own domain, clean interface, and focus on practical tools by founder Trader Pasang.</p>"""},
]

@app.get("/")
def home():
    return render_template("index.html")

@app.get("/founder")
def founder():
    return render_template("founder.html")

@app.get("/blog")
def blog():
    return render_template("blog.html", posts=BLOG_POSTS)

@app.get("/blog/<slug>")
def blog_post(slug):
    post = next((p for p in BLOG_POSTS if p["slug"] == slug), None)
    if not post:
        abort(404)
    return render_template("post.html", post=post, posts=BLOG_POSTS)

@app.get("/about")
def about():
    return render_template("about.html")

@app.get("/disclaimer")
def disclaimer():
    return render_template("disclaimer.html")

@app.get("/privacy")
def privacy():
    return render_template("privacy.html")

@app.get("/health")
def health():
    return jsonify({"status": "ok", "domain": "workmail.bond", "api_key": bool(API_KEY), "cache_ttl": CACHE_TTL})

@app.get("/robots.txt")
def robots():
    return """User-agent: *
Allow: /
Sitemap: https://workmail.bond/sitemap.xml
""", 200, {"Content-Type": "text/plain"}

@app.get("/sitemap.xml")
def sitemap():
    urls = [
        "/", "/founder", "/blog", "/about", "/disclaimer", "/privacy"
    ] + [f"/blog/{p['slug']}" for p in BLOG_POSTS]
    xml = '<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
    for u in urls:
        xml += f"  <url><loc>https://workmail.bond{u}</loc><changefreq>weekly</changefreq><priority>0.8</priority></url>\n"
    xml += "</urlset>"
    return xml, 200, {"Content-Type": "application/xml"}

@app.get("/favicon.ico")
@app.get("/favicon.svg")
def favicon():
    svg = '''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32"><rect width="32" height="32" rx="8" fill="#0f172a"/><path d="M8 10h16v12H8z" fill="#22d3ee"/><path d="M8 10l8 6 8-6" fill="none" stroke="#a78bfa" stroke-width="2"/></svg>'''
    return svg, 200, {"Content-Type": "image/svg+xml", "Cache-Control": "public, max-age=86400"}

@app.get("/debug/inbox")
def debug_inbox():
    """Rate-limit-aware diagnostic endpoint."""
    address = (request.args.get("address") or "").strip().lower()
    if not valid_email(address):
        return jsonify({"error": "valid address required"}), 400
    wait = reserve_upstream_slot()
    if wait:
        return jsonify({"error": "Catchmail cooldown active", "retry_after": wait}), 429, {"Retry-After": str(wait)}
    try:
        r = requests.get(
            f"{BASE_URL}/mailbox",
            params={"address": address},
            headers=headers(),
            timeout=REQUEST_TIMEOUT
        )
        if r.status_code == 429:
            wait = mark_upstream_rate_limited(r)
            return jsonify({"error": "Catchmail rate limit reached", "retry_after": wait}), 429, {"Retry-After": str(wait)}
        r.raise_for_status()
        return jsonify({
            "status_code": r.status_code,
            "body": r.json() if r.headers.get("content-type", "").startswith("application/json") else r.text[:2000]
        })
    except (requests.RequestException, ValueError) as e:
        app.logger.warning("Catchmail debug request failed: %s", e)
        return jsonify({"error": "Catchmail request failed"}), 502


@app.get("/inbox")
def get_inbox():
    try:
        address = (request.args.get("address") or "").strip().lower()
        if not valid_email(address):
            return jsonify({"error": "A valid email address is required", "messages": []}), 400

        cleanup_old_messages()
        cached, updated = cached_inbox(address)
        now = datetime.now(timezone.utc)
        live_messages = cached if isinstance(cached, list) else []

        cache_is_stale = (
            not updated or
            (now - updated) >= timedelta(seconds=CACHE_TTL)
        )
        if cache_is_stale:
            wait = reserve_upstream_slot()
            if not wait:
                try:
                    response = requests.get(
                        f"{BASE_URL}/mailbox",
                        params={"address": address},
                        headers=headers(),
                        timeout=REQUEST_TIMEOUT
                    )
                    if response.status_code == 429:
                        mark_upstream_rate_limited(response)
                    else:
                        response.raise_for_status()
                        payload = response.json()
                        live_messages = []
                        if isinstance(payload, dict):
                            live_messages = payload.get("messages", [])
                            if not isinstance(live_messages, list):
                                live_messages = []
                            if not live_messages:
                                for envelope in ("data", "result", "mailbox"):
                                    nested = payload.get(envelope)
                                    if isinstance(nested, dict) and isinstance(nested.get("messages"), list):
                                        live_messages = nested["messages"]
                                        break
                        if not isinstance(live_messages, list):
                            live_messages = []
                        with db() as conn:
                            conn.execute(
                                "INSERT OR REPLACE INTO inbox_cache VALUES (?, ?, ?)",
                                (address, json.dumps(live_messages, ensure_ascii=False), now.isoformat())
                            )
                        for msg in live_messages:
                            if isinstance(msg, dict):
                                save_message(address, msg)
                except (requests.RequestException, ValueError) as exc:
                    app.logger.warning("Catchmail inbox request failed: %s", exc)
            # If the global slot is occupied, serve the last cached inbox.
            # Never fire a second upstream request just to refresh this response.

        saved = get_saved_messages(address)
        seen = {str(m.get("id")) for m in live_messages if isinstance(m, dict) and m.get("id")}
        for item in saved:
            if isinstance(item, dict):
                sid = str(item.get("id") or "")
                if sid and sid not in seen:
                    live_messages.append(item)
                    seen.add(sid)

        live_messages.sort(
            key=lambda m: str(m.get("date") or "") if isinstance(m, dict) else "",
            reverse=True
        )
        return jsonify(live_messages)
    except Exception:
        app.logger.exception("Inbox endpoint crashed")
        return jsonify([]), 200


@app.get("/message/<msg_id>")
def get_message(msg_id):
    mailbox = (request.args.get("mailbox") or "").strip().lower()
    if not valid_email(mailbox) or not re.fullmatch(r"[A-Za-z0-9._:-]{1,200}", msg_id):
        return jsonify({"error": "Invalid mailbox or message ID"}), 400

    saved = None
    with db() as conn:
        row = conn.execute(
            "SELECT payload FROM saved_messages WHERE email=? AND message_id=?",
            (mailbox, msg_id)
        ).fetchone()
    if row:
        try:
            saved = json.loads(row["payload"])
        except (TypeError, json.JSONDecodeError):
            saved = None

    # A previously fetched full body is served locally without consuming API quota.
    if isinstance(saved, dict) and message_has_body(saved):
        return jsonify(saved)

    wait = reserve_upstream_slot()
    if wait:
        return jsonify({
            "error": "Catchmail cooldown active",
            "retry_after": wait,
            "message": "Please wait before requesting this email again."
        }), 429, {"Retry-After": str(wait)}

    try:
        response = requests.get(
            f"{BASE_URL}/message/{msg_id}",
            params={"mailbox": mailbox},
            headers=headers(),
            timeout=REQUEST_TIMEOUT
        )
        if response.status_code == 429:
            wait = mark_upstream_rate_limited(response)
            # If an older complete body exists, prefer it over an upstream 429.
            if isinstance(saved, dict) and message_has_body(saved):
                return jsonify(saved)
            return jsonify({
                "error": "Catchmail rate limit reached",
                "retry_after": wait,
                "message": "Catchmail allows only one request every 20 seconds."
            }), 429, {"Retry-After": str(wait)}

        response.raise_for_status()
        payload = response.json()

        if isinstance(payload, dict):
            actual = dict(_find_message_object(payload))
            body = _find_body(payload)
            if body and not message_has_body(actual):
                actual["body"] = body
            actual.setdefault("id", msg_id)
            actual.setdefault("mailbox", mailbox)

            if message_has_body(actual):
                save_message(mailbox, actual)
            else:
                # Save metadata only as fallback, preserving any older full body.
                save_message(mailbox, actual)
                actual["body_pending"] = True
            return jsonify(actual)

        return jsonify({"error": "Unexpected Catchmail response", "id": msg_id}), 502

    except (requests.RequestException, ValueError) as exc:
        app.logger.warning("Catchmail full-message request failed for %s: %s", msg_id, exc)
        if isinstance(saved, dict):
            return jsonify(saved)
        return jsonify({"error": "Message unavailable", "id": msg_id}), 502


@app.post("/save")
def save():
    data = request.get_json(silent=True) or {}
    email = (data.get("email") or "").strip().lower()
    msg = data.get("message")
    if not valid_email(email) or not isinstance(msg, dict):
        return jsonify({"status": "error", "error": "Valid email and message required"}), 400
    save_message(email, msg)
    return jsonify({"status": "saved"})

@app.get("/saved")
def saved():
    email = (request.args.get("address") or "").strip().lower()
    if not valid_email(email):
        return jsonify({"error": "A valid email address is required"}), 400
    with db() as conn:
        rows = conn.execute("SELECT payload FROM saved_messages WHERE email=? ORDER BY saved_at DESC LIMIT 500",
            (email,)).fetchall()
    return jsonify([json.loads(row["payload"]) for row in rows])

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "5000")), debug=False)
