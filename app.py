import json
import os
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import requests
from flask import Flask, jsonify, render_template, request

app = Flask(__name__)
BASE_URL = os.environ.get("CATCHMAIL_API_BASE", "https://api.catchmail.io/api/v1").rstrip("/")
REQUEST_TIMEOUT = float(os.environ.get("UPSTREAM_TIMEOUT", "12"))
DATA_DIR = Path(os.environ.get("DATA_DIR", "/var/data" if os.environ.get("RENDER") else "./data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "thunxtemp.sqlite3"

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

def valid_email(value):
    return bool(re.fullmatch(r"[^\\s@]+@[^\\s@]+\\.[^\\s@]+", (value or "").strip()))

def save_message(email, message):
    if not valid_email(email) or not isinstance(message, dict):
        return
    mid = str(message.get("id") or message.get("message_id") or "")
    if not mid:
        mid = str(abs(hash(json.dumps(message, sort_keys=True, default=str))))
    with db() as conn:
        conn.execute("INSERT OR REPLACE INTO saved_messages VALUES (?, ?, ?, ?)",
            (email.lower(), mid, json.dumps(message, ensure_ascii=False),
             datetime.now(timezone.utc).isoformat()))

def cached_inbox(email):
    with db() as conn:
        row = conn.execute("SELECT payload FROM inbox_cache WHERE email=?", (email.lower(),)).fetchone()
    try:
        return json.loads(row["payload"]) if row else []
    except (TypeError, json.JSONDecodeError):
        return []

init_db()

@app.get("/")
def home():
    return render_template("index.html")

@app.get("/health")
def health():
    return jsonify({"status": "ok", "storage": "sqlite"})

@app.get("/inbox")
def get_inbox():
    address = (request.args.get("address") or "").strip().lower()
    if not valid_email(address):
        return jsonify({"error": "A valid email address is required", "messages": []}), 400
    try:
        response = requests.get(f"{BASE_URL}/mailbox", params={"address": address}, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        payload = response.json()
        messages = payload.get("messages", []) if isinstance(payload, dict) else []
        if not isinstance(messages, list):
            messages = []
        with db() as conn:
            conn.execute("INSERT OR REPLACE INTO inbox_cache VALUES (?, ?, ?)",
                (address, json.dumps(messages, ensure_ascii=False), datetime.now(timezone.utc).isoformat()))
        for msg in messages:
            if isinstance(msg, dict):
                save_message(address, msg)
        return jsonify(messages)
    except (requests.RequestException, ValueError) as exc:
        app.logger.warning("Catchmail inbox request failed: %s", exc)
        return jsonify(cached_inbox(address))

@app.get("/message/<msg_id>")
def get_message(msg_id):
    mailbox = (request.args.get("mailbox") or "").strip().lower()
    if not valid_email(mailbox) or not re.fullmatch(r"[A-Za-z0-9._:-]{1,200}", msg_id):
        return jsonify({"error": "Invalid mailbox or message ID"}), 400
    try:
        response = requests.get(f"{BASE_URL}/message/{msg_id}",
            params={"mailbox": mailbox}, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        msg = response.json()
        if isinstance(msg, dict):
            save_message(mailbox, msg)
        return jsonify(msg)
    except (requests.RequestException, ValueError) as exc:
        app.logger.warning("Catchmail message request failed: %s", exc)
        with db() as conn:
            row = conn.execute("SELECT payload FROM saved_messages WHERE email=? AND message_id=?",
                (mailbox, msg_id)).fetchone()
        if row:
            return jsonify(json.loads(row["payload"]))
        return jsonify({"error": "Message unavailable; no saved copy exists"}), 502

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
