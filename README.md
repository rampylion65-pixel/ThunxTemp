# workmail.bond — Temporary Email Service

Modern, redesigned temp-mail frontend + backend for the domain **workmail.bond**.

## What’s fixed / new
- Default domain is now **workmail.bond**.
- Automatic refresh every **5 seconds** (frontend).
- Smarter backend caching that respects Catchmail’s anonymous rate limit (≈18 s) or uses 5 s when an API key is present.
- Support for `CATCHMAIL_API_KEY` environment variable (sent as `X-API-Key`).
- Completely new clean dark design.
- Founder page with Trader Pasang bio.
- Blog with **20 SEO posts** targeting temporary email / workmail.bond.
- About, Disclaimer, and Privacy pages.
- Multi-inbox mode (basic).

## Important: Receiving emails
1. Point the MX record of **workmail.bond** to `smtp.catchmail.io` (priority 10).
2. For reliable 5-second polling, obtain a Catchmail API key and set the environment variable `CATCHMAIL_API_KEY` on Render.
3. Without a key the service still works but caches longer to avoid 429 rate limits.

## Deploy on Render
Same as before: connect the repo, use the included `render.yaml` (Starter plan + 1 GB disk).

Add the env var `CATCHMAIL_API_KEY` in the Render dashboard if you have one.

## Local run
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export CATCHMAIL_API_KEY=your_key_here   # optional
python app.py
```

## Pages
- `/` — Main inbox
- `/founder` — Founder page
- `/blog` — 20 posts
- `/about`
- `/disclaimer`
- `/privacy`
- `/health`

Built by Trader Pasang.
