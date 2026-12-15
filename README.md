# ThunxTemp Ultra — Render deployment

## What is included
- Original Single and Multi modes, five inbox rows, random addresses, copy, refresh and message viewing.
- Full-address auto-detection in Single and Multi mode. Paste `molinacastillosantiagoandres@yourmain.club`; the username and domain are separated automatically. Previously unseen domains are added to the selector for that browser session.
- Production Gunicorn server; no ngrok or Cloudflare tunnel startup.
- SQLite persistence for inbox snapshots and message copies. On Render, the database is stored on the persistent disk at `/var/data`.
- `/health` deployment health check and `/saved?address=EMAIL` endpoint for locally retained messages.

## Deploy
1. Put this folder in a GitHub repository.
2. In Render, select **New + → Blueprint** and connect the repository.
3. Render reads `render.yaml` and provisions a Starter web service with a 1 GB persistent disk.
4. Wait for deployment, then test `/health` on your Render URL.
5. To use a custom domain, add it in the service's **Settings → Custom Domains** and configure the DNS records Render provides.

## Important
- Persistent disks require a paid Render service. Review current Render pricing before deploying.
- Catchmail still supplies the live inbox API; this project cannot guarantee that a domain is active or that a message is delivered.
- Locally cached mail survives app restarts/deploys while the Render disk remains attached. Keep separate backups for anything important.
- The uploaded original source contained an ngrok auth token. It has been excluded from this package; revoke/rotate it in your ngrok account.
- Do not use temporary inboxes for sensitive accounts or confidential mail.

## Run locally
`python -m venv .venv`, activate it, `pip install -r requirements.txt`, then `python app.py`. Local SQLite data is stored in `./data`.
