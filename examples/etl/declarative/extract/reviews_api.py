#!/usr/bin/env python3
"""A stand-in for a reviews API: what shop_daily's HTTP extract pages through.

    REVIEWS_API_TOKEN=dev-token python3 reviews_api.py 8765

GET /v1/reviews?day=YYYY-MM-DD[&cursor=N] answers the reviews created that
day (UTC), two a page, as {"data": [...],
"next_cursor": "N" | null}, and wants `Authorization: Bearer $REVIEWS_API_TOKEN`.
Its data has what a real feed has: a nested author, a rating out of range, a
rating sent as a string, and a review the API repeats across two pages.
Standard library only, so it runs where Python does.
"""
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

REVIEWS = [
    {"id": "r1", "order_id": 1001, "rating": 5, "text": "Arrived early.", "created_at": "2026-11-17T12:00:00Z", "author": {"email": "Ada@Example.com"}},
    {"id": "r2", "order_id": 1002, "rating": "4", "text": "Fine, \"as described\".", "created_at": "2026-11-17T13:30:00Z", "author": {"email": "bob@example.com"}},
    {"id": "r3", "order_id": 1002, "rating": 9, "text": "Spam", "created_at": "2026-11-17T14:00:00Z", "author": {"email": "bot@spam.example"}},
    {"id": "r2", "order_id": 1002, "rating": "4", "text": "Fine, \"as described\".", "created_at": "2026-11-17T13:30:00Z", "author": {"email": "bob@example.com"}},
    {"id": "r4", "order_id": 1004, "rating": 3, "text": "Still waiting.", "created_at": "2026-11-17T22:00:00Z", "author": {"email": "carol@example.com"}},
    {"id": "r5", "order_id": 1005, "rating": 4, "text": "Next day.", "created_at": "2026-11-18T08:00:00Z", "author": {"email": "dan@example.com"}},
]
PAGE = 2


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlparse(self.path)
        if url.path != "/v1/reviews":
            return self.reply(404, {"error": "not found"})
        if self.headers.get("Authorization") != f"Bearer {os.environ.get('REVIEWS_API_TOKEN', '')}":
            return self.reply(401, {"error": "unauthorized"})
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        day = q.get("day", "")
        window = [r for r in REVIEWS if r["created_at"][:10] == day]
        at = int(q.get("cursor", "0"))
        page = window[at:at + PAGE]
        more = at + PAGE < len(window)
        self.reply(200, {"data": page, "next_cursor": str(at + PAGE) if more else None})

    def reply(self, status, body):
        data = json.dumps(body, indent=2).encode()
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8765
    host = sys.argv[2] if len(sys.argv) > 2 else "0.0.0.0"
    ThreadingHTTPServer((host, port), Handler).serve_forever()
