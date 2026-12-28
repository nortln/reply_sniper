"""
One-time X OAuth 2.0 PKCE helper to get fresh X_ACCESS_TOKEN and X_REFRESH_TOKEN.
Usage:
    python auth_x.py
"""
import base64
import hashlib
import os
import urllib.parse
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer

import httpx

REDIRECT_URI = "http://127.0.0.1:8765/callback"
SCOPES = "tweet.read tweet.write users.read offline.access"


def main():
    cid = input("X_CLIENT_ID: ").strip()
    csec = input("X_CLIENT_SECRET: ").strip()

    verifier = base64.urlsafe_b64encode(os.urandom(32)).rstrip(b"=").decode()
    challenge = (
        base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
        .rstrip(b"=")
        .decode()
    )

    params = {
        "response_type": "code",
        "client_id": cid,
        "redirect_uri": REDIRECT_URI,
        "scope": SCOPES,
        "state": "predwit",
        "code_challenge": challenge,
        "code_challenge_method": "S256",
    }
    url = "https://x.com/i/oauth2/authorize?" + urllib.parse.urlencode(params)
    print("\n1. Close any old X authorize tabs.")
    print("2. Opening browser (click Authorize immediately):\n", url, "\n")
    webbrowser.open(url)

    code_holder = {}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if not self.path.startswith("/callback"):
                self.send_response(404)
                self.end_headers()
                return
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            code_holder["code"] = q.get("code", [None])[0]
            code_holder["error"] = q.get("error", [None])[0]
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            self.wfile.write(b"<h3>Done! Return to your terminal.</h3>")

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 8765), Handler)
    while "code" not in code_holder:
        server.handle_request()

    code = code_holder.get("code")
    if not code:
        print("X returned error:", code_holder.get("error"))
        return

    print(f"Captured code ({len(code)} chars). Exchanging for tokens...\n")

    # Confidential client (Web App / Automated App or Bot)
    basic = base64.b64encode(f"{cid}:{csec}".encode()).decode()
    resp = httpx.post(
        "https://api.x.com/2/oauth2/token",
        headers={
            "Authorization": f"Basic {basic}",
            "Content-Type": "application/x-www-form-urlencoded",
        },
        data={
            "code": code,
            "grant_type": "authorization_code",
            "client_id": cid,
            "redirect_uri": REDIRECT_URI,
            "code_verifier": verifier,
        },
        timeout=20.0,
    )
    print("STATUS:", resp.status_code)
    print(resp.json())

    if resp.status_code == 200:
        data = resp.json()
        print("\n=== COPY THESE TO RENDER ENVIRONMENT ===")
        print(f"X_CLIENT_ID={cid}")
        print(f"X_CLIENT_SECRET={csec}")
        print(f"X_ACCESS_TOKEN={data.get('access_token')}")
        print(f"X_REFRESH_TOKEN={data.get('refresh_token')}")


if __name__ == "__main__":
    main()
