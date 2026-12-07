"""Register the reachable address of the deployed GeWe receiver.

Works against GeWe SaaS (api.geweapi.com) or a self-hosted instance —
the API base comes from the /run/gewe/base_url secret (SaaS fallback).

Usage: python register_callback.py <receiver_base_url> [probe_base_url]

  receiver_base_url : URL as seen FROM the GeWe server, e.g.
                      http://172.19.0.1:9919 (reverse tunnel) for self-hosted,
                      or https://bot.example.com for SaaS.
                      This should match /run/gewe/public_base_url so that
                      media URLs served by the receiver are reachable.
  probe_base_url    : optional URL as seen from HERE to verify reachability,
                      e.g. http://127.0.0.1:9919 when the receiver is local
                      and receiver_base_url only resolves on the GeWe side.
"""
import json
import sys
import urllib.request
from urllib.parse import urlsplit

from inbox import secret

SAAS_API = "https://api.geweapi.com/gewe/v2/api"


def api_base():
    try:
        return secret("base_url").rstrip("/")
    except OSError:
        return SAAS_API


def probe(callback):
    req = urllib.request.Request(callback, data=b'{"testMsg":"reachability probe"}',
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=8) as response:
        if response.read(16) != b"success":
            raise RuntimeError("Receiver did not acknowledge the probe")


def register(receiver_url, probe_url=None):
    url = urlsplit(receiver_url)
    if url.scheme not in ("http", "https") or not url.hostname or url.username or url.password or url.query or url.fragment:
        raise ValueError("Expected an HTTP(S) receiver URL")
    callback = receiver_url.rstrip("/") + "/callback/" + secret("callback_key")
    probe_callback = (probe_url.rstrip("/") + "/callback/" + secret("callback_key")) if probe_url else callback
    probe(probe_callback)
    headers = {"Content-Type": "application/json"}
    token = secret("token")
    params = {"appId": secret("app_id"), "callbackUrl": callback}
    if api_base() == SAAS_API:
        params["token"] = token
    payload = json.dumps(params).encode()
    registration = urllib.request.Request(api_base() + "/login/setCallback",
                                          data=payload, headers={**headers, "X-GEWE-TOKEN": token})
    with urllib.request.urlopen(registration, timeout=15) as response:
        result = json.load(response)
    if result.get("ret") != 200:
        raise RuntimeError(f"GeWe registration failed with ret={result.get('ret')}: {result.get('msg')}")
    print("Receiver reachable and callback accepted by GeWe")


if __name__ == "__main__":
    register(*sys.argv[1:3])
