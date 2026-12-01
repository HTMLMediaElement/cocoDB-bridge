"""Opt-in browser proxy transport test, using only a local synthetic HTTP proxy."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import tempfile
from threading import Thread
import unittest

from v2.advisor.profile import DedicatedProfile, open_browser

HOST = "cocodb-proxy-fixture.invalid"


class ProxyFixtureSmoke(unittest.TestCase):
    def test_browser_http_and_https_connect_use_the_configured_local_proxy(self):
        from playwright.sync_api import Error

        observed = []

        class Proxy(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                if self.path == "http://" + HOST + "/":
                    observed.append("HTTP")
                    body = b"<!doctype html><title>Local proxy fixture</title><h1>Proxy reached</h1>"
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                else:
                    self.send_error(403)

            def do_CONNECT(self):
                if self.path == HOST + ":443":
                    observed.append("CONNECT")
                # This synthetic proxy never forwards beyond localhost.
                self.send_error(502)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Proxy)
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            proxy = f"http://127.0.0.1:{server.server_address[1]}"
            with tempfile.TemporaryDirectory(prefix="cocodb-proxy-fixture-") as tmp:
                with open_browser(DedicatedProfile(Path(tmp) / "profile"), headless=False, create=True,
                                  executable_path=os.getenv("COCODB_TEST_CHROMIUM"),
                                  proxy_server=proxy) as browser:
                    page = browser.new_page()
                    self.assertEqual(page.goto("http://" + HOST + "/", timeout=6000).status, 200)
                    self.assertEqual(page.title(), "Local proxy fixture")
                    with self.assertRaises(Error):
                        page.goto("https://" + HOST + "/", timeout=6000)
            self.assertIn("HTTP", observed)
            self.assertIn("CONNECT", observed)
            print("Local proxy HTTP and HTTPS CONNECT reached; no external forwarding")
        finally:
            server.shutdown()
            server.server_close()
            worker.join(timeout=3)
            self.assertFalse(worker.is_alive())


if __name__ == "__main__":
    unittest.main()
