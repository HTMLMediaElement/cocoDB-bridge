"""Open an isolated VNC desktop for one manual Gemini login."""
import argparse
import getpass
import socket
import sys

from .base import AdvisorUnavailableError
from .webui_playwright import GeminiTransport


def announce(display):
    endpoint = display.socket
    print(f"Private VNC socket: {endpoint}", flush=True)
    print(f"Same host: vncviewer {endpoint}")
    print("Remote viewer (use your usual SSH host if different):")
    print(f"  ssh -N -L 127.0.0.1:15905:{endpoint} {getpass.getuser()}@{socket.gethostname()}")
    print("  vncviewer 127.0.0.1::15905", flush=True)
    print("Complete Google sign-in in this virtual desktop; it closes after login or timeout.",
          flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=float, default=300, help="manual login window in seconds")
    args = parser.parse_args(argv)
    print("Starting a private virtual VNC desktop (no physical X11 window). cocoDB will not read credentials.",
          flush=True)
    try:
        status = GeminiTransport().login(timeout=args.timeout, on_display=announce)
    except KeyboardInterrupt:
        print("auth_required")
        return 130
    except AdvisorUnavailableError as exc:
        print(exc.code)
        print(str(exc), file=sys.stderr)
        return 2 if exc.code == "auth_required" else 1
    except ValueError as exc:
        parser.error(str(exc))
    print(status)
    return 0 if status == "logged_in" else 2


if __name__ == "__main__":
    raise SystemExit(main())
