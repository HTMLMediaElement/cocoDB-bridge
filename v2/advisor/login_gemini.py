"""Open an isolated VNC desktop for one manual Gemini login."""
import argparse
from contextlib import ExitStack
import getpass
import socket
import sys

from .base import AdvisorUnavailableError
from .webui_playwright import GeminiTransport
from .vnc_viewer import open_viewer


def announce(display):
    endpoint = display.socket
    print(f"Private VNC socket: {endpoint}", flush=True)
    print(f"Manual same-host connection (if you have a viewer): vncviewer {endpoint}")
    print("Remote viewer (use your usual SSH host if different):")
    print(f"  ssh -N -L 127.0.0.1:15905:{endpoint} {getpass.getuser()}@{socket.gethostname()}")
    print("  vncviewer 127.0.0.1::15905", flush=True)
    print("Complete Google sign-in in this virtual desktop; it closes after login, refusal or timeout.",
          flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=float, default=300, help="manual login window in seconds")
    parser.add_argument("--no-viewer", action="store_true", help="print the private socket without opening a local viewer")
    args = parser.parse_args(argv)
    print("Starting Chrome in a private virtual VNC desktop. cocoDB will not read credentials.", flush=True)
    try:
        with ExitStack() as viewers:
            def ready(display):
                announce(display)
                if args.no_viewer:
                    return
                try:
                    viewers.enter_context(open_viewer(display))
                    print("VNC Viewer window opened; Chrome remains on the virtual display.", flush=True)
                except AdvisorUnavailableError as exc:
                    # The virtual browser stays available to the user through
                    # the printed private socket/SSH forwarding instructions.
                    print(f"Could not auto-open the VNC viewer: {exc}", file=sys.stderr, flush=True)

            status = GeminiTransport().login(timeout=args.timeout, on_display=ready)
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
