"""Open the dedicated Gemini profile for one manual headed login."""
import argparse
import sys

from .base import AdvisorUnavailableError
from .webui_playwright import GeminiTransport


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=float, default=300, help="manual login window in seconds")
    args = parser.parse_args(argv)
    print("Please complete sign-in in the dedicated Chrome window. No credentials are read by cocoDB.",
          flush=True)
    try:
        status = GeminiTransport().login(timeout=args.timeout)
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
