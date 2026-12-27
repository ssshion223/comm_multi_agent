"""Single-host launcher for a running simulator. No token stored in source."""
import os
import sys
from getpass import getpass

if __name__ == "__main__":
    os.environ.setdefault("SIM_BASE_URL", "http://127.0.0.1:10100/api/open/v1")
    if not os.getenv("SIM_TOKEN") and sys.stdin.isatty():
        os.environ["SIM_TOKEN"] = getpass("Simulator OpenAPI SIM_TOKEN: ").strip()
    from run_local import main
    main(local_only=False)
