"""Single-host launcher for a running simulator."""
import os

if __name__ == "__main__":
    os.environ.setdefault("SIM_BASE_URL", "http://127.0.0.1:10100/api/open/v1")
    from run_local import main
    main(local_only=False)
