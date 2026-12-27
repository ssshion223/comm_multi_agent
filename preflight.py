"""Read-only connectivity check. Never starts a simulation or changes a route."""
from config import configuration as cfg
from http_utility import SimClient
from requests.exceptions import HTTPError, RequestException


def check():
    if not cfg.sim_token:
        raise SystemExit("SIM_TOKEN missing. Supply the authorized OpenAPI token.")
    client = SimClient(timeout=6)
    try:
        for path in ("/topology", "/links", "/services"):
            try:
                reply = client.get_json(path)
            except HTTPError as error:
                code = error.response.status_code
                raise SystemExit(f"GET {path} HTTP {code}. Check SIM_TOKEN, SIM_AGENT_ID and URL.") from None
            except (RequestException, ValueError) as error:
                raise SystemExit(f"GET {path} failed: {type(error).__name__}. Check SIM_BASE_URL and container networking.") from None
            code = reply.get("code")
            if code != 0:
                hint = "Simulation not active" if code == 2001 else "Check simulator status and API configuration"
                raise SystemExit(f"GET {path} code={code}. {hint}.")
            if path == "/services":
                ids = [s["serviceId"] for s in reply["data"]["services"] if s["serviceId"].startswith("TSV")]
                print("GET /services OK; test services:", len(ids), flush=True)
                if not ids:
                    raise SystemExit("No test services yet.")
            else:
                print("GET", path, "OK", flush=True)
    finally:
        client.close()


if __name__ == "__main__":
    check()
