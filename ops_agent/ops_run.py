from .a2a import create_ops_server
from .body import OpsAgent

def main():
    ops_agent = OpsAgent()
    server = create_ops_server(ops_agent=ops_agent)
    server.run()


if __name__ == "__main__":
    main()