from .a2a import create_resctl_server
from .body import ResctlAgent


def main():
    server = create_resctl_server(resctl_agent=ResctlAgent())
    server.run()


if __name__ == "__main__":
    main()
