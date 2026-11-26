import logging
import sys

from .consumer import consume
from .producer import produce
from .setup import init_database, init_topics
from .verify import verify


def main():
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    commands = {
        "producer": produce,
        "consumer": consume,
        "init-db": init_database,
        "init-topics": init_topics,
        "verify": verify,
    }
    if len(sys.argv) < 2 or sys.argv[1] not in commands:
        print("Available commands:", ", ".join(commands), file=sys.stderr)
        return 2
    return commands[sys.argv[1]](*sys.argv[2:])


if __name__ == "__main__":
    raise SystemExit(main())
