#!/usr/bin/env -S uv run --script
# /// script
# dependencies = []
# ///
"""Script to start a MariaDB Docker container."""

import argparse
import logging
import subprocess
import sys
import time

_DEFAULT_MARIADB_IMAGE = "mariadb:latest"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


def main() -> int:
    """Main."""
    parser = argparse.ArgumentParser(description="Start MariaDB Docker container.")
    parser.add_argument(
        "--name",
        type=str,
        default="mariadb-spider-dev",
        help="The name of the started MariaDB Docker container (default: %(default)s)",
    )
    parser.add_argument(
        "--image",
        type=str,
        default=_DEFAULT_MARIADB_IMAGE,
        help="The MariaDB image to start the container from (default: %(default)s)",
    )
    parser.add_argument(
        "--publish-ip",
        type=str,
        default="127.0.0.1",
        help="The host IP to expose MariaDB on (default: %(default)s)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=3306,
        help="The port to expose MariaDB on, or 0 to let Docker choose one (default: %(default)d)",
    )
    parser.add_argument(
        "--username",
        type=str,
        default="spider-user",
        help="The username of the started MariaDB (default: %(default)s)",
    )
    parser.add_argument(
        "--password",
        type=str,
        default="spider-password",
        help="The password of the started MariaDB (default: %(default)s)",
    )
    parser.add_argument(
        "--database",
        type=str,
        default="spider-db",
        help="The database name of the started MariaDB (default: %(default)s)",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=120,
        help="The timeout in seconds to wait for the container to be ready (default: %(default)s)",
    )
    args = parser.parse_args()

    # Silence Ruff S607: the absolute path of the Docker binary may vary depending on the
    # installation method.
    docker_executable = "docker"

    result = subprocess.run(
        [docker_executable, "inspect", "-f", "{{.State.Running}}", args.name],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode == 0 and result.stdout.rstrip("\n") == "true":
        logger.info("Container %s already exists.", args.name)
        return 1

    logger.info("Starting MariaDB container %s on %s:%d.", args.name, args.publish_ip, args.port)
    logger.info("Pulling MariaDB image %s.", args.image)
    result = subprocess.run(
        [docker_executable, "pull", args.image],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        logger.error("Failed to pull MariaDB image:\n%s", result.stderr)
        return result.returncode
    logger.info("Successfully pulled MariaDB image %s.", args.image)

    mariadb_start_cmd = [
        docker_executable,
        "run",
        "--rm",
        "-d",
        "--name",
        args.name,
        "-e",
        f"MARIADB_USER={args.username}",
        "-e",
        f"MARIADB_PASSWORD={args.password}",
        "-e",
        f"MARIADB_DATABASE={args.database}",
        "-e",
        f"MARIADB_ROOT_PASSWORD={args.password}",
        "-p",
        f"{args.publish_ip}:{args.port}:3306",
        args.image,
    ]

    result = subprocess.run(
        mariadb_start_cmd,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        logger.error("Failed to start MariaDB container:\n%s", result.stderr)
        return result.returncode
    logger.info("MariaDB container started successfully with ID: %s.", result.stdout.strip())

    start = time.time()
    while True:
        result = subprocess.run(
            [
                docker_executable,
                "exec",
                args.name,
                "healthcheck.sh",
                "--connect",
                "--innodb_initialized",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode == 0:
            logger.info("MariaDB container '%s' is ready for connections.", args.name)
            return 0
        if time.time() - start > args.timeout:
            break

        time.sleep(5)

    # Cleanup on failure
    logger.error("Timeout reached. MariaDB container '%s' is not ready.", args.name)
    logger.info("Stopping MariaDB container '%s'.", args.name)
    mariadb_stop_cmd = [
        docker_executable,
        "stop",
        args.name,
    ]
    # Ignore any failures in the stop command
    _ = subprocess.run(
        mariadb_stop_cmd,
        capture_output=True,
        text=True,
        check=False,
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
