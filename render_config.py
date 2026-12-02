#!/usr/bin/env python3
# Copyright 2025 Canonical Ltd.
# See LICENSE file for licensing details.

"""Utility script for generating charmcraft build files."""

import argparse
import importlib
import os
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import cast

import yaml
from kafkacl import BaseConfigFormatter


@dataclass
class Settings:
    """Object for storing settings passed via command line args."""

    output_path: Path
    impl: str = "mysql"
    substrate: str = "vm"
    series: str = "jammy"


SERIES_PLATFORMS = {
    "jammy": "ubuntu@22.04:amd64",
    "noble": "ubuntu@24.04:amd64",
}


IMPLEMENTATIONS = {
    "mysql": "MySQLConfigFormatter",
    "opensearch": "OpensearchConfigFormatter",
    "postgresql": "PostgresConfigFormatter",
    "s3": "S3ConfigFormatter",
    "mirrormaker": "MirrormakerConfigFormatter",
    "mongodb": "MongoDBConfigFormatter",
}


def parse_args() -> Settings:
    """Parse CLI args."""
    parser = argparse.ArgumentParser(
        description="Render config.yaml from `src/integration.py` args."
    )

    parser.add_argument(
        "output",
        type=Path,
        help="path to the rendered config.yaml",
    )

    parser.add_argument(
        "--impl",
        help="path to the module which implements BaseIntegrator & BaseConfigFormatter, defaults to integration.",
        type=str,
        default="mysql",
    )

    parser.add_argument(
        "--substrate",
        help="target substrate, either vm or k8s, defaults to vm.",
        type=str,
        choices=["vm", "k8s"],
        default="vm",
    )

    parser.add_argument(
        "--series",
        help="target Ubuntu series, either jammy or noble, defaults to jammy.",
        type=str,
        choices=list(SERIES_PLATFORMS),
        default="jammy",
    )

    args, _ = parser.parse_known_args()

    return Settings(
        output_path=args.output, impl=args.impl, substrate=args.substrate, series=args.series
    )


def render_platforms(output_path: Path, series: str) -> None:
    """Restricts the `platforms` of the charmcraft.yaml in `output_path` to the given series."""
    charmcraft_file = output_path / "charmcraft.yaml"
    content = charmcraft_file.read_text()
    pattern = re.compile(r"^platforms:\n(?:[ \t]+.*\n)+", re.MULTILINE)

    if not pattern.search(content):
        sys.exit(f"Failed: no platforms block found in {charmcraft_file}")

    content = pattern.sub(f"platforms:\n  {SERIES_PLATFORMS[series]}:\n", content, count=1)
    charmcraft_file.write_text(content)


def render_config(output_path: Path, module: ModuleType, klass: str) -> str | None:
    """Renders a charmcraft `config.yaml` file based on the implementation of `BaseConfigFormatter` provided in `module`."""
    formatter = cast(BaseConfigFormatter, getattr(module, klass))

    if not os.path.exists(output_path):
        os.mkdir(output_path)

    yaml.safe_dump(formatter.to_config_yaml(), open(output_path / "config.yaml", "w"))


if __name__ == "__main__":
    settings = parse_args()

    if settings.impl not in IMPLEMENTATIONS:
        sys.exit(f"Failed: unrecognized implementation {settings.impl}")

    os.system(f"cp examples/{settings.impl}.py {settings.output_path}/src/integration.py")
    module = importlib.import_module(f"examples.{settings.impl}", package=None)

    render_config(
        output_path=settings.output_path,
        module=module,
        klass=IMPLEMENTATIONS[settings.impl],
    )

    # On K8s, the charm's venv is copied into the workload container, so the charm base
    # must match the base-image series (Python version).
    if settings.substrate == "k8s":
        render_platforms(output_path=settings.output_path, series=settings.series)
