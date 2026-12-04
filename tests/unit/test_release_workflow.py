"""Release matrix exclusions keep k8s builds on their matching charm base."""

from itertools import product
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
SERIES_PLATFORM = {
    "jammy": "ubuntu@22.04:amd64",
    "noble": "ubuntu@24.04:amd64",
}


def _platform(name: str) -> dict[str, str]:
    return {
        "name": name,
        "runner": "ubuntu-latest",
        "name_in_artifact": name.replace(":", "-"),
    }


def test_release_matrix_excludes_only_invalid_k8s_platforms() -> None:
    charmcraft = yaml.safe_load((ROOT / "charmcraft.yaml").read_text())
    assert set(charmcraft["platforms"]) == set(SERIES_PLATFORM.values())

    workflow = yaml.safe_load((ROOT / ".github/workflows/release.yaml").read_text())
    matrix = workflow["jobs"]["build-and-release"]["strategy"]["matrix"]
    platforms = [_platform(name) for name in charmcraft["platforms"]]
    exclusions = matrix["exclude"]

    for build_args, platform in product(matrix["build-args"], platforms):
        config = {"build-args": build_args, "platform": platform}
        excluded = any(
            all(config.get(key) == value for key, value in exclusion.items())
            for exclusion in exclusions
        )
        invalid_k8s_combination = (
            build_args["substrate"] == "k8s"
            and platform["name"] != SERIES_PLATFORM[build_args["series"]]
        )
        assert excluded == invalid_k8s_combination, (build_args, platform)
