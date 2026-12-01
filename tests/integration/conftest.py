#!/usr/bin/env python3
# Copyright 2025 Canonical Ltd.
# See LICENSE file for licensing details.


import dataclasses
import glob
import os
import subprocess
from functools import partial
from pathlib import Path

import pytest
from helpers import (
    CONNECT_APP,
    CONNECT_CHANNEL,
    K8S_IMAGE,
    KAFKA_APP,
    KAFKA_APP_B,
    KAFKA_CHANNEL,
    MONGODB_APP,
    MONGODB_CHANNEL,
    MYSQL_APP,
    MYSQL_CHANNEL,
    POSTGRES_APP,
    POSTGRES_CHANNEL,
    get_unit_ipv4_address,
    patched_dns_lookup,
)
from pytest_operator.plugin import OpsTest


@dataclasses.dataclass
class AppCharm:
    charm: Path | str
    resources: dict


@pytest.fixture(scope="module")
def substrate() -> str:
    """Test Substrate which is read from `SUBSTRATE` env var."""
    _env = os.environ.get("SUBSTRATE", "vm").lower()

    if _env not in ("vm", "k8s"):
        raise Exception(f"Unknown Substrate: {_env}")

    return _env


@pytest.fixture(scope="module")
async def deploy_kafka_connect(ops_test: OpsTest, substrate) -> None:
    """Deploys the Apache Kafka Connect charm, the deployed application name would be determined by `CONNECT_APP` variable."""
    charm_name = "kafka-connect" if substrate == "vm" else "kafka-connect-k8s"
    await ops_test.model.deploy(
        charm_name,
        channel=CONNECT_CHANNEL,
        application_name=CONNECT_APP,
        num_units=1,
    )


@pytest.fixture(scope="module")
async def app_charm(ops_test: OpsTest, substrate: str) -> AppCharm:
    """Builds the integrator charm."""
    charm_path = "./build/"
    subprocess.check_output(
        "charmcraft pack --platform ubuntu@24.04:amd64",
        shell=True,
        stderr=subprocess.PIPE,
        cwd=charm_path,
    )

    charms = glob.glob("./build/*24.04-amd64.charm")
    if not charms:
        raise FileNotFoundError

    resources = {} if substrate == "vm" else {"base-image": K8S_IMAGE}

    return AppCharm(f"./{charms[0]}", resources=resources)


@pytest.fixture(scope="module")
async def deploy_kafka(ops_test: OpsTest, substrate) -> None:
    """Deploys the Apache Kafka Charm, the deployed application name would be determined by `KAFKA_APP` variable."""
    charm_name = "kafka" if substrate == "vm" else "kafka-k8s"
    await ops_test.model.deploy(
        charm_name,
        channel=KAFKA_CHANNEL,
        application_name=KAFKA_APP,
        num_units=1,
        config={"roles": "broker,controller"},
        trust=True if substrate == "k8s" else False,
    )


@pytest.fixture(scope="module")
async def deploy_kafka_passive(ops_test: OpsTest, substrate) -> None:
    """Deploys the Apache Kafka Charm, the deployed application name would be determined by `KAFKA_APP_B` variable."""
    charm_name = "kafka" if substrate == "vm" else "kafka-k8s"
    await ops_test.model.deploy(
        charm_name,
        channel=KAFKA_CHANNEL,
        application_name=KAFKA_APP_B,
        num_units=1,
        config={"roles": "broker,controller"},
        trust=True if substrate == "k8s" else False,
    )


@pytest.fixture(scope="module")
async def deploy_mysql(ops_test: OpsTest, substrate) -> None:
    """Deploys the MySQL Charm, the deployed application name would be determined by `MYSQL_APP` variable."""
    charm_name = "mysql" if substrate == "vm" else "mysql-k8s"
    kwargs = {} if substrate == "vm" else {"trust": True}
    await ops_test.model.deploy(
        charm_name, channel=MYSQL_CHANNEL, application_name=MYSQL_APP, num_units=1, **kwargs
    )


@pytest.fixture(scope="module")
async def deploy_mongodb(ops_test: OpsTest, substrate) -> None:
    """Deploys the MongoDB Charm, the deployed application name would be determined by `MONGODB_APP` variable."""
    charm_name = "mongodb" if substrate == "vm" else "mongodb-k8s"
    kwargs = {} if substrate == "vm" else {"trust": True}
    await ops_test.model.deploy(
        charm_name, channel=MONGODB_CHANNEL, application_name=MONGODB_APP, num_units=1, **kwargs
    )


@pytest.fixture(scope="module")
async def deploy_postgresql(ops_test: OpsTest, substrate) -> None:
    """Deploys the PostgreSQL Charm, the deployed application name would be determined by `POSTGRES_APP` variable."""
    charm_name = "postgresql" if substrate == "vm" else "postgresql-k8s"
    kwargs = {} if substrate == "vm" else {"trust": True}
    await ops_test.model.deploy(
        charm_name, channel=POSTGRES_CHANNEL, application_name=POSTGRES_APP, num_units=1, **kwargs
    )


@pytest.fixture(scope="function")
async def kafka_dns_resolver(ops_test: OpsTest, substrate, monkeypatch):
    """Fixture which patches DNS lookup for `kafka` client library so that it works properly in K8s environment."""
    if substrate == "vm":
        yield
        return

    records = {}
    for app in ops_test.model.applications.values():
        for unit in app.units:
            unit_ip = await get_unit_ipv4_address(ops_test, unit)
            parts = unit.name.split("/")
            records[f"{app.name}-{parts[1]}.{app.name}-endpoints"] = unit_ip

    print(records)

    monkeypatch.setattr("kafka.conn.dns_lookup", partial(patched_dns_lookup, records=records))
    yield

    monkeypatch.undo()


@pytest.fixture(scope="module")
def tls_enabled(request):
    """Fixture to check if TLS logic should be enabled in tests."""
    return request.config.getoption("--tls")


def pytest_addoption(parser):
    parser.addoption(
        "--tls", action="store_true", default=False, help="Enable TLS logic in tests."
    )
