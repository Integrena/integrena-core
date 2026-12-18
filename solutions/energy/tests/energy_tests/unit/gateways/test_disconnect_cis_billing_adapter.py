"""SRP unit tests for RestCisBillingAdapter live pre-disconnect billing checks."""

from __future__ import annotations

import json

import pytest

from connections import ConnectionAuthType, ConnectionProtocol, ConnectionSpec
from energy.entities.models import ConnectionCategory
from energy.workflows.gateways.enterprise import RestCisBillingAdapter
from http_client import HttpResponseSnapshot
from seedwork import Result, TransientError

from ._disconnect_test_fakes import FakeConnectionRepo, FakeHttpClient, make_conn


@pytest.mark.unit
async def test_rest_cis_billing_adapter_parses_live_snapshots() -> None:
    erp_conn = make_conn(
        conn_id="ig_con_sap",
        slug="sap-isu",
        category=ConnectionCategory.ERP,
        protocol=ConnectionProtocol.REST,
        vendor="sap_isu",
        endpoint_url="https://cis.example.com/api",
    )
    http = FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={},
                    body_bytes=json.dumps(
                        {
                            "accounts": [
                                {
                                    "account_number": "ACC-1",
                                    "is_paid_in_full": True,
                                    "is_life_support": False,
                                },
                                {
                                    "account_number": "ACC-2",
                                    "is_paid_in_full": False,
                                    "is_life_support": True,
                                },
                            ]
                        }
                    ).encode(),
                    url="https://cis.example.com/api/accounts/billing-status",
                    attempts=1,
                )
            )
        ]
    )
    adapter = RestCisBillingAdapter(
        connection_repo=FakeConnectionRepo((erp_conn,)),
        http_client=http,
    )
    res = await adapter.fetch_billing_status(("ACC-1", "ACC-2"), correlation_id="cor-cis")
    assert res.is_ok
    snaps = res.unwrap()
    assert snaps["ACC-1"].is_paid_in_full is True
    assert snaps["ACC-2"].is_life_support is True
    assert snaps["ACC-2"].live_check_succeeded is True


@pytest.mark.unit
async def test_rest_cis_billing_adapter_fails_closed_when_missing_connection() -> None:
    adapter = RestCisBillingAdapter(
        connection_repo=FakeConnectionRepo(()),
        http_client=FakeHttpClient([]),
    )
    res = await adapter.fetch_billing_status(("ACC-1",), correlation_id="cor-cis-miss")
    assert res.is_err
    assert isinstance(res.unwrap_err(), TransientError)


@pytest.mark.unit
async def test_rest_cis_billing_enforces_explicit_role_strict_booleans() -> None:
    erp_assets = ConnectionSpec.create(
        slug="sap-isu-assets",
        name="SAP Assets",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap-assets.example.com",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    erp_cis = ConnectionSpec.create(
        slug="sap-isu-cis",
        name="SAP CIS",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap-cis.example.com",
        auth_type=ConnectionAuthType.NONE,
        public_config_json={"role": "cis"},
    ).unwrap()
    http_bad_bool = FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    body_bytes=json.dumps(
                        {"accounts": [{"account_number": "A-1", "is_paid_in_full": "false"}]}
                    ).encode(),
                    headers={},
                    url="https://sap-cis.example.com/accounts/billing-status",
                    attempts=1,
                )
            )
        ]
    )
    adapter = RestCisBillingAdapter(
        connection_repo=FakeConnectionRepo((erp_assets, erp_cis)),
        http_client=http_bad_bool,
    )
    res = await adapter.fetch_billing_status(account_numbers=("A-1",), correlation_id="cor-cis")
    assert res.is_err
    assert res.unwrap_err().code == "CIS_BILLING_INVALID_RESPONSE"
    assert http_bad_bool.calls[0][1].startswith("https://sap-cis.example.com")
