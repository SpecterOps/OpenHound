import asyncio
import ssl
import threading
from io import BytesIO
from uuid import UUID

import httpx2
import pytest
import requests

import openhound
from openhound.core.clients import cloud_upload_transport
from openhound.core.clients.bhe_credentials import BHECredentials
from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.core.clients.bloodhound_enterprise import BloodHoundEnterprise

JOB_ID = UUID("6bc0857e-9d9b-48c6-bbd8-77a31c5d351d")


@pytest.fixture(autouse=True)
def supported_package_version(monkeypatch):
    monkeypatch.setattr(openhound, "__version__", "0.3.0rc1")


def test_upload_uses_job_endpoint_and_accepts_empty_202(monkeypatch):
    calls = []

    async def respond(transport, request):
        calls.append(request)
        assert await request.aread() == b"collected file"
        return httpx2.Response(202)

    monkeypatch.setattr(httpx2.AsyncHTTPTransport, "handle_async_request", respond)
    client = BloodHoundEnterprise("key", "token-id", "https://bhe.example")
    asyncio.run(
        client.upload_cloud_collector_job_data(
            JOB_ID, BytesIO(b"collected file"), lambda: None
        )
    )

    assert len(calls) == 1
    call = calls[0]
    assert call.method == "POST"
    assert str(call.url) == (
        f"https://bhe.example/api/v2/collie-job-queue/{JOB_ID}/ingest"
    )
    assert call.headers["Content-Type"] == "application/json"
    assert "Content-Encoding" not in call.headers
    assert call.headers["Authorization"] == "bhesignature token-id"


@pytest.mark.parametrize("status", [400, 401, 403, 404, 409, 415, 500])
def test_upload_propagates_endpoint_errors(monkeypatch, status):
    async def respond(transport, request):
        return httpx2.Response(status, content=b"upload rejected")

    monkeypatch.setattr(httpx2.AsyncHTTPTransport, "handle_async_request", respond)
    client = BloodHoundEnterprise("key", "token-id")

    with pytest.raises(BloodHoundHTTPError) as error:
        asyncio.run(
            client.upload_cloud_collector_job_data(JOB_ID, BytesIO(b"{}"), lambda: None)
        )

    assert error.value.code == status


def test_upload_rejects_legacy_numeric_job_id_before_request(monkeypatch):
    async def unexpected_request(transport, request):
        raise AssertionError("Legacy jobs must not use the managed ingest endpoint")

    monkeypatch.setattr(
        httpx2.AsyncHTTPTransport, "handle_async_request", unexpected_request
    )
    client = BloodHoundEnterprise("key", "token-id")

    with pytest.raises(ValueError):
        asyncio.run(
            client.upload_cloud_collector_job_data("123", BytesIO(b"{}"), lambda: None)
        )


def test_stream_upload_signs_entire_body_and_rewinds_after_401(monkeypatch):
    import base64
    import hashlib
    import hmac

    content = b'{"graph":{"nodes":[],"edges":[]}}' * 50000
    stream = BytesIO(content)
    calls = []

    async def respond(transport, request):
        uploaded = await request.aread()
        assert uploaded == content
        headers = request.headers
        token_key = "old-key" if not calls else "new-key"
        digest = hmac.new(token_key.encode(), None, hashlib.sha256)
        digest.update(f"POST/api/v2/collie-job-queue/{JOB_ID}/ingest".encode())
        digest = hmac.new(digest.digest(), None, hashlib.sha256)
        digest.update(headers["RequestDate"][:13].encode())
        digest = hmac.new(digest.digest(), uploaded, hashlib.sha256)
        assert headers["Signature"] == base64.b64encode(digest.digest()).decode()
        calls.append(headers["Authorization"])
        return httpx2.Response(401 if len(calls) == 1 else 202)

    monkeypatch.setattr(httpx2.AsyncHTTPTransport, "handle_async_request", respond)
    client = BloodHoundEnterprise(
        "old-key",
        "old-id",
        credential_refresh=lambda: BHECredentials("new-key", "new-id"),
    )
    asyncio.run(client.upload_cloud_collector_job_data(JOB_ID, stream, lambda: None))
    assert calls == ["bhesignature old-id", "bhesignature new-id"]


@pytest.mark.parametrize("bypass", [False, True])
@pytest.mark.parametrize("proxy_scheme", ["http", "https"])
def test_staged_upload_respects_requests_proxy_selection(
    monkeypatch, bypass, proxy_scheme
):
    proxy = f"{proxy_scheme}://proxy.example:3128"
    monkeypatch.setenv("https_proxy", proxy)
    monkeypatch.setenv("no_proxy", ".bhe.example" if bypass else ".other.example")
    tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    monkeypatch.setattr(
        cloud_upload_transport, "_cloud_upload_tls_verify", lambda: tls_context
    )
    client = BloodHoundEnterprise("key", "id", "https://bhe.example")
    http = httpx2.AsyncClient(
        transport=httpx2.MockTransport(lambda request: httpx2.Response(202))
    )

    def make_client(**options):
        assert options["timeout"] == httpx2.Timeout(120, connect=10)
        assert options["trust_env"] is False
        assert options["verify"] is tls_context
        configured_proxy = options["proxy"]
        if bypass:
            assert configured_proxy is None
        elif proxy_scheme == "https":
            assert isinstance(configured_proxy, httpx2.Proxy)
            assert configured_proxy.url == httpx2.URL(proxy)
            assert configured_proxy.ssl_context is tls_context
        else:
            assert configured_proxy == proxy
        return http

    monkeypatch.setattr(httpx2, "AsyncClient", make_client)
    asyncio.run(
        client.upload_cloud_collector_job_data(
            str(JOB_ID), BytesIO(b"payload"), lambda: None
        )
    )


def test_cancelled_upload_waits_for_signer_before_releasing_file(monkeypatch):
    client = BloodHoundEnterprise("key", "id")
    resume = threading.Event()
    data = BytesIO(b"payload")

    async def run():
        loop = asyncio.get_running_loop()
        started = asyncio.Event()

        def sign(method, path, body):
            loop.call_soon_threadsafe(started.set)
            assert resume.wait(3)
            assert body.read() == b"payload"
            return {}

        monkeypatch.setattr(client, "_signed_headers", sign)
        upload = asyncio.create_task(
            client.upload_cloud_collector_job_data(
                str(JOB_ID), data, lambda: pytest.fail("cancelled upload dispatched")
            )
        )
        try:
            await asyncio.wait_for(started.wait(), 2)
            for _ in range(2):
                upload.cancel()
                await asyncio.sleep(0)
                assert not upload.done()
        finally:
            resume.set()
        with pytest.raises(asyncio.CancelledError):
            await upload
        assert data.tell() == len(b"payload")

    asyncio.run(run())


def test_staged_upload_ca_bundle_precedence(monkeypatch, tmp_path):
    monkeypatch.delenv("REQUESTS_CA_BUNDLE", raising=False)
    monkeypatch.delenv("CURL_CA_BUNDLE", raising=False)
    monkeypatch.setattr(ssl, "create_default_context", lambda **kwargs: kwargs)
    assert cloud_upload_transport._cloud_upload_tls_verify() == {
        "cafile": requests.utils.DEFAULT_CA_BUNDLE_PATH
    }
    monkeypatch.setenv("CURL_CA_BUNDLE", str(tmp_path))
    assert cloud_upload_transport._cloud_upload_tls_verify() == {
        "capath": str(tmp_path)
    }
    pem = str(tmp_path / "ca.pem")
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", pem)
    assert cloud_upload_transport._cloud_upload_tls_verify() == {"cafile": pem}


@pytest.mark.parametrize(
    ("rotation_on_post", "expected"),
    [
        (1, ["initial", "rotated", "refreshed"]),
        (2, ["initial", "refreshed", "rotated"]),
    ],
)
def test_staged_upload_401_after_in_flight_rotation(
    monkeypatch, rotation_on_post, expected
):
    credentials = iter([BHECredentials("refreshed-key", "refreshed")])
    client = BloodHoundEnterprise(
        "initial-key", "initial", credential_refresh=lambda: next(credentials)
    )
    posts = []

    async def respond(request):
        assert await request.aread() == b"payload"
        posts.append(request.headers["Authorization"])
        if len(posts) == rotation_on_post:
            client.token_id, client.token_key = "rotated", "rotated-key"
        return httpx2.Response(401)

    http = httpx2.AsyncClient(transport=httpx2.MockTransport(respond))
    monkeypatch.setattr(httpx2, "AsyncClient", lambda **kwargs: http)
    with pytest.raises(BloodHoundHTTPError) as error:
        asyncio.run(
            client.upload_cloud_collector_job_data(
                str(JOB_ID), BytesIO(b"payload"), lambda: None
            )
        )
    assert error.value.code == 401
    assert posts == [f"bhesignature {token}" for token in expected]


@pytest.mark.parametrize("redirect_status", [307, 308])
def test_staged_upload_replays_signed_post_to_redirect_target(
    monkeypatch, redirect_status
):
    events = []
    endpoint = f"/api/v2/collie-job-queue/{JOB_ID}/ingest"
    target = endpoint + "/?part=1"
    client = BloodHoundEnterprise("key", "id", "https://bhe.example")
    sign = client._signed_headers

    def track_signature(method, path, body):
        events.append(("sign", path))
        return sign(method, path, body)

    async def respond(self, request):
        assert request.method == "POST"
        assert await request.aread() == b"payload"
        assert request.headers["Content-Length"] == "7"
        events.append(("post", request.url.raw_path.decode()))
        if request.url.raw_path.decode() == endpoint:
            return httpx2.Response(
                redirect_status, headers={"Location": "ingest/?part=1"}
            )
        return httpx2.Response(202)

    monkeypatch.setattr(client, "_signed_headers", track_signature)
    monkeypatch.setattr(httpx2.AsyncHTTPTransport, "handle_async_request", respond)
    data = BytesIO(b"prefixpayload")
    data.seek(6)
    asyncio.run(
        client.upload_cloud_collector_job_data(
            str(JOB_ID), data, lambda: events.append("heartbeat check")
        )
    )
    assert events == [
        ("sign", endpoint),
        "heartbeat check",
        ("post", endpoint),
        ("sign", target),
        "heartbeat check",
        ("post", target),
    ]


def test_staged_upload_retries_401_at_redirect_target(monkeypatch):
    client = BloodHoundEnterprise(
        "key", "old", credential_refresh=lambda: BHECredentials("new-key", "new")
    )
    posts = []
    responses = iter(
        [
            httpx2.Response(307, headers={"Location": "/redirected"}),
            httpx2.Response(401),
            httpx2.Response(202),
        ]
    )

    async def respond(transport, request):
        posts.append((request.url.path, request.headers["Authorization"]))
        return next(responses)

    monkeypatch.setattr(httpx2.AsyncHTTPTransport, "handle_async_request", respond)
    asyncio.run(
        client.upload_cloud_collector_job_data(
            str(JOB_ID), BytesIO(b"payload"), lambda: None
        )
    )
    assert posts == [
        (f"/api/v2/collie-job-queue/{JOB_ID}/ingest", "bhesignature old"),
        ("/redirected", "bhesignature old"),
        ("/redirected", "bhesignature new"),
    ]


@pytest.mark.parametrize(
    ("status", "location", "expected_posts"),
    [
        (302, "/login", 1),
        (307, "https://elsewhere.example/ingest", 1),
        (307, "http://bhe.example/ingest", 1),
        (307, "https://bhe.example:8443/ingest", 1),
        (307, "/loop", 2),
    ],
)
def test_staged_upload_rejects_unsafe_or_excessive_redirects(
    monkeypatch, status, location, expected_posts
):
    posts = []

    async def respond(request):
        posts.append(request.url)
        return httpx2.Response(status, headers={"Location": location})

    http = httpx2.AsyncClient(transport=httpx2.MockTransport(respond), max_redirects=1)
    monkeypatch.setattr(httpx2, "AsyncClient", lambda **kwargs: http)
    client = BloodHoundEnterprise("key", "id", "https://bhe.example")
    with pytest.raises(BloodHoundHTTPError) as error:
        asyncio.run(
            client.upload_cloud_collector_job_data(
                str(JOB_ID), BytesIO(b"payload"), lambda: None
            )
        )
    assert error.value.code == status
    assert len(posts) == expected_posts
