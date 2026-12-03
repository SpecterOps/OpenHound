import asyncio
import os
import ssl
from collections.abc import Callable
from typing import BinaryIO

import httpx2
import requests
from requests.utils import DEFAULT_CA_BUNDLE_PATH


def _cloud_upload_tls_verify() -> ssl.SSLContext:
    """Honor the CA bundle used by requests for the other BHE endpoints."""
    bundle = (
        os.environ.get("REQUESTS_CA_BUNDLE")
        or os.environ.get("CURL_CA_BUNDLE")
        or DEFAULT_CA_BUNDLE_PATH
    )
    if os.path.isdir(bundle):
        return ssl.create_default_context(capath=bundle)
    return ssl.create_default_context(cafile=bundle)


def create_cloud_upload_client(url: httpx2.URL) -> httpx2.AsyncClient:
    """Use Requests' proxy and NO_PROXY selection for the upload destination."""
    tls_context = _cloud_upload_tls_verify()
    proxy_url = requests.utils.select_proxy(
        str(url), requests.utils.get_environ_proxies(str(url))
    )
    if proxy_url:
        proxy_url = requests.utils.prepend_scheme_if_needed(proxy_url, "http")
    proxy: str | httpx2.Proxy | None = proxy_url
    if proxy_url and httpx2.URL(proxy_url).scheme == "https":
        # Verify the proxy's TLS connection before opening the tunnel to BHE.
        proxy = httpx2.Proxy(proxy_url, ssl_context=tls_context)
    return httpx2.AsyncClient(
        timeout=httpx2.Timeout(120, connect=10),
        verify=tls_context,
        proxy=proxy,
        trust_env=False,
    )


async def sign_upload_headers_async(
    sign: Callable[[str, str, BinaryIO], dict[str, str]], path: str, data: BinaryIO
) -> dict[str, str]:
    """Keep heartbeats running while signing; never release a file still being read."""
    signing = asyncio.create_task(asyncio.to_thread(sign, "POST", path, data))
    try:
        return await asyncio.shield(signing)
    except asyncio.CancelledError:
        # Claim loss and timeout can both cancel us before the signing thread exits.
        while not signing.done():
            try:
                await asyncio.wait({signing})
            except asyncio.CancelledError:
                continue
        signing.exception()
        raise
