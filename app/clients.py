"""HTTP clients for the k8s-sim and csi-sim services.

The console orchestrates the cross-system check itself: it reads Kubernetes
state from k8s-sim and storage truth directly from csi-sim.  Clients can be
injected (with ASGI transports) by in-process tests.
"""

from __future__ import annotations

import asyncio
import contextlib
from typing import Any

import httpx

from .config import Settings, DEFAULT_SETTINGS


class Upstreams:
    def __init__(
        self,
        settings: Settings | None = None,
        *,
        k8s_client: httpx.AsyncClient | None = None,
        csi_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.settings = settings or DEFAULT_SETTINGS
        self._owns_k8s = k8s_client is None
        self._owns_csi = csi_client is None
        self.k8s: httpx.AsyncClient = k8s_client or httpx.AsyncClient(
            base_url=self.settings.k8s_sim_url,
            timeout=httpx.Timeout(self.settings.http_timeout),
        )
        self.csi: httpx.AsyncClient = csi_client or httpx.AsyncClient(
            base_url=self.settings.csi_sim_url,
            timeout=httpx.Timeout(self.settings.http_timeout),
        )

    async def aclose(self) -> None:
        if self._owns_k8s:
            await self.k8s.aclose()
        if self._owns_csi:
            await self.csi.aclose()

    # -- convenience wrappers -------------------------------------------------
    async def k8s_get(self, path: str, **kwargs: Any) -> httpx.Response:
        return await self.k8s.get(path, **kwargs)

    async def k8s_post(self, path: str, json: Any = None, **kwargs: Any) -> httpx.Response:
        return await self.k8s.post(path, json=json, **kwargs)

    async def k8s_delete(self, path: str, **kwargs: Any) -> httpx.Response:
        return await self.k8s.delete(path, **kwargs)

    async def csi_get_attachment(
        self, volume_handle: str, *, timeout: float | None = None
    ) -> tuple[dict[str, Any] | None, str | None, str]:
        """Return ``(data, error_kind, detail)``.

        error_kind is ``"timeout"`` / ``"error"`` / ``None``.  The bound is
        enforced with ``asyncio.wait_for`` in addition to the httpx timeout so
        the classification is guaranteed regardless of transport (real TCP or
        in-process ASGI).
        """
        limit = timeout or self.settings.csi_query_timeout
        path = f"/csi/volumes/{volume_handle}/attachment"
        try:
            resp = await asyncio.wait_for(
                self.csi.get(path, timeout=limit),
                timeout=limit,
            )
        except asyncio.TimeoutError:
            return None, "timeout", f"存储端查询超过 {limit:.1f}s 未响应（CSI 超时/故障）"
        except httpx.TimeoutException as exc:
            return None, "timeout", f"存储端查询超过 {limit:.1f}s 未响应：{type(exc).__name__}"
        except httpx.HTTPError as exc:
            return None, "error", f"存储端连接失败：{type(exc).__name__}: {exc}"
        if resp.status_code >= 400:
            detail = ""
            with contextlib.suppress(Exception):
                detail = resp.json().get("detail", resp.text[:200])
            return None, "error", f"存储端返回 HTTP {resp.status_code}: {detail}"
        return resp.json(), None, ""

    async def health(self) -> dict[str, bool]:
        out = {"k8s": False, "csi": False}
        for name, client, path in (
            ("k8s", self.k8s, "/healthz"),
            ("csi", self.csi, "/healthz"),
        ):
            try:
                r = await client.get(path, timeout=2.0)
                out[name] = r.status_code == 200 and r.json().get("ok") is True
            except Exception:
                out[name] = False
        return out
