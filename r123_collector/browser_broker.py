from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from playwright.async_api import Browser, BrowserContext, Page, Playwright, async_playwright

from r123_collector.config import BrowserConfig
from r123_collector.db import CollectorDB

logger = logging.getLogger("r123_collector")

CHECKPOINT_URL_MARKERS = ("/checkpoint", "/two_step_verification", "/recover")
LOGIN_URL_MARKERS = ("/login", "login_attempt", "next=")
CHALLENGE_TEXT_MARKERS = (
    "security check",
    "confirm your identity",
    "account has been locked",
    "temporarily blocked",
    "you're temporarily blocked",
    "try again later",
    "enter the code",
    "pemeriksaan keamanan",
    "konfirmasi identitas",
    "akun anda dikunci",
    "diblokir sementara",
)


@dataclass
class SessionHealth:
    status: str  # OK | LOGIN_REQUIRED | CHECKPOINT_OR_CHALLENGE
    detail: str


class BrowserInterruptedError(RuntimeError):
    """Raised when the operator navigates away from or closes the reserved work tab."""


class BrowserBroker:
    """Single-connection browser broker enforcing tab reservation, origin checks, and safe shutdown."""

    def __init__(self, db: CollectorDB, cfg: BrowserConfig, broker_id: str = "broker-01") -> None:
        self.db = db
        self.cfg = cfg
        self.broker_id = broker_id
        self._pw: Playwright | None = None
        self._browser: Browser | None = None
        self._context: BrowserContext | None = None
        self._work_page: Page | None = None
        self._tab_id = "work-tab-01"
        self._attached_cdp = False

    async def start(self) -> None:
        if self._context is not None:
            return
        self._pw = await async_playwright().start()

        if self.cfg.mode == "cdp" or self.cfg.cdp_url:
            if not self.cfg.cdp_url:
                raise ValueError("browser.cdp_url is required when browser.mode='cdp'.")
            self._attached_cdp = True
            logger.info("Connecting browser broker to Chrome CDP endpoint %s", self.cfg.cdp_url)
            self._browser = await self._pw.chromium.connect_over_cdp(self.cfg.cdp_url)
            self._context = (
                self._browser.contexts[0]
                if self._browser.contexts
                else await self._browser.new_context()
            )
            self._work_page = await self._context.new_page()
            return

        profile_path = Path(self.cfg.profile_dir).resolve()
        profile_path.mkdir(parents=True, exist_ok=True)
        launch_args = [
            "--disable-notifications",
            "--deny-permission-prompts",
            "--no-first-run",
            "--no-default-browser-check",
        ]
        launch_kwargs: dict[str, Any] = {
            "user_data_dir": str(profile_path),
            "headless": self.cfg.headless,
            "viewport": {
                "width": self.cfg.viewport_width,
                "height": self.cfg.viewport_height,
            },
            "locale": self.cfg.locale,
            "timezone_id": self.cfg.timezone_id,
            "args": launch_args,
        }
        if self.cfg.channel:
            launch_kwargs["channel"] = self.cfg.channel

        try:
            self._context = await self._pw.chromium.launch_persistent_context(**launch_kwargs)
        except Exception as exc:
            if self.cfg.channel:
                logger.warning("Channel '%s' unavailable (%s); falling back to bundled Chromium.", self.cfg.channel, exc)
                launch_kwargs.pop("channel", None)
                self._context = await self._pw.chromium.launch_persistent_context(**launch_kwargs)
            else:
                raise

        self._work_page = self._context.pages[0] if self._context.pages else await self._context.new_page()

    async def stop(self) -> None:
        try:
            if self._work_page and not self._work_page.is_closed():
                await self._work_page.close()
        except Exception:
            pass
        self._work_page = None

        try:
            if not self._attached_cdp and self._context:
                await self._context.close()
        except Exception:
            pass
        self._context = None
        self._browser = None

        try:
            if self._pw:
                await self._pw.stop()
        except Exception:
            pass
        self._pw = None

    @property
    def page(self) -> Page:
        if self._work_page is None or self._work_page.is_closed():
            raise BrowserInterruptedError("Reserved work tab was closed.")
        return self._work_page

    def reserve_work_tab(
        self,
        *,
        job_id: str,
        worker_id: str,
        lease_generation: int,
        expected_url: str,
        ttl_seconds: int = 180,
    ) -> str:
        return self.db.reserve_tab(
            broker_id=self.broker_id,
            tab_id=self._tab_id,
            job_id=job_id,
            worker_id=worker_id,
            lease_generation=lease_generation,
            expected_url=expected_url,
            ttl_seconds=ttl_seconds,
        )

    def release_work_tab(self, reservation_id: str) -> None:
        self.db.release_tab(reservation_id)

    def assert_tab_matches_origin(self, expected_url: str, allowed_domains: tuple[str, ...]) -> None:
        """Stop immediately if the user navigated the work tab to an unrelated site."""
        if self._work_page is None or self._work_page.is_closed():
            raise BrowserInterruptedError("Work tab closed during execution.")
        current_host = (urlparse(self._work_page.url).hostname or "").lower()
        expected_host = (urlparse(expected_url).hostname or "").lower()
        if current_host == expected_host:
            return
        if any(current_host == d or current_host.endswith("." + d) for d in allowed_domains):
            return
        raise BrowserInterruptedError(
            f"Work tab navigated outside allowed origin (expected {expected_host}, actual {current_host})."
        )

    async def navigate(self, url: str, allowed_domains: tuple[str, ...]) -> Page:
        page = self.page
        await page.goto(url, wait_until="domcontentloaded", timeout=self.cfg.page_timeout_ms)
        await page.wait_for_timeout(1800)
        self.assert_tab_matches_origin(url, allowed_domains)
        return page

    async def check_facebook_health(self) -> SessionHealth:
        page = self.page
        current_url = (page.url or "").lower()

        for marker in CHECKPOINT_URL_MARKERS:
            if marker in current_url:
                return SessionHealth("CHECKPOINT_OR_CHALLENGE", f"Checkpoint URL detected: {page.url}")

        for marker in LOGIN_URL_MARKERS:
            if marker in current_url:
                return SessionHealth("LOGIN_REQUIRED", f"Login redirect URL detected: {page.url}")

        try:
            has_login_form = await page.evaluate(
                "() => Boolean(document.querySelector('input[name=\"email\"]') && document.querySelector('input[name=\"pass\"]'))"
            )
            if has_login_form:
                return SessionHealth("LOGIN_REQUIRED", "Facebook login form visible on page.")

            snippet = await page.evaluate(
                "() => (document.body ? document.body.innerText : '').slice(0, 2500).toLowerCase()"
            )
            for marker in CHALLENGE_TEXT_MARKERS:
                if marker in snippet:
                    return SessionHealth("CHECKPOINT_OR_CHALLENGE", f"Platform restriction detected: '{marker}'")
        except Exception as exc:
            logger.debug("Healthcheck DOM read warning: %s", exc)

        return SessionHealth("OK", "Session healthy")


async def interactive_login_async(db: CollectorDB, cfg: BrowserConfig) -> SessionHealth:
    """Open the dedicated persistent Chrome profile interactively so the operator signs in once."""
    headed_cfg = cfg.model_copy(update={"mode": "persistent", "headless": False})
    broker = BrowserBroker(db, headed_cfg, broker_id="login-session")
    await broker.start()
    try:
        page = broker.page
        await page.goto("https://www.facebook.com", wait_until="domcontentloaded", timeout=headed_cfg.page_timeout_ms)
        print(
            "\nSelesaikan login Facebook (termasuk 2FA bila ada) pada jendela Chrome khusus yang terbuka,\n"
            "lalu tekan ENTER di terminal ini untuk memverifikasi dan menyimpan profil..."
        )
        await asyncio.to_thread(input)
        await page.goto("https://www.facebook.com", wait_until="domcontentloaded", timeout=headed_cfg.page_timeout_ms)
        await page.wait_for_timeout(2000)
        return await broker.check_facebook_health()
    finally:
        await broker.stop()
