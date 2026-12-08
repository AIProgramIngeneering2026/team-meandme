"""HTTP-адаптер чтения одного изображения Picsum."""

import asyncio
import re
from dataclasses import dataclass

import httpx2

from .contracts import MAX_FILE_BYTES

PICSUM_BASE_URL = "https://picsum.photos"
PICSUM_VERSION = "picsum-1"
ATTEMPT_TIMEOUT = 10.0
TOTAL_TIMEOUT = 25.0
RETRY_DELAYS = (0.5, 1.0)
MAX_REDIRECTS = 3

_ASSET = re.compile(rf"{PICSUM_VERSION}/([0-9]+)")
_FORMATS = {"image/jpeg": "JPEG", "image/png": "PNG"}
_REDIRECTS = {301, 302, 303, 307, 308}
_RETRYABLE = {"source_timeout", "source_unavailable"}
_CDN = httpx2.URL("https://fastly.picsum.photos")


@dataclass(frozen=True, slots=True)
class DownloadedImage:
    content: bytes
    expected_format: str


class SourceError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def _origin(url: httpx2.URL) -> tuple[str, str, int | None]:
    return url.scheme, url.host, url.port


class PicsumImageSource:
    def __init__(
        self,
        base_url: str = PICSUM_BASE_URL,
        *,
        attempt_timeout: float = ATTEMPT_TIMEOUT,
        total_timeout: float = TOTAL_TIMEOUT,
        retry_delays: tuple[float, ...] = RETRY_DELAYS,
    ):
        base = httpx2.URL(base_url)
        if (
            base.scheme not in {"http", "https"}
            or not base.host
            or base.userinfo
            or base.query
            or base.fragment
        ):
            raise ValueError("Неверный базовый URL Picsum")
        self.base_url = base.copy_with(path=base.path.rstrip("/") + "/")
        self.allowed_origins = {_origin(base)}
        if _origin(base) == _origin(httpx2.URL(PICSUM_BASE_URL)):
            self.allowed_origins.add(_origin(_CDN))
        self.attempt_timeout = attempt_timeout
        self.total_timeout = total_timeout
        self.retry_delays = retry_delays

    def __call__(self, asset: str) -> DownloadedImage:
        match = _ASSET.fullmatch(asset)
        if match is None:
            raise SourceError("source_rejected", "Недопустимый идентификатор изображения Picsum")
        url = self.base_url.join(f"id/{match[1]}/800/600.jpg")
        return asyncio.run(self._fetch(url))

    async def _fetch(self, url: httpx2.URL) -> DownloadedImage:
        try:
            async with asyncio.timeout(self.total_timeout), httpx2.AsyncClient(
                follow_redirects=False, timeout=None, trust_env=False
            ) as client:
                for delay in (0.0, *self.retry_delays):
                    if delay:
                        await asyncio.sleep(delay)
                    try:
                        async with asyncio.timeout(self.attempt_timeout):
                            return await self._download(client, url)
                    except (TimeoutError, httpx2.TimeoutException):
                        error = SourceError("source_timeout", "Picsum не ответил вовремя")
                    except httpx2.TransportError:
                        error = SourceError("source_unavailable", "Не удалось связаться с Picsum")
                    except SourceError as exc:
                        if exc.code not in _RETRYABLE:
                            raise
                        error = exc
                raise error
        except TimeoutError as exc:
            raise SourceError("source_timeout", "Истёк общий срок загрузки изображения") from exc

    async def _download(self, client: httpx2.AsyncClient, url: httpx2.URL) -> DownloadedImage:
        for redirects in range(MAX_REDIRECTS + 1):
            async with client.stream(
                "GET", url, headers={"Accept": "image/jpeg, image/png", "Accept-Encoding": "identity"}
            ) as response:
                status = response.status_code
                if status in _REDIRECTS:
                    url = self._redirect(url, response.headers.get("location"), redirects)
                    continue
                if status == 404:
                    raise SourceError("source_not_found", "Изображение отсутствует в Picsum")
                if status == 429 or 500 <= status < 600:
                    raise SourceError("source_unavailable", "Picsum временно недоступен")
                if 400 <= status < 500:
                    raise SourceError("source_rejected", "Picsum отклонил запрос изображения")
                if status != 200:
                    raise SourceError("source_invalid_response", "Picsum вернул неожиданный HTTP-статус")

                media_type = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
                encoding = response.headers.get("content-encoding", "identity").lower()
                if media_type not in _FORMATS:
                    raise SourceError("invalid_image", "Picsum вернул недопустимый Content-Type")
                if encoding != "identity":
                    raise SourceError("source_invalid_response", "Picsum вернул недопустимый Content-Encoding")

                content = bytearray()
                async for chunk in response.aiter_raw():
                    if len(content) + len(chunk) > MAX_FILE_BYTES:
                        raise SourceError("image_too_large", "Файл больше 5 МиБ")
                    content.extend(chunk)
                if not content:
                    raise SourceError("invalid_image", "Picsum вернул пустое изображение")
                return DownloadedImage(bytes(content), _FORMATS[media_type])

    def _redirect(self, current: httpx2.URL, location: str | None, redirects: int) -> httpx2.URL:
        if not location or redirects >= MAX_REDIRECTS:
            raise SourceError("source_invalid_response", "Некорректное перенаправление Picsum")
        try:
            target = current.join(location)
        except httpx2.InvalidURL as exc:
            raise SourceError("source_invalid_response", "Некорректный адрес перенаправления Picsum") from exc
        if target.userinfo or _origin(target) not in self.allowed_origins:
            raise SourceError("source_invalid_response", "Недопустимый адрес перенаправления Picsum")
        return target
