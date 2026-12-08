"""Демонстрационные наборы и подготовка входа для инструментов."""

import os
import re
from collections.abc import Callable
from dataclasses import dataclass, replace
from io import BytesIO

from PIL import Image, ImageDraw

from .contracts import MAX_IMAGES, AnalysisInput, ImageError, ImageInput
from .images import prepare_image
from .source import PICSUM_BASE_URL, PICSUM_VERSION, DownloadedImage, PicsumImageSource, SourceError

_IDENTIFIER = re.compile(r"[A-Za-z0-9_-]{1,64}")
ImageReader = Callable[[str], bytes | DownloadedImage]


@dataclass(frozen=True, slots=True)
class CatalogItem:
    image_id: str
    asset: str | None = None
    copy_of: str | None = None


@dataclass(frozen=True, slots=True)
class Dataset:
    version: str
    items: tuple[CatalogItem, ...]

    def validate(self) -> None:
        if not self.version or not 1 <= len(self.items) <= MAX_IMAGES:
            raise ValueError("Неверная версия или число элементов набора")
        seen = set()
        originals = set()
        for item in self.items:
            if not _IDENTIFIER.fullmatch(item.image_id) or item.image_id in seen:
                raise ValueError("Неверный или повторяющийся ID изображения")
            if item.asset and item.copy_of is None:
                originals.add(item.image_id)
            elif item.asset is not None or item.copy_of not in originals:
                raise ValueError("Копия должна ссылаться на предшествующий оригинал")
            seen.add(item.image_id)


def _demo_dataset(version: str) -> Dataset:
    return Dataset(version, (
        CatalogItem("photo-10", asset=f"{version}/10"),
        CatalogItem("photo-29", asset=f"{version}/29"),
        CatalogItem("photo-10-copy", copy_of="photo-10"),
    ))


DEMO_CATALOG = {"demo-01": _demo_dataset("local-1")}
PICSUM_CATALOG = {"demo-01": _demo_dataset(PICSUM_VERSION)}


def configured_catalog() -> dict[str, Dataset]:
    profile = os.environ.get("MEANDME_IMAGE_SOURCE", "local")
    if profile == "local":
        return DEMO_CATALOG
    if profile == "picsum":
        return PICSUM_CATALOG
    raise ValueError("MEANDME_IMAGE_SOURCE принимает local или picsum")


def configured_reader() -> ImageReader:
    picsum = PicsumImageSource(os.environ.get("MEANDME_PICSUM_BASE_URL", PICSUM_BASE_URL))

    def read_image(asset: str) -> bytes | DownloadedImage:
        if asset.startswith(f"{PICSUM_VERSION}/"):
            return picsum(asset)
        return demo_image(asset)

    return read_image


def demo_image(asset: str) -> bytes:
    """Возвращает воспроизводимый JPEG для указанного локального ресурса."""
    background, foreground = {
        "local-1/10": ("#ddeaf4", "#1a4364"),
        "local-1/29": ("#10121a", "#22242c"),
    }[asset]
    with Image.new("RGB", (800, 600), background) as image, BytesIO() as data:
        ImageDraw.Draw(image).rectangle((128, 128, 672, 472), fill=foreground)
        image.save(data, format="JPEG")
        return data.getvalue()


def load_dataset(dataset: Dataset, analysis_version: str, read_image: ImageReader) -> AnalysisInput:
    images: dict[str, ImageInput] = {}
    for item in dataset.items:
        if item.copy_of is not None:
            image = replace(images[item.copy_of], image_id=item.image_id)
        else:
            assert item.asset is not None
            try:
                downloaded = read_image(item.asset)
            except SourceError as exc:
                raise ImageError(exc.code, str(exc), f"images.{item.image_id}.content") from exc
            if isinstance(downloaded, DownloadedImage):
                image = prepare_image(item.image_id, downloaded.content, expected_format=downloaded.expected_format)
            else:
                image = prepare_image(item.image_id, downloaded)
        images[item.image_id] = image
    return AnalysisInput(tuple(images.values()), analysis_version)
