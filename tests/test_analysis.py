from dataclasses import replace
from io import BytesIO

import pytest
from PIL import Image

from meandme.analysis import DuplicateFinder, QualityAnalyzer
from meandme.contracts import MAX_FILE_BYTES, AnalysisInput, ImageError
from meandme.images import prepare_image
from meandme.job import AnalysisJob, JobState


def test_duplicate_finder_when_formats_differ_reports_no_duplicates(image_bytes):
    color = (40, 40, 40)
    png = prepare_image("png", image_bytes(color))
    jpeg = prepare_image("jpeg", image_bytes(color, format="JPEG"))
    result = DuplicateFinder().execute(AnalysisInput((png, jpeg)))
    assert result["data"] == {"image_count": 2, "groups": []}


def test_duplicate_finder_when_multiple_groups_found_sorts_groups(image_bytes):
    first = prepare_image("b", image_bytes((0, 0, 0)))
    second = prepare_image("d", image_bytes((255, 255, 255)))
    request = AnalysisInput((second, first, replace(second, image_id="c"), replace(first, image_id="a")))
    result = DuplicateFinder().execute(request)
    assert [group["image_ids"] for group in result["data"]["groups"]] == [["a", "b"], ["c", "d"]]


def test_quality_when_dark_and_transparent_reports_warnings_and_succeeds(dispatcher, image_bytes):
    dark = prepare_image("a-dark", image_bytes((20, 20, 20)))
    transparent = prepare_image("b-transparent", image_bytes((0, 0, 0, 0), mode="RGBA"))
    job = AnalysisJob("assess_quality", "demo-01")
    result = dispatcher.run(job, AnalysisInput((transparent, dark)))
    assert job.state == JobState.DONE
    assert result["data"]["thresholds"] == {"brightness": 40, "sharpness": 100}
    first, second = result["data"]["images"]
    assert first["image_id"] == "a-dark"
    assert first["brightness"] == 20
    assert first["sharpness"] == 0
    assert [w["code"] for w in first["warnings"]] == ["low_brightness", "possible_blur"]
    assert second["image_id"] == "b-transparent"
    assert second["brightness"] == 255
    assert [w["code"] for w in second["warnings"]] == ["possible_blur"]


def test_quality_when_at_threshold_omits_warning(image_bytes):
    at_brightness = prepare_image("a", image_bytes((40, 40, 40)))
    with Image.new("RGB", (4, 3), (50, 50, 50)) as image, BytesIO() as buffer:
        image.putpixel((1, 0), (40, 40, 40))
        image.putpixel((2, 0), (60, 60, 60))
        image.save(buffer, format="PNG")
        at_sharpness = prepare_image("b", buffer.getvalue())
    result = QualityAnalyzer().execute(AnalysisInput((at_brightness, at_sharpness)))
    first, second = result["data"]["images"]
    assert first["brightness"] == 40
    assert [w["code"] for w in first["warnings"]] == ["possible_blur"]
    assert second["sharpness"] == 100
    assert second["warnings"] == []


def test_quality_when_image_is_red_uses_rgb_weights(image_bytes):
    red = prepare_image("red", image_bytes((255, 0, 0)))
    item = QualityAnalyzer().execute(AnalysisInput((red,)))["data"]["images"][0]
    assert item["brightness"] == pytest.approx(76.245)


@pytest.mark.parametrize("tool", [DuplicateFinder(), QualityAnalyzer()])
def test_tool_when_image_ids_repeat_reports_field(tool, image_bytes):
    image = prepare_image("same-id", image_bytes((0, 0, 0)))
    result = tool.execute(AnalysisInput((image, image)))
    assert result["error"]["code"] == "invalid_tool_input"
    assert result["error"]["details"][0]["field"] == "images.1.image_id"


def test_quality_when_image_corrupt_reports_field_without_partial_result(image_bytes):
    first = prepare_image("a", image_bytes((0, 0, 0)))
    broken = replace(first, image_id="b", content=b"broken")
    result = QualityAnalyzer().execute(AnalysisInput((first, broken)))
    assert set(result) == {"status", "error"}
    assert result["error"]["code"] == "invalid_image"
    assert result["error"]["details"][0]["field"] == "images.b.content"


def test_quality_when_metadata_differs_reports_field(image_bytes):
    image = prepare_image("photo", image_bytes((0, 0, 0)))
    result = QualityAnalyzer().execute(AnalysisInput((replace(image, width=5),)))
    assert result["error"]["code"] == "invalid_tool_input"
    assert result["error"]["details"][0]["field"] == "images.photo"


@pytest.mark.parametrize("format,size,code", [
    ("GIF", (4, 4), "unsupported_image_format"),
    ("PNG", (2, 5), "invalid_image"),
])
def test_image_preparation_when_format_or_size_invalid_reports_error(image_bytes, format, size, code):
    with pytest.raises(ImageError) as exc:
        prepare_image("photo", image_bytes((0, 0, 0), size=size, format=format))
    assert exc.value.error["code"] == code


def test_image_preparation_when_over_pixel_limit_rejects_file():
    with Image.new("1", (4000, 3001)) as image, BytesIO() as buffer:
        image.save(buffer, format="PNG")
        with pytest.raises(ImageError) as exc:
            prepare_image("photo", buffer.getvalue())
    assert exc.value.error["code"] == "image_too_large"


def test_image_preparation_when_png_animated_rejects_file():
    with Image.new("RGBA", (4, 4), "red") as first, Image.new("RGBA", (4, 4), "blue") as second, BytesIO() as buffer:
        first.save(buffer, format="PNG", save_all=True, append_images=[second])
        with pytest.raises(ImageError) as exc:
            prepare_image("photo", buffer.getvalue())
    assert exc.value.error["code"] == "unsupported_image_format"


@pytest.mark.parametrize("tool", [DuplicateFinder(), QualityAnalyzer()], ids=["duplicates", "quality"])
@pytest.mark.parametrize(("count", "expected"), [(0, "error"), (1, "ok"), (10, "ok"), (11, "error")])
def test_tool_when_at_image_count_boundary_enforces_catalog_limit(tool, count, expected, image_bytes):
    base = prepare_image("base", image_bytes((100, 100, 100)))
    inputs = tuple(replace(base, image_id=f"image-{index}") for index in range(count))

    result = tool.execute(AnalysisInput(inputs))

    assert result["status"] == expected
    if expected == "ok":
        assert result["data"]["image_count"] == count
    else:
        assert result["error"]["code"] == "invalid_tool_input"
        assert result["error"]["details"][0]["field"] == "images"


@pytest.mark.parametrize(
    ("changes", "code", "field"),
    [
        pytest.param({"content": b""}, "invalid_tool_input", "images.photo.content", id="empty-content"),
        pytest.param(
            {"content": b"x" * (MAX_FILE_BYTES + 1)}, "image_too_large", "images.photo.content",
            id="file-over-limit",
        ),
        pytest.param({"width": True}, "invalid_tool_input", "images.photo", id="non-integer-dimension"),
        pytest.param({"width": 2}, "invalid_image", "images.photo", id="too-narrow"),
        pytest.param({"format": "GIF"}, "unsupported_image_format", "images.photo.format", id="unsupported-format"),
        pytest.param({"image_id": "bad id"}, "invalid_tool_input", "images.0.image_id", id="invalid-id"),
    ],
)
def test_duplicate_finder_when_image_fields_invalid_reports_error(changes, code, field, image_bytes):
    photo = prepare_image("photo", image_bytes((100, 100, 100)))
    inputs = AnalysisInput((replace(photo, **changes),))

    result = DuplicateFinder().execute(inputs)

    assert result["status"] == "error"
    assert result["error"]["code"] == code
    assert result["error"]["details"][0]["field"] == field
