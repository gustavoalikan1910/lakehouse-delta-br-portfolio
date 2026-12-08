"""Teste sem rede do cursor persistente de model_years da FIPE."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from ingestion.sources.fipe.veiculos import ModelYearsCursor, crawl


class FakeStore:
    def __init__(self, landing_root: Path, reference_code: str) -> None:
        self.landing_root = landing_root
        self.reference_code = reference_code

    def write_json_document(self, relative_path: str, document: dict) -> None:
        path = self.landing_root / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(document), encoding="utf-8")


def existing_years_file(root: Path, snapshot: str, brand: str, model: str) -> None:
    path = (
        root / "fipe_model_years" / f"reference_date={snapshot}" / "reference_code=337"
        / "vehicle_type=cars" / f"brand_code={brand}" / f"model_code={model}" / "years.json"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("[]\n", encoding="utf-8")


with TemporaryDirectory() as temporary:
    root = Path(temporary)
    existing_years_file(root, "2026-09-13", "25", "7693")

    first_day = ModelYearsCursor(FakeStore(root, "337"), "cars")
    assert first_day.is_completed("25", "7693")
    first_day.mark_completed("25", "7700")

    second_day = ModelYearsCursor(FakeStore(root, "337"), "cars")
    assert second_day.is_completed("25", "7693")
    assert second_day.is_completed("25", "7700")
    assert not second_day.is_completed("25", "7701")

    progress = root / "fipe_progress" / "reference_code=337" / "vehicle_type=cars" / "model_years.json"
    assert progress.exists()
    assert "2026-09-13" not in progress.as_posix()

class CrawlStore(FakeStore):
    snapshot_date = "2026-09-14"

    def __init__(self, landing_root: Path, reference_code: str) -> None:
        super().__init__(landing_root, reference_code)
        self.saved = []

    def completed_payload(self, item):
        return None

    def save(self, item, payload) -> None:
        self.saved.append(item.relative_path)


class CrawlClient:
    def __init__(self) -> None:
        self.calls = []

    def get(self, endpoint: str, reference_code: str):
        self.calls.append(endpoint)
        if endpoint == "cars/brands":
            return [{"code": "25"}]
        if endpoint == "cars/brands/25/models":
            return [{"code": "7693"}, {"code": "7700"}, {"code": "7701"}]
        if endpoint.endswith("/years"):
            return []
        raise AssertionError(f"endpoint inesperado: {endpoint}")


with TemporaryDirectory() as temporary:
    root = Path(temporary)
    existing_years_file(root, "2026-09-13", "25", "7693")

    first_client = CrawlClient()
    crawl(first_client, CrawlStore(root, "337"), "cars", "model_years")
    assert first_client.calls == [
        "cars/brands",
        "cars/brands/25/models",
        "cars/brands/25/models/7700/years",
        "cars/brands/25/models/7701/years",
    ]

    next_day_client = CrawlClient()
    crawl(next_day_client, CrawlStore(root, "337"), "cars", "model_years")
    assert next_day_client.calls == ["cars/brands", "cars/brands/25/models"]

print("fipe_model_years_cursor=ok")
