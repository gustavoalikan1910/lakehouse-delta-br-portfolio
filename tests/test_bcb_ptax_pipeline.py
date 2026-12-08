from datetime import date, datetime, timezone
from pathlib import Path
import json
import tempfile
import unittest
from unittest.mock import patch

from ingestion.sources.bcb.ptax import (
    build_payload,
    build_url,
    destination,
    main,
    validate_records,
    write_atomically,
)


class BcbPtaxPipelineTest(unittest.TestCase):
    def test_builds_encoded_period_url(self) -> None:
        url = build_url(date(2026, 8, 21), date(2026, 8, 28))
        self.assertIn("%2708-21-2026%27", url)
        self.assertIn("%2708-28-2026%27", url)
        self.assertIn("%24format=json", url)
        self.assertNotIn("orderby", url)

    def test_writes_deterministic_destination_and_checksum(self) -> None:
        record = {
            "cotacaoCompra": 5.1,
            "cotacaoVenda": 5.2,
            "dataHoraCotacao": "2026-08-28 13:10:00.000",
        }
        validate_records([record])
        payload = build_payload(
            [record],
            date(2026, 8, 21),
            date(2026, 8, 28),
            datetime(2026, 8, 28, tzinfo=timezone.utc),
        )
        with tempfile.TemporaryDirectory() as directory:
            path, key = destination(
                date(2026, 8, 21),
                date(2026, 8, 28),
                Path(directory),
            )
            checksum = write_atomically(path, payload)

            self.assertTrue(path.exists())
            self.assertEqual(
                key,
                "bcb_ptax/reference_date=2026-08-28/ptax_20260821_20260828.json",
            )
            self.assertEqual(len(checksum), 64)

    def test_input_file_uses_the_same_landing_and_upload_as_the_api(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            landing = Path(directory)
            sample = landing / "sample.json"
            sample.write_text(
                json.dumps({
                    "value": [{
                        "cotacaoCompra": 5.1,
                        "cotacaoVenda": 5.2,
                        "dataHoraCotacao": "2026-08-28 13:10:00.000",
                    }],
                }),
                encoding="utf-8",
            )
            args = ["ptax", "--input-json", str(sample), "--start-date", "2026-08-28", "--end-date", "2026-08-28"]
            with (
                patch("sys.argv", args),
                patch.dict("os.environ", {"LANDING_PATH": directory}),
                patch("ingestion.sources.bcb.ptax.fetch_records") as fetch,
                patch("ingestion.sources.bcb.ptax.upload_and_validate") as upload,
            ):
                main()

            fetch.assert_not_called()
            upload.assert_called_once()
            path, object_key, checksum = upload.call_args.args
            written = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(path, landing / object_key)
            self.assertEqual(written["metadata"]["record_count"], 1)
            self.assertEqual(written["data"][0]["cotacaoCompra"], 5.1)
            self.assertEqual(len(checksum), 64)

    def test_rejects_empty_response(self) -> None:
        with self.assertRaisesRegex(ValueError, "não retornou"):
            validate_records([])


if __name__ == "__main__":
    unittest.main()
