import os
import unittest
from unittest.mock import patch

from ingestion.settings import MinioSettings


class MinioSettingsTest(unittest.TestCase):
    def test_reads_required_values_and_default_bucket(self) -> None:
        environment = {
            "MINIO_ENDPOINT": "http://minio:9000/",
            "MINIO_ROOT_USER": "test-user",
            "MINIO_ROOT_PASSWORD": "test-password",
            "MINIO_BUCKETS": "eng-dev, eng-prd",
        }
        with patch.dict(os.environ, environment, clear=True):
            settings = MinioSettings.from_env()
        self.assertEqual(settings.endpoint, "http://minio:9000")
        self.assertEqual(settings.buckets, ("eng-dev", "eng-prd"))
        self.assertEqual(settings.landing_prefix, "landing/")

    def test_rejects_missing_credentials(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(ValueError, "MINIO_ENDPOINT"):
                MinioSettings.from_env()


if __name__ == "__main__":
    unittest.main()
