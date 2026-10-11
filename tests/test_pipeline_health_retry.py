import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from prices.prod_pipeline.pipeline_health_runner import (
    is_transient_astra_failure,
    run_command_with_retry,
)


class PipelineHealthRetryTests(unittest.TestCase):
    def test_unavailable_replicas_are_transient(self):
        self.assertTrue(is_transient_astra_failure(
            'cassandra.Unavailable: Error from server: code=1000 [Unavailable exception] '
            'message="Router exhausted query plan and there are no more hosts available to try" '
            "info={'alive_replicas': 0}"
        ))
        self.assertFalse(is_transient_astra_failure("ValueError: invalid CoinGecko response"))

    def test_unavailable_run_retries_and_succeeds(self):
        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / "attempted"
            script = (
                "from pathlib import Path; import sys; "
                "marker=Path(sys.argv[1]); attempted=marker.exists(); "
                "marker.touch(); "
                "print('recovered' if attempted else 'cassandra.Unavailable: no live replicas'); "
                "sys.exit(0 if attempted else 1)"
            )
            with patch.dict(os.environ, {"PP_COMMAND_ATTEMPTS": "2", "PP_COMMAND_RETRY_DELAY_SEC": "0"}):
                code, attempts, output = run_command_with_retry(
                    [sys.executable, "-c", script, str(marker)], "test_ingestion"
                )
            self.assertEqual((code, attempts), (0, 2))
            self.assertIn("recovered", output)


if __name__ == "__main__":
    unittest.main()
