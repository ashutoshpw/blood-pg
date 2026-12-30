from __future__ import annotations

import unittest

import check


class LinuxLibpqOfflineTests(unittest.TestCase):
    def test_equal_response_is_accepted(self) -> None:
        response = {"command": "COMMIT", "transaction_status": check.TRANSACTION_IDLE}
        check.require_equal("response", response, response.copy())

    def test_wrong_transaction_status_is_rejected(self) -> None:
        with self.assertRaises(check.LinuxLibpqCheckError):
            check.require_equal(
                "COMMIT transaction status",
                check.TRANSACTION_IDLE,
                check.TRANSACTION_INTRANS,
            )

    def test_negative_controls_reject_result_and_field_drift(self) -> None:
        self.assertEqual(check.negative_controls(), 11)

    def test_negative_control_fails_if_a_bad_response_is_accepted(self) -> None:
        with self.assertRaisesRegex(check.LinuxLibpqCheckError, "negative control was accepted"):
            check.expect_rejected("unchanged response", {"command": "COMMIT"}, {"command": "COMMIT"})


if __name__ == "__main__":
    unittest.main()
