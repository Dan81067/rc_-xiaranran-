from __future__ import annotations

import unittest
from unittest.mock import patch

from notification_service.validation import ValidationError, validate_headers, validate_target


class ValidationTests(unittest.TestCase):
    def test_hop_by_hop_and_host_headers_are_rejected(self) -> None:
        for name in ("Host", "Connection", "Content-Length", "Transfer-Encoding", "X-Notification-Id"):
            with self.subTest(name=name), self.assertRaises(ValidationError):
                validate_headers({name: "value"})

    def test_headers_rejected_if_stdlib_cannot_encode_them_safely(self) -> None:
        for headers in ({"bad name": "value"}, {"X-Name": "snowman: ☃"}):
            with self.subTest(headers=headers), self.assertRaises(ValidationError):
                validate_headers(headers)

    @patch("notification_service.validation.socket.getaddrinfo")
    def test_private_target_is_rejected(self, getaddrinfo) -> None:
        getaddrinfo.return_value = [(2, 1, 6, "", ("127.0.0.1", 443))]
        with self.assertRaisesRegex(ValidationError, "private or reserved"):
            validate_target("https://internal.example/hook", allow_http=False, allow_private=False)

    def test_credentials_and_fragments_are_rejected(self) -> None:
        for url in ("https://user:pass@example.com/hook", "https://example.com/hook#secret"):
            with self.subTest(url=url), self.assertRaises(ValidationError):
                validate_target(url, allow_http=False, allow_private=True)


if __name__ == "__main__":
    unittest.main()
