"""
Unit tests for error message sanitization (_sanitize_error_message).

Tests the _sanitize_error_message() utility in NB_Helper_Functions_3, which
redacts common secret patterns (Bearer tokens, connection strings, SAS
signatures, JWTs, ODBC credentials) and truncates long messages before they
are persisted to Activity_Run_Logs or printed to stdout.

Functions Tested:
- _sanitize_error_message(error_text, max_length=4000)

NO MOCKS - All tests call the actual function with real string inputs.

Setup Instructions:
1. Run this in a Microsoft Fabric notebook
2. First cell: %run path/to/NB_Helper_Functions_3
3. Second cell: %run path/to/this/test/file
4. Third cell: unittest.main(argv=[''], exit=False, verbosity=2)

Author: Test Suite
Date: March 7, 2026
Version: 1.0
"""

import unittest


class TestErrorSanitization(unittest.TestCase):
    """Test suite for _sanitize_error_message() secret redaction and truncation."""

    # =========================================================================
    # Bearer / Basic token redaction
    # =========================================================================

    def test_sanitize_error_message_redacts_bearer_token(self):
        """Bearer tokens in error messages are replaced with [REDACTED]."""
        raw = "HTTP 401 Unauthorized: Bearer eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.payload.sig - request failed"
        result = _sanitize_error_message(raw)
        self.assertIn("Bearer [REDACTED]", result)
        self.assertNotIn("eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9", result)

    def test_sanitize_error_message_redacts_basic_auth(self):
        """Basic auth headers in error messages are replaced with [REDACTED]."""
        raw = "Authentication failed: Basic dXNlcjpwYXNzd29yZA== for endpoint /api/data"
        result = _sanitize_error_message(raw)
        self.assertIn("Basic [REDACTED]", result)
        self.assertNotIn("dXNlcjpwYXNzd29yZA==", result)

    # =========================================================================
    # Connection string / key=value secret redaction
    # =========================================================================

    def test_sanitize_error_message_redacts_password_in_connection_string(self):
        """Password values in ODBC/connection strings are replaced with [REDACTED]."""
        raw = "pyodbc.OperationalError: [08001] SERVER=myserver.database.windows.net;UID=admin;PWD=SuperSecret123;DATABASE=mydb"
        result = _sanitize_error_message(raw)
        self.assertIn("PWD=[REDACTED]", result)
        self.assertNotIn("SuperSecret123", result)
        # Non-secret parts preserved
        self.assertIn("SERVER=myserver.database.windows.net", result)
        self.assertIn("DATABASE=mydb", result)

    def test_sanitize_error_message_redacts_generic_password_equals(self):
        """Generic password=value patterns are redacted."""
        raw = "Connection failed: password=MyS3cret;host=db.example.com"
        result = _sanitize_error_message(raw)
        self.assertIn("password=[REDACTED]", result)
        self.assertNotIn("MyS3cret", result)
        self.assertIn("host=db.example.com", result)

    def test_sanitize_error_message_redacts_odbc_uid_and_pwd(self):
        """UID and PWD in ODBC connection strings are both redacted."""
        raw = "UID=sa;PWD=p@ssw0rd;SERVER=sql01"
        result = _sanitize_error_message(raw)
        self.assertIn("UID=[REDACTED]", result)
        self.assertIn("PWD=[REDACTED]", result)
        self.assertNotIn("p@ssw0rd", result)

    def test_sanitize_error_message_redacts_access_token_key(self):
        """Access_Token=... values are redacted."""
        raw = "Failed auth: Access_Token=abc123def456; endpoint unreachable"
        result = _sanitize_error_message(raw)
        self.assertIn("Access_Token=[REDACTED]", result)
        self.assertNotIn("abc123def456", result)

    def test_sanitize_error_message_redacts_client_secret(self):
        """client_secret=... values are redacted."""
        raw = "OAuth error: client_secret=xYz789!@# - token refresh failed"
        result = _sanitize_error_message(raw)
        self.assertIn("client_secret=[REDACTED]", result)
        self.assertNotIn("xYz789!@#", result)

    def test_sanitize_error_message_redacts_api_key(self):
        """api_key=... values are redacted."""
        raw = "Request rejected: api_key=sk-1234567890abcdef&format=json"
        result = _sanitize_error_message(raw)
        self.assertIn("api_key=[REDACTED]", result)
        self.assertNotIn("sk-1234567890abcdef", result)

    # =========================================================================
    # SAS token redaction
    # =========================================================================

    def test_sanitize_error_message_redacts_sas_signature(self):
        """SAS signature parameters in URLs are replaced with [REDACTED]."""
        raw = (
            "File not found: https://storage.blob.core.windows.net/container/file.parquet"
            "?sv=2021-06-08&ss=bfqt&srt=sco&sp=rwdlacupiytfx&se=2025-12-31&sig=abc123XYZ%2Bdef456"
        )
        result = _sanitize_error_message(raw)
        self.assertIn("sig=[REDACTED]", result)
        self.assertIn("sv=[REDACTED]", result)
        self.assertNotIn("abc123XYZ%2Bdef456", result)
        # Base URL is preserved
        self.assertIn("storage.blob.core.windows.net", result)

    # =========================================================================
    # JWT redaction
    # =========================================================================

    def test_sanitize_error_message_redacts_jwt(self):
        """Three-segment JWT tokens starting with eyJ are replaced with [JWT REDACTED]."""
        header = "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9"
        payload = "eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIn0"
        signature = "SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"
        jwt_token = f"{header}.{payload}.{signature}"
        raw = f"Token validation failed for: {jwt_token} at /api/data"
        result = _sanitize_error_message(raw)
        self.assertIn("[JWT REDACTED]", result)
        self.assertNotIn(header, result)
        self.assertNotIn(payload, result)

    # =========================================================================
    # Truncation
    # =========================================================================

    def test_sanitize_error_message_truncates_long_message(self):
        """Messages exceeding max_length are truncated with a descriptive suffix."""
        long_message = "E" * 10000
        result = _sanitize_error_message(long_message, max_length=4000)
        self.assertLessEqual(len(result), 4100)  # allow room for suffix
        self.assertIn("[truncated, 10000 chars total]", result)

    def test_sanitize_error_message_does_not_truncate_short_message(self):
        """Messages within max_length are returned unchanged (when no secrets present)."""
        short_message = "Table 'dbo.sales' not found in lakehouse."
        result = _sanitize_error_message(short_message, max_length=4000)
        self.assertEqual(result, short_message)

    def test_sanitize_error_message_truncates_at_custom_max_length(self):
        """Custom max_length values are respected."""
        message = "A" * 500
        result = _sanitize_error_message(message, max_length=100)
        self.assertLessEqual(len(result), 150)  # allow room for suffix
        self.assertIn("[truncated, 500 chars total]", result)

    def test_sanitize_error_message_returns_empty_string_for_zero_max_length(self):
        """A zero max_length returns an empty string for oversized messages."""
        result = _sanitize_error_message("A" * 10, max_length=0)
        self.assertEqual(result, "")

    def test_sanitize_error_message_handles_tiny_max_length_with_shortened_suffix(self):
        """Very small max_length values return a shortened truncation suffix."""
        result = _sanitize_error_message("A" * 500, max_length=10)
        self.assertEqual(result, " ... [trun")

    def test_sanitize_error_message_raises_for_negative_max_length(self):
        """Negative max_length values fail fast with a clear error."""
        with self.assertRaises(ValueError):
            _sanitize_error_message("A" * 10, max_length=-1)

    # =========================================================================
    # Passthrough for clean messages
    # =========================================================================

    def test_sanitize_error_message_preserves_normal_error(self):
        """Error messages without secrets pass through unchanged."""
        error_msg = "Table not found: reserved_for_testing.my_table"
        result = _sanitize_error_message(error_msg)
        self.assertEqual(result, error_msg)

    def test_sanitize_error_message_preserves_spark_errors(self):
        """Typical Spark errors without secrets pass through unchanged."""
        error_msg = (
            "AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view "
            "`bronze`.`dbo`.`orders` cannot be found."
        )
        result = _sanitize_error_message(error_msg)
        self.assertEqual(result, error_msg)

    # =========================================================================
    # Edge cases
    # =========================================================================

    def test_sanitize_error_message_handles_empty_string(self):
        """Empty string returns empty string."""
        result = _sanitize_error_message("")
        self.assertEqual(result, "")

    def test_sanitize_error_message_handles_none(self):
        """None input returns None."""
        result = _sanitize_error_message(None)
        self.assertIsNone(result)

    def test_sanitize_error_message_handles_multiple_secrets(self):
        """Multiple different secret types in one message are all redacted."""
        raw = (
            "Auth failed: Bearer eyToken123XYZ with "
            "connection password=secret123;host=db "
            "and SAS ?sig=abc123&sv=2021-06-08"
        )
        result = _sanitize_error_message(raw)
        self.assertIn("Bearer [REDACTED]", result)
        self.assertIn("password=[REDACTED]", result)
        self.assertIn("sig=[REDACTED]", result)
        self.assertNotIn("secret123", result)
        self.assertNotIn("abc123", result)

    def test_sanitize_error_message_preserves_step_prefix(self):
        """When error text includes a step prefix, the prefix is preserved."""
        raw = "[Step 4: Parse Configuration] Connection failed: password=abc123"
        result = _sanitize_error_message(raw)
        self.assertIn("[Step 4: Parse Configuration]", result)
        self.assertIn("password=[REDACTED]", result)
        self.assertNotIn("abc123", result)

    def test_sanitize_error_message_case_insensitive(self):
        """Secret patterns are matched case-insensitively."""
        raw = "Error: PASSWORD=secret123; Token=abc456; BEARER abcdef"
        result = _sanitize_error_message(raw)
        self.assertNotIn("secret123", result)
        self.assertNotIn("abc456", result)
        self.assertIn("[REDACTED]", result)

    def test_sanitize_error_message_redacts_secrets_then_truncates(self):
        """Secrets are redacted before truncation — no leaked fragments in suffix."""
        # Build a message where the secret is near the truncation boundary
        prefix = "X" * 3950
        secret_part = " password=TopSecret123"
        raw = prefix + secret_part
        result = _sanitize_error_message(raw, max_length=4000)
        self.assertNotIn("TopSecret123", result)
