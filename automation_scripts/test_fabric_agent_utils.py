from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import patch


SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import fabric_agent_utils as utils


class FakeAccessToken:
    def __init__(self, token: str, expires_on: float) -> None:
        self.token = token
        self.expires_on = expires_on


class FakeCredential:
    def __init__(self, tokens: list[FakeAccessToken]) -> None:
        self._tokens = iter(tokens)
        self.call_count = 0

    def get_token(self, resource: str) -> FakeAccessToken:
        self.call_count += 1
        self.last_resource = resource
        return next(self._tokens)


class FakeCursor:
    def __init__(self, rows_by_query: dict[str, tuple[list[str], list[tuple[object, ...]]] | dict[str, object]]) -> None:
        self._rows_by_query = rows_by_query
        self.description = None
        self._active_rows: list[tuple[object, ...]] = []
        self._pending_result_sets = 0
        self.nextset_call_count = 0

    def execute(self, query: str) -> None:
        result = self._rows_by_query[query]
        if isinstance(result, dict):
            columns = result["columns"]
            rows = result["rows"]
            self._pending_result_sets = int(result.get("extra_result_sets", 0))
        else:
            columns, rows = result
            self._pending_result_sets = 0
        self.description = [(column,) for column in columns]
        self._active_rows = rows

    def fetchall(self) -> list[tuple[object, ...]]:
        return list(self._active_rows)

    def nextset(self) -> bool:
        self.nextset_call_count += 1
        self.description = None
        self._active_rows = []
        if self._pending_result_sets > 0:
            self._pending_result_sets -= 1
            return True
        return False


class FakeConnection:
    def __init__(self, rows_by_query: dict[str, tuple[list[str], list[tuple[object, ...]]] | dict[str, object]]) -> None:
        self._cursor = FakeCursor(rows_by_query)
        self.closed = False

    def cursor(self) -> FakeCursor:
        return self._cursor

    def close(self) -> None:
        self.closed = True


class FabricAgentUtilsTests(unittest.TestCase):
    def setUp(self) -> None:
        utils._SQL_CREDENTIAL = None
        utils._SQL_ACCESS_TOKEN_CACHE["token"] = None
        utils._SQL_ACCESS_TOKEN_CACHE["expires_on"] = 0.0

    def tearDown(self) -> None:
        utils._SQL_CREDENTIAL = None
        utils._SQL_ACCESS_TOKEN_CACHE["token"] = None
        utils._SQL_ACCESS_TOKEN_CACHE["expires_on"] = 0.0

    def test_reuses_cached_sql_access_token_until_safety_window(self) -> None:
        fake_credential = FakeCredential([
            FakeAccessToken("token-one", expires_on=4600.0),
        ])

        with patch.object(utils, "DefaultAzureCredential", return_value=fake_credential), patch.object(
            utils.time, "time", return_value=1000.0
        ):
            first = utils.get_sql_access_token()
            second = utils.get_sql_access_token()

        self.assertEqual(first, "token-one")
        self.assertEqual(second, "token-one")
        self.assertEqual(fake_credential.call_count, 1)
        self.assertEqual(fake_credential.last_resource, utils.SQL_RESOURCE)

    def test_refreshes_sql_access_token_inside_safety_window(self) -> None:
        fake_credential = FakeCredential(
            [
                FakeAccessToken("token-one", expires_on=1500.0),
                FakeAccessToken("token-two", expires_on=2100.0),
            ]
        )

        with patch.object(utils, "DefaultAzureCredential", return_value=fake_credential), patch.object(
            utils.time, "time", side_effect=[1000.0, 1250.0]
        ):
            first = utils.get_sql_access_token()
            second = utils.get_sql_access_token()

        self.assertEqual(first, "token-one")
        self.assertEqual(second, "token-two")
        self.assertEqual(fake_credential.call_count, 2)

    def test_execute_sql_queries_reuses_single_connection_for_batch(self) -> None:
        query_rows = {
            "SELECT 1 AS One": (["One"], [(1,)]),
            "SELECT 2 AS Two": (["Two"], [(2,)]),
        }
        fake_connection = FakeConnection(query_rows)

        with patch.object(utils, "get_sql_access_token", return_value="token-one"), patch.object(
            utils.pyodbc, "connect", return_value=fake_connection
        ) as connect_mock:
            results = utils.execute_sql_queries(
                "endpoint.fabric.microsoft.com",
                "bronze",
                [("First", "SELECT 1 AS One"), ("Second", "SELECT 2 AS Two")],
            )

        self.assertEqual(connect_mock.call_count, 1)
        self.assertTrue(fake_connection.closed)
        self.assertEqual(results["First"].rows, [{"One": 1}])
        self.assertEqual(results["Second"].rows, [{"Two": 2}])

    def test_execute_sql_queries_drains_extra_result_sets(self) -> None:
        query_rows = {
            "SELECT 1 AS One": {"columns": ["One"], "rows": [(1,)], "extra_result_sets": 1},
            "SELECT 2 AS Two": {"columns": ["Two"], "rows": [(2,)], "extra_result_sets": 2},
        }
        fake_connection = FakeConnection(query_rows)

        with patch.object(utils, "get_sql_access_token", return_value="token-one"), patch.object(
            utils.pyodbc, "connect", return_value=fake_connection
        ):
            results = utils.execute_sql_queries(
                "endpoint.fabric.microsoft.com",
                "bronze",
                [("First", "SELECT 1 AS One"), ("Second", "SELECT 2 AS Two")],
            )

        self.assertEqual(results["First"].rows, [{"One": 1}])
        self.assertEqual(results["Second"].rows, [{"Two": 2}])
        self.assertGreaterEqual(fake_connection._cursor.nextset_call_count, 5)

    def test_resolve_table_id_from_metadata_accepts_unqualified_name(self) -> None:
        repo_root = SCRIPT_DIR.parent
        table_id = utils.resolve_table_id_from_metadata(repo_root, "dev", "oracle_customers", "silver")

        self.assertEqual(table_id, 15)

    def test_resolve_table_id_from_metadata_accepts_schema_qualified_name(self) -> None:
        repo_root = SCRIPT_DIR.parent
        table_id = utils.resolve_table_id_from_metadata(repo_root, "dev", "dbo.oracle_customers", "silver")

        self.assertEqual(table_id, 15)

    def test_resolve_datastore_endpoint_uses_resolved_table_id(self) -> None:
        repo_root = SCRIPT_DIR.parent
        resolution = utils.resolve_datastore_endpoint(
            source_directory=repo_root,
            git_folder_name="dev",
            environment="DEV",
            table_id=15,
            datastore_name=None,
        )

        self.assertEqual(resolution.datastore_name, "silver")
        self.assertEqual(resolution.target_entity, "dbo.oracle_customers")


if __name__ == "__main__":
    unittest.main()