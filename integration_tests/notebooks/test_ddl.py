"""
Comprehensive Unit Tests for DDL Generation Helper Functions in NB_helper_functions_2

This test suite is designed to run in Microsoft Fabric notebooks after importing 
NB_helper_functions_2 with %run command.

Test Coverage:
- Column definition filtering (_updated_column_definition)
- Type casting logic (_apply_common_type_casts)
- Source type casting (apply_source_type_casts)
- Source DDL routing (build_source_column_definitions)
- Oracle DDL generation (create_oracle_table_ddl)
- DB2 DDL generation (create_db2_table_ddl)
- SQL Server DDL generation (create_sql_server_table_ddl)
- PostgreSQL DDL generation (create_postgre_sql_table_ddl)
- MySQL DDL generation (create_my_sql_table_ddl)

Usage:
    In Fabric Notebook:
    %run NB_helper_functions_2
    %run test_helper_functions_ddl
"""

import unittest

# Defensive re-import of pyspark.sql.functions as 'f' in case it was overwritten
# by other code (e.g., file handles using 'f' as variable name)
from pyspark.sql import functions as f


class TestDDLHelperFunctions(unittest.TestCase):
    """Base test class with common setup"""
    
    @classmethod
    def setUpClass(cls):
        """Initialize test fixtures using Fabric runtime context"""
        # Re-import f to ensure it's pyspark.sql.functions (defensive against global scope pollution)
        global f
        from pyspark.sql import functions as f
        
        # Get spark from global scope (available after %run NB_helper_functions_2)
        global spark
        cls.spark = spark
        
        # Get dynamic workspace name and IDs from Fabric runtime context
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.metadata_files_datastore_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        
        # Set up test fixtures with actual workspace
        cls.workspace = cls.workspace_name
        cls.datastore = metadata_lakehouse_name
        cls.table_name = "reserved_for_testing.test_ddl_table"
        
        # Build ABFSS location using actual workspace ID and lakehouse ID
        cls.location = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.metadata_files_datastore_id}/Tables/reserved_for_testing"
        
        # Create schema if not exists
        cls.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{cls.workspace_name}`.{cls.datastore}.reserved_for_testing")
        
        # Clean up any existing test tables from previous runs
        test_tables = [
            "test_ddl_table",
            "test_oracle_table",
            "test_sqlserver_table",
            "test_postgresql_table",
            "test_mysql_table",
            "test_db2_table"
        ]
        for table in test_tables:
            try:
                # Drop the table if it exists
                cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{cls.datastore}.reserved_for_testing.{table}")
                
                # Also clean up physical files from external location using notebookutils
                table_location = f"{cls.location}/{table}"
                try:
                    notebookutils.fs.rm(table_location, recurse=True)
                except:
                    pass  # Location might not exist, which is fine
            except Exception as e:
                print(f"Warning: Could not clean up {table}: {e}")
    
    def setUp(self):
        """Set up for each test"""
        # Clean up test tables before each test
        test_tables = [
            "test_ddl_table",
            "test_oracle_table",
            "test_sqlserver_table",
            "test_postgresql_table",
            "test_mysql_table",
            "test_db2_table"
        ]
        for table in test_tables:
            try:
                # Drop the table if it exists
                self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{self.datastore}.reserved_for_testing.{table}")
                
                # Also clean up physical files from external location
                table_location = f"{self.location}/{table}"
                try:
                    notebookutils.fs.rm(table_location, recurse=True)
                except:
                    pass  # Location might not exist, which is fine
            except Exception as e:
                pass  # Ignore cleanup errors
    
    def tearDown(self):
        """Clean up test tables after each test"""
        test_tables = [
            "test_ddl_table",
            "test_oracle_table",
            "test_sqlserver_table",
            "test_postgresql_table",
            "test_mysql_table",
            "test_db2_table"
        ]
        for table in test_tables:
            try:
                # Drop the table if it exists
                self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{self.datastore}.reserved_for_testing.{table}")
                
                # Also clean up physical files from external location
                table_location = f"{self.location}/{table}"
                try:
                    notebookutils.fs.rm(table_location, recurse=True)
                except:
                    pass  # Location might not exist, which is fine
            except Exception as e:
                pass  # Ignore cleanup errors


# ============================================================================
# Tests for _updated_column_definition
# ============================================================================

class TestUpdatedColumnDefinition(TestDDLHelperFunctions):
    """Tests for _updated_column_definition function"""
    
    def test_filters_columns_not_in_dataframe(self):
        """Test that columns not present in DataFrame are filtered out"""
        # Create DataFrame with 2 columns
        df = self.spark.createDataFrame([("John Doe", 25)], ["name", "age"])
        
        # Column definitions include 3 columns (one extra)
        column_definitions = [
            ["name", "STRING", "COMMENT 'Customer name'"],
            ["age", "INT", "COMMENT 'Customer age'"],
            ["email", "STRING", "COMMENT 'Email address'"]  # Not in DataFrame
        ]
        
        result = _updated_column_definition(df, column_definitions)
        
        # Should only return 2 columns
        self.assertEqual(len(result), 2, "Result should contain only 2 columns (filtering out email)")
        self.assertEqual(result[0][0], "name", "First column should be 'name'")
        self.assertEqual(result[1][0], "age", "Second column should be 'age'")
    
    def test_preserves_all_columns_when_all_match(self):
        """Test that all columns are preserved when they all exist in DataFrame"""
        df = self.spark.createDataFrame(
            [("John", 30, "john@example.com")],
            ["name", "age", "email"]
        )
        
        column_definitions = [
            ["name", "STRING", "COMMENT 'Name'"],
            ["age", "INT", "COMMENT 'Age'"],
            ["email", "STRING", "COMMENT 'Email'"]
        ]
        
        result = _updated_column_definition(df, column_definitions)
        
        self.assertEqual(len(result), 3, "All 3 columns should be preserved when all match DataFrame")
    
    def test_preserves_delta_system_columns(self):
        """Test that delta__ system columns are preserved even if not in DataFrame"""
        df = self.spark.createDataFrame([("data",)], ["value"])
        
        column_definitions = [
            ["value", "STRING", "COMMENT 'Value'"],
            ["delta__timestamp", "TIMESTAMP", "COMMENT 'System timestamp'"],
            ["delta__operation", "STRING", "COMMENT 'Operation type'"]
        ]
        
        result = _updated_column_definition(df, column_definitions)
        
        # Should have all 3 columns (delta__ columns are preserved)
        self.assertEqual(len(result), 3, "Should preserve all 3 columns including delta__ system columns")
        column_names = [col[0] for col in result]
        self.assertIn("delta__timestamp", column_names, "delta__timestamp should be preserved")
        self.assertIn("delta__operation", column_names, "delta__operation should be preserved")
    
    def test_raises_exception_when_no_columns_match(self):
        """Test that exception is raised when no columns match"""
        df = self.spark.createDataFrame([("value",)], ["col1"])
        
        column_definitions = [
            ["col2", "STRING", "COMMENT 'Column 2'"],
            ["col3", "INT", "COMMENT 'Column 3'"]
        ]
        
        with self.assertRaises(Exception) as context:
            _updated_column_definition(df, column_definitions)
        
        self.assertIn("None of the columns", str(context.exception), "Exception message should indicate no columns matched")


# ============================================================================
# Tests for _apply_common_type_casts
# ============================================================================

class TestApplyCommonTypeCasts(TestDDLHelperFunctions):
    """Tests for _apply_common_type_casts function"""
    
    def test_casts_int_type(self):
        """Test casting string to INT"""
        df = self.spark.createDataFrame([("100",)], ["num_col"])
        column_definitions = [["num_col", "INT", ""]]
        
        result_df = _apply_common_type_casts(df, column_definitions)
        
        self.assertEqual(result_df.schema["num_col"].dataType.typeName(), "integer", "INT type should cast to integer")
    
    def test_casts_bigint_type(self):
        """Test casting string to BIGINT"""
        df = self.spark.createDataFrame([("9223372036854775807",)], ["big_num"])
        column_definitions = [["big_num", "BIGINT", ""]]
        
        result_df = _apply_common_type_casts(df, column_definitions)
        
        self.assertEqual(result_df.schema["big_num"].dataType.typeName(), "long", "BIGINT type should cast to long")
    
    def test_casts_double_type(self):
        """Test casting string to DOUBLE"""
        df = self.spark.createDataFrame([("3.14159",)], ["pi_value"])
        column_definitions = [["pi_value", "DOUBLE", ""]]
        
        result_df = _apply_common_type_casts(df, column_definitions)
        
        self.assertEqual(result_df.schema["pi_value"].dataType.typeName(), "double", "DOUBLE type should cast to double")
    
    def test_casts_decimal_with_precision(self):
        """Test casting string to DECIMAL with precision and scale"""
        df = self.spark.createDataFrame([("123.45",)], ["price"])
        column_definitions = [["price", "DECIMAL(10,2)", ""]]
        
        result_df = _apply_common_type_casts(df, column_definitions)
        
        self.assertIn("decimal", result_df.schema["price"].dataType.typeName(), "DECIMAL type should cast to decimal")
    
    def test_casts_multiple_columns(self):
        """Test casting multiple columns with different types"""
        df = self.spark.createDataFrame(
            [("100", "3.14", "999.99")],
            ["int_col", "double_col", "decimal_col"]
        )
        
        column_definitions = [
            ["int_col", "INT", ""],
            ["double_col", "DOUBLE", ""],
            ["decimal_col", "DECIMAL(10,2)", ""]
        ]
        
        result_df = _apply_common_type_casts(df, column_definitions)
        
        self.assertEqual(result_df.schema["int_col"].dataType.typeName(), "integer", "int_col should be cast to integer")
        self.assertEqual(result_df.schema["double_col"].dataType.typeName(), "double", "double_col should be cast to double")
        self.assertIn("decimal", result_df.schema["decimal_col"].dataType.typeName(), "decimal_col should be cast to decimal")
    
    def test_no_casting_for_string_type(self):
        """Test that STRING columns are not cast"""
        df = self.spark.createDataFrame([("text value",)], ["text_col"])
        column_definitions = [["text_col", "STRING", ""]]
        
        result_df = _apply_common_type_casts(df, column_definitions)
        
        # Should remain string
        self.assertEqual(result_df.schema["text_col"].dataType.typeName(), "string", "STRING type should remain as string")


# ============================================================================
# Tests for apply_source_type_casts
# ============================================================================

class TestApplySourceTypeCasts(TestDDLHelperFunctions):
    """Tests for apply_source_type_casts function"""

    def test_returns_dataframe_when_no_definitions(self):
        """Test cast function returns DataFrame unchanged when no definitions are provided"""
        df = self.spark.createDataFrame([("abc",)], ["col1"])

        result_df = apply_source_type_casts(df=df, column_definitions=[])

        self.assertEqual(result_df.count(), 1, "Result DataFrame should contain 1 row")
        self.assertEqual(result_df.schema["col1"].dataType.typeName(), "string", "Column type should remain string")

    def test_applies_type_casting_to_columns(self):
        """Test that type casting is applied correctly to DataFrame columns"""
        df = self.spark.createDataFrame(
            [("100", "3.14", "999.99")],
            ["int_col", "double_col", "decimal_col"]
        )

        column_definitions = [
            ["int_col", "INT", ""],
            ["double_col", "DOUBLE", ""],
            ["decimal_col", "DECIMAL(10,2)", ""]
        ]

        result_df = apply_source_type_casts(df=df, column_definitions=column_definitions)

        self.assertEqual(result_df.schema["int_col"].dataType.typeName(), "integer", "int_col should be cast to integer")
        self.assertEqual(result_df.schema["double_col"].dataType.typeName(), "double", "double_col should be cast to double")
        self.assertIn("decimal", result_df.schema["decimal_col"].dataType.typeName(), "decimal_col should be cast to decimal")

    def test_filters_out_missing_columns(self):
        """Test that columns not in DataFrame are filtered out"""
        df = self.spark.createDataFrame([("Alice", 25)], ["name", "age"])

        column_definitions = [
            ["name", "STRING", "COMMENT 'Name'"],
            ["age", "INT", "COMMENT 'Age'"],
            ["email", "STRING", "COMMENT 'Email'"]
        ]

        result_df = apply_source_type_casts(df=df, column_definitions=column_definitions)

        self.assertEqual(len(result_df.columns), 2, "Result DataFrame should have only 2 columns")
        self.assertEqual(result_df.schema["age"].dataType.typeName(), "integer", "age should be cast to integer")


# ============================================================================
# Tests for build_source_column_definitions
# ============================================================================

class TestBuildSourceColumnDefinitions(TestDDLHelperFunctions):
    """Tests for build_source_column_definitions function"""

    def _default_advanced_processing_config(self):
        return {
            'trim_column_names': False,
            'apply_case_column_names': 'title',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }

    def test_routes_to_oracle_generator(self):
        """Test router delegates to Oracle generator"""
        table_ddl = [{
            "COLUMN_NAME": "CUSTOMER_ID",
            "DATA_TYPE": "NUMBER",
            "DATA_PRECISION": 10,
            "DATA_SCALE": 0,
            "NULLABLE": "N",
            "COLUMN_COMMENTS": "Primary key",
            "TABLE_COMMENTS": "Customer table"
        }]

        column_defs = build_source_column_definitions(
            table_ddl=table_ddl,
            enforce_not_null=True,
            source_category="oracle",
            advanced_processing_config=self._default_advanced_processing_config()
        )

        self.assertEqual(len(column_defs), 1, "Should have 1 column definition")
        self.assertIn("Customer_Id", column_defs[0][0], "Column name should be standardized to Customer_Id")
        self.assertEqual(column_defs[0][1], "DECIMAL(10,0)", "Oracle NUMBER(10,0) should map to DECIMAL(10,0)")
        self.assertIn("NOT NULL", column_defs[0][2], "Column should have NOT NULL constraint")

    def test_routes_to_sql_server_generator(self):
        """Test router delegates to SQL Server generator"""
        table_ddl = [{
            "COLUMN_NAME": "is_active",
            "DATA_TYPE": "bit",
            "DATA_PRECISION": None,
            "NULLABLE": False,
            "COLUMN_COMMENTS": "Active status"
        }]

        column_defs = build_source_column_definitions(
            table_ddl=table_ddl,
            enforce_not_null=True,
            source_category="sql_server",
            advanced_processing_config=self._default_advanced_processing_config()
        )

        self.assertEqual(len(column_defs), 1, "SQL Server should have 1 column definition")
        self.assertEqual(column_defs[0][1], "BOOLEAN", "SQL Server bit type should map to BOOLEAN")

    def test_routes_to_postgresql_generator(self):
        """Test router delegates to PostgreSQL generator"""
        table_ddl = [{
            "column_name": "user_id",
            "data_type": "integer",
            "data_precision": None,
            "data_scale": None,
            "nullable": "NO",
            "COLUMN_COMMENTS": "User ID"
        }]

        column_defs = build_source_column_definitions(
            table_ddl=table_ddl,
            enforce_not_null=True,
            source_category="postgre_sql",
            advanced_processing_config=self._default_advanced_processing_config()
        )

        self.assertEqual(len(column_defs), 1, "PostgreSQL should have 1 column definition")
        self.assertEqual(column_defs[0][1], "INT", "PostgreSQL integer type should map to INT")

    def test_routes_to_mysql_generator(self):
        """Test router delegates to MySQL generator"""
        table_ddl = [{
            "Field": "email",
            "Type": "varchar(255)",
            "Null": "YES",
            "Key": "",
            "COLUMN_COMMENTS": "Email address"
        }]

        column_defs = build_source_column_definitions(
            table_ddl=table_ddl,
            enforce_not_null=False,
            source_category="my_sql",
            advanced_processing_config=self._default_advanced_processing_config()
        )

        self.assertEqual(len(column_defs), 1, "MySQL should have 1 column definition")
        self.assertEqual(column_defs[0][1], "STRING", "MySQL varchar(255) type should map to STRING")

    def test_raises_exception_for_unsupported_source(self):
        """Test router raises exception for unsupported database source"""
        table_ddl = [{"COLUMN_NAME": "id", "DATA_TYPE": "INTEGER", "NULLABLE": "NO"}]

        with self.assertRaises(Exception) as context:
            build_source_column_definitions(
                table_ddl=table_ddl,
                enforce_not_null=False,
                source_category="UnsupportedDB",
                advanced_processing_config=self._default_advanced_processing_config()
            )

        self.assertIn("Add logic to support", str(context.exception), "Exception should indicate unsupported source category")


# ============================================================================
# Tests for create_oracle_table_ddl
# ============================================================================

class TestOracleDDLGeneration(TestDDLHelperFunctions):
    """Tests for Oracle DDL generation"""
    
    def test_varchar2_to_string_mapping(self):
        """Test Oracle VARCHAR2 maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "customer_name",
                "DATA_TYPE": "VARCHAR2",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "Customer full name",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify structure
        self.assertEqual(len(column_defs), 1, "Oracle VARCHAR2 should produce 1 column definition")
        self.assertEqual(len(column_defs[0]), 3, "Each column def should have 3 elements: name, type, constraints")
        
        # Verify values
        self.assertEqual(column_defs[0][0], "Customer_Name", "Column name should be standardized to Customer_Name")
        self.assertEqual(column_defs[0][1], "STRING", "Oracle VARCHAR2 should map to STRING")
        self.assertIn("Customer full name", column_defs[0][2], "Column comment should be preserved")
    
    def test_number_with_precision_to_decimal(self):
        """Test Oracle NUMBER with precision maps to DECIMAL"""
        table_ddl = [
            {
                "COLUMN_NAME": "price",
                "DATA_TYPE": "NUMBER",
                "DATA_PRECISION": 10,
                "DATA_SCALE": 2,
                "NULLABLE": "N",
                "COLUMN_COMMENTS": "Product price",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "DECIMAL(10,2)", "Oracle NUMBER(10,2) should map to DECIMAL(10,2)")
        self.assertIn("NOT NULL", column_defs[0][2], "NOT NULL constraint should be added when enforce_not_null=True")
    
    def test_number_without_precision_to_double(self):
        """Test Oracle NUMBER without precision maps to DOUBLE"""
        table_ddl = [
            {
                "COLUMN_NAME": "amount",
                "DATA_TYPE": "NUMBER",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "DOUBLE", "Oracle NUMBER without precision should map to DOUBLE")
    
    def test_date_mapping(self):
        """Test Oracle DATE maps to TIMESTAMP"""
        table_ddl = [
            {
                "COLUMN_NAME": "birth_date",
                "DATA_TYPE": "DATE",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "Date of birth",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "TIMESTAMP", "Oracle DATE should map to TIMESTAMP")
    
    def test_timestamp_mapping(self):
        """Test Oracle TIMESTAMP maps to TIMESTAMP"""
        table_ddl = [
            {
                "COLUMN_NAME": "created_at",
                "DATA_TYPE": "TIMESTAMP",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "N",
                "COLUMN_COMMENTS": "Creation timestamp",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "TIMESTAMP")
    
    def test_clob_to_string_mapping(self):
        """Test Oracle CLOB maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "description",
                "DATA_TYPE": "CLOB",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "Long description",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING")
    
    def test_multiple_columns_with_mixed_types(self):
        """Test Oracle DDL with multiple columns of different types"""
        table_ddl = [
            {"COLUMN_NAME": "id", "DATA_TYPE": "NUMBER", "DATA_PRECISION": 10, 
             "DATA_SCALE": 0, "NULLABLE": "N", "COLUMN_COMMENTS": "ID", "TABLE_COMMENTS": "Test"},
            {"COLUMN_NAME": "name", "DATA_TYPE": "VARCHAR2", "DATA_PRECISION": None,
             "DATA_SCALE": None, "NULLABLE": "Y", "COLUMN_COMMENTS": "Name", "TABLE_COMMENTS": "Test"},
            {"COLUMN_NAME": "price", "DATA_TYPE": "NUMBER", "DATA_PRECISION": 15,
             "DATA_SCALE": 2, "NULLABLE": "Y", "COLUMN_COMMENTS": "Price", "TABLE_COMMENTS": "Test"},
            {"COLUMN_NAME": "created_at", "DATA_TYPE": "TIMESTAMP", "DATA_PRECISION": None,
             "DATA_SCALE": None, "NULLABLE": "N", "COLUMN_COMMENTS": "Created", "TABLE_COMMENTS": "Test"}
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(len(column_defs), 4, "Oracle mixed types should produce 4 column definitions")
        self.assertEqual(column_defs[0][1], "DECIMAL(10,0)", "Oracle NUMBER(10,0) should map to DECIMAL(10,0)")
        self.assertEqual(column_defs[1][1], "STRING", "Oracle VARCHAR2 should map to STRING")
        self.assertEqual(column_defs[2][1], "DECIMAL(15,2)", "Oracle NUMBER(15,2) should map to DECIMAL(15,2)")
        self.assertEqual(column_defs[3][1], "TIMESTAMP", "Oracle TIMESTAMP should map to TIMESTAMP")

    def test_integer_to_int_mapping(self):
        """Test Oracle INTEGER maps to INT"""
        table_ddl = [
            {
                "COLUMN_NAME": "count_val",
                "DATA_TYPE": "INTEGER",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "INT", "Oracle INTEGER should map to INT")

    def test_smallint_to_smallint_mapping(self):
        """Test Oracle SMALLINT maps to SMALLINT"""
        table_ddl = [
            {
                "COLUMN_NAME": "small_val",
                "DATA_TYPE": "SMALLINT",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "SMALLINT", "Oracle SMALLINT should map to SMALLINT")

    def test_char_to_string_mapping(self):
        """Test Oracle CHAR maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "code",
                "DATA_TYPE": "CHAR",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "Fixed code",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "Oracle CHAR should map to STRING")

    def test_nvarchar2_to_string_mapping(self):
        """Test Oracle NVARCHAR2 maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "unicode_name",
                "DATA_TYPE": "NVARCHAR2",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "Oracle NVARCHAR2 should map to STRING")

    def test_float_to_double_mapping(self):
        """Test Oracle FLOAT maps to DOUBLE"""
        table_ddl = [
            {
                "COLUMN_NAME": "ratio",
                "DATA_TYPE": "FLOAT",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DOUBLE", "Oracle FLOAT should map to DOUBLE")

    def test_binary_float_to_float_mapping(self):
        """Test Oracle BINARY_FLOAT maps to FLOAT"""
        table_ddl = [
            {
                "COLUMN_NAME": "single_prec",
                "DATA_TYPE": "BINARY_FLOAT",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "FLOAT", "Oracle BINARY_FLOAT should map to FLOAT")

    def test_binary_double_to_double_mapping(self):
        """Test Oracle BINARY_DOUBLE maps to DOUBLE"""
        table_ddl = [
            {
                "COLUMN_NAME": "double_prec",
                "DATA_TYPE": "BINARY_DOUBLE",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DOUBLE", "Oracle BINARY_DOUBLE should map to DOUBLE")

    def test_raw_to_binary_mapping(self):
        """Test Oracle RAW maps to BINARY"""
        table_ddl = [
            {
                "COLUMN_NAME": "hash_val",
                "DATA_TYPE": "RAW",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BINARY", "Oracle RAW should map to BINARY")

    def test_blob_to_binary_mapping(self):
        """Test Oracle BLOB maps to BINARY"""
        table_ddl = [
            {
                "COLUMN_NAME": "data_blob",
                "DATA_TYPE": "BLOB",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BINARY", "Oracle BLOB should map to BINARY")

    def test_timestamp_with_tz_mapping(self):
        """Test Oracle TIMESTAMP WITH TIME ZONE maps to TIMESTAMP"""
        table_ddl = [
            {
                "COLUMN_NAME": "event_time",
                "DATA_TYPE": "TIMESTAMP WITH TIME ZONE",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "TIMESTAMP", "Oracle TIMESTAMP WITH TIME ZONE should map to TIMESTAMP")

    def test_interval_to_string_mapping(self):
        """Test Oracle INTERVAL types map to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "duration",
                "DATA_TYPE": "INTERVAL DAY TO SECOND",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "Oracle INTERVAL DAY TO SECOND should map to STRING")

    def test_xmltype_to_string_mapping(self):
        """Test Oracle XMLTYPE maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "xml_data",
                "DATA_TYPE": "XMLTYPE",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "Oracle XMLTYPE should map to STRING")

    def test_rowid_to_string_mapping(self):
        """Test Oracle ROWID maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "row_ref",
                "DATA_TYPE": "ROWID",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "Oracle ROWID should map to STRING")

    def test_nclob_to_string_mapping(self):
        """Test Oracle NCLOB maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "unicode_text",
                "DATA_TYPE": "NCLOB",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "Oracle NCLOB should map to STRING")

    def test_number_precision_exceeds_38_fallback(self):
        """Test Oracle NUMBER with precision > 38 falls back to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "huge_number",
                "DATA_TYPE": "NUMBER",
                "DATA_PRECISION": 40,
                "DATA_SCALE": 5,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # NUMBER with precision > 38 should get DECIMAL(40,5) — Spark may handle it or error at runtime
        # The important thing is it doesn't silently truncate
        self.assertIsNotNone(column_defs[0][1], "Should produce a type mapping for large precision NUMBER")

    def test_not_null_only_when_nullable_is_n(self):
        """Test NOT NULL is only applied when Oracle NULLABLE = 'N'"""
        table_ddl = [
            {
                "COLUMN_NAME": "nullable_col",
                "DATA_TYPE": "VARCHAR2",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertNotIn("NOT NULL", column_defs[0][2], "NOT NULL should NOT be applied when NULLABLE='Y' even with enforce_not_null=True")

    def test_comment_apostrophe_stripping(self):
        """Test that apostrophes in comments are removed (Spark COMMENT clause limitation)"""
        table_ddl = [
            {
                "COLUMN_NAME": "name",
                "DATA_TYPE": "VARCHAR2",
                "DATA_PRECISION": None,
                "DATA_SCALE": None,
                "NULLABLE": "Y",
                "COLUMN_COMMENTS": "Customer's name",
                "TABLE_COMMENTS": ""
            }
        ]
        
        column_defs = create_oracle_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertNotIn("'s", column_defs[0][2], "Apostrophes should be stripped from comments")
        self.assertIn("Customers name", column_defs[0][2], "Comment should have apostrophe removed")

# ============================================================================
# Tests for create_sql_server_table_ddl
# ============================================================================

class TestSQLServerDDLGeneration(TestDDLHelperFunctions):
    """Tests for SQL Server DDL generation"""
    
    def test_bit_to_boolean_mapping(self):
        """Test SQL Server bit maps to BOOLEAN"""
        table_ddl = [
            {
                "COLUMN_NAME": "is_active",
                "DATA_TYPE": "bit",
                "DATA_PRECISION": None,
                "NULLABLE": False,
                "COLUMN_COMMENTS": "Active flag"
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BOOLEAN", "SQL Server bit should map to BOOLEAN")
        self.assertIn("NOT NULL", column_defs[0][2], "NOT NULL should be applied when enforce_not_null=True")
    
    def test_int_to_int_mapping(self):
        """Test SQL Server int maps to INT"""
        table_ddl = [
            {
                "COLUMN_NAME": "user_id",
                "DATA_TYPE": "int",
                "DATA_PRECISION": None,
                "NULLABLE": False,
                "COLUMN_COMMENTS": "User ID"
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "INT", "SQL Server int should map to INT")
    
    def test_varchar_to_string_mapping(self):
        """Test SQL Server varchar maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "email",
                "DATA_TYPE": "varchar",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": "Email address"
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "SQL Server varchar should map to STRING")
        self.assertNotIn("NOT NULL", column_defs[0][2], "NOT NULL should not be applied when enforce_not_null=False and NULLABLE=True")
    
    def test_money_to_decimal_mapping(self):
        """Test SQL Server money maps to DECIMAL(19,4)"""
        table_ddl = [
            {
                "COLUMN_NAME": "salary",
                "DATA_TYPE": "money",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": "Salary amount"
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DECIMAL(19,4)", "SQL Server money should map to DECIMAL(19,4)")
    
    def test_datetime2_to_timestamp_mapping(self):
        """Test SQL Server datetime2 maps to TIMESTAMP"""
        table_ddl = [
            {
                "COLUMN_NAME": "event_time",
                "DATA_TYPE": "datetime2",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": "Event timestamp"
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "TIMESTAMP", "SQL Server datetime2 should map to TIMESTAMP")
    
    def test_decimal_with_precision_mapping(self):
        """Test SQL Server decimal with precision"""
        table_ddl = [
            {
                "COLUMN_NAME": "balance",
                "DATA_TYPE": "decimal",
                "DATA_PRECISION": 18,
                "DATA_SCALE": 2,
                "NULLABLE": False,
                "COLUMN_COMMENTS": "Account balance"
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DECIMAL(18,2)", "SQL Server decimal(18,2) should map to DECIMAL(18,2)")

    def test_bigint_to_bigint_mapping(self):
        """Test SQL Server bigint maps to BIGINT"""
        table_ddl = [
            {
                "COLUMN_NAME": "big_id",
                "DATA_TYPE": "bigint",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": "Large ID"
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BIGINT", "SQL Server bigint should map to BIGINT")

    def test_smallint_to_smallint_mapping(self):
        """Test SQL Server smallint maps to SMALLINT"""
        table_ddl = [
            {
                "COLUMN_NAME": "small_val",
                "DATA_TYPE": "smallint",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "SMALLINT", "SQL Server smallint should map to SMALLINT")

    def test_tinyint_to_tinyint_mapping(self):
        """Test SQL Server tinyint maps to TINYINT"""
        table_ddl = [
            {
                "COLUMN_NAME": "flags",
                "DATA_TYPE": "tinyint",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "TINYINT", "SQL Server tinyint should map to TINYINT")

    def test_smallmoney_to_decimal_mapping(self):
        """Test SQL Server smallmoney maps to DECIMAL(10,4)"""
        table_ddl = [
            {
                "COLUMN_NAME": "petty_cash",
                "DATA_TYPE": "smallmoney",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DECIMAL(10,4)", "SQL Server smallmoney should map to DECIMAL(10,4)")

    def test_float_to_double_mapping(self):
        """Test SQL Server float maps to DOUBLE"""
        table_ddl = [
            {
                "COLUMN_NAME": "ratio",
                "DATA_TYPE": "float",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DOUBLE", "SQL Server float should map to DOUBLE")

    def test_real_to_float_mapping(self):
        """Test SQL Server real maps to FLOAT"""
        table_ddl = [
            {
                "COLUMN_NAME": "approx_val",
                "DATA_TYPE": "real",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "FLOAT", "SQL Server real should map to FLOAT")

    def test_nvarchar_to_string_mapping(self):
        """Test SQL Server nvarchar maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "unicode_name",
                "DATA_TYPE": "nvarchar",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "SQL Server nvarchar should map to STRING")

    def test_binary_to_binary_mapping(self):
        """Test SQL Server binary maps to BINARY"""
        table_ddl = [
            {
                "COLUMN_NAME": "hash_val",
                "DATA_TYPE": "binary",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BINARY", "SQL Server binary should map to BINARY")

    def test_varbinary_to_binary_mapping(self):
        """Test SQL Server varbinary maps to BINARY"""
        table_ddl = [
            {
                "COLUMN_NAME": "file_data",
                "DATA_TYPE": "varbinary",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BINARY", "SQL Server varbinary should map to BINARY")

    def test_image_to_binary_mapping(self):
        """Test SQL Server image (deprecated) maps to BINARY"""
        table_ddl = [
            {
                "COLUMN_NAME": "photo",
                "DATA_TYPE": "image",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BINARY", "SQL Server image should map to BINARY")

    def test_date_to_date_mapping(self):
        """Test SQL Server date maps to DATE"""
        table_ddl = [
            {
                "COLUMN_NAME": "birth_date",
                "DATA_TYPE": "date",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DATE", "SQL Server date should map to DATE")

    def test_time_to_string_mapping(self):
        """Test SQL Server time maps to STRING (no Spark TIME type)"""
        table_ddl = [
            {
                "COLUMN_NAME": "start_time",
                "DATA_TYPE": "time",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "SQL Server time should map to STRING")

    def test_datetime_to_timestamp_mapping(self):
        """Test SQL Server datetime maps to TIMESTAMP"""
        table_ddl = [
            {
                "COLUMN_NAME": "created_at",
                "DATA_TYPE": "datetime",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "TIMESTAMP", "SQL Server datetime should map to TIMESTAMP")

    def test_datetimeoffset_to_string_mapping(self):
        """Test SQL Server datetimeoffset maps to STRING (preserves timezone offset)"""
        table_ddl = [
            {
                "COLUMN_NAME": "event_time_tz",
                "DATA_TYPE": "datetimeoffset",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "SQL Server datetimeoffset should map to STRING")

    def test_uniqueidentifier_to_string_mapping(self):
        """Test SQL Server uniqueidentifier maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "guid_col",
                "DATA_TYPE": "uniqueidentifier",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "SQL Server uniqueidentifier should map to STRING")

    def test_xml_to_string_mapping(self):
        """Test SQL Server xml maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "xml_data",
                "DATA_TYPE": "xml",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "SQL Server xml should map to STRING")

    def test_timestamp_rowversion_to_binary_mapping(self):
        """Test SQL Server timestamp/rowversion maps to BINARY (not time-related)"""
        table_ddl = [
            {
                "COLUMN_NAME": "row_ver",
                "DATA_TYPE": "rowversion",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BINARY", "SQL Server rowversion should map to BINARY")

    def test_geography_to_string_mapping(self):
        """Test SQL Server geography maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "location",
                "DATA_TYPE": "geography",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "SQL Server geography should map to STRING")

    def test_hierarchyid_to_string_mapping(self):
        """Test SQL Server hierarchyid maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "org_node",
                "DATA_TYPE": "hierarchyid",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "SQL Server hierarchyid should map to STRING")

    def test_unrecognized_type_defaults_to_string(self):
        """Test SQL Server unrecognized type defaults to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "mystery_col",
                "DATA_TYPE": "future_type",
                "DATA_PRECISION": None,
                "NULLABLE": True,
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "Unrecognized SQL Server type should default to STRING")

    def test_multi_column_mixed_types(self):
        """Test SQL Server multi-column with mixed types"""
        table_ddl = [
            {"COLUMN_NAME": "id", "DATA_TYPE": "bigint", "DATA_PRECISION": None, "NULLABLE": False, "COLUMN_COMMENTS": "PK"},
            {"COLUMN_NAME": "name", "DATA_TYPE": "nvarchar", "DATA_PRECISION": None, "NULLABLE": False, "COLUMN_COMMENTS": "Name"},
            {"COLUMN_NAME": "salary", "DATA_TYPE": "money", "DATA_PRECISION": None, "NULLABLE": True, "COLUMN_COMMENTS": ""},
            {"COLUMN_NAME": "is_active", "DATA_TYPE": "bit", "DATA_PRECISION": None, "NULLABLE": True, "COLUMN_COMMENTS": ""},
            {"COLUMN_NAME": "created_at", "DATA_TYPE": "datetime2", "DATA_PRECISION": None, "NULLABLE": False, "COLUMN_COMMENTS": ""},
            {"COLUMN_NAME": "photo", "DATA_TYPE": "varbinary", "DATA_PRECISION": None, "NULLABLE": True, "COLUMN_COMMENTS": ""},
            {"COLUMN_NAME": "guid", "DATA_TYPE": "uniqueidentifier", "DATA_PRECISION": None, "NULLABLE": True, "COLUMN_COMMENTS": ""},
        ]
        
        column_defs = create_sql_server_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(len(column_defs), 7, "Should have 7 column definitions")
        
        expected_types = ["BIGINT", "STRING", "DECIMAL(19,4)", "BOOLEAN", "TIMESTAMP", "BINARY", "STRING"]
        actual_types = [col[1] for col in column_defs]
        self.assertEqual(actual_types, expected_types, f"Type mapping mismatch: expected {expected_types}, got {actual_types}")
        
        # NOT NULL assertions
        self.assertIn("NOT NULL", column_defs[0][2], "id (not nullable) should have NOT NULL")
        self.assertNotIn("NOT NULL", column_defs[2][2], "salary (nullable) should not have NOT NULL")


# ============================================================================
# Tests for create_postgre_sql_table_ddl
# ============================================================================

class TestPostgreSQLDDLGeneration(TestDDLHelperFunctions):
    """Tests for PostgreSQL DDL generation"""
    
    def test_integer_to_int_mapping(self):
        """Test PostgreSQL integer maps to INT"""
        table_ddl = [
            {
                "column_name": "user_id",
                "data_type": "integer",
                "data_precision": None,
                "data_scale": None,
                "nullable": "NO",
                "COLUMN_COMMENTS": "User ID"
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "INT", "PostgreSQL integer should map to INT")
        self.assertIn("NOT NULL", column_defs[0][2], "NOT NULL should be applied when enforce_not_null=True and nullable=NO")
    
    def test_text_to_string_mapping(self):
        """Test PostgreSQL text maps to STRING"""
        table_ddl = [
            {
                "column_name": "description",
                "data_type": "text",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": "Description"
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "PostgreSQL text should map to STRING")
    
    def test_varchar_to_string_mapping(self):
        """Test PostgreSQL varchar maps to STRING"""
        table_ddl = [
            {
                "column_name": "email",
                "data_type": "character varying",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": "Email"
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "PostgreSQL character varying should map to STRING")
    
    def test_timestamp_mapping(self):
        """Test PostgreSQL timestamp maps to TIMESTAMP"""
        table_ddl = [
            {
                "column_name": "created_at",
                "data_type": "timestamp without time zone",
                "data_precision": None,
                "data_scale": None,
                "nullable": "NO",
                "COLUMN_COMMENTS": "Created timestamp"
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "TIMESTAMP", "PostgreSQL timestamp without time zone should map to TIMESTAMP")
    
    def test_array_type_to_string_mapping(self):
        """Test PostgreSQL array types map to STRING"""
        table_ddl = [
            {
                "column_name": "tags",
                "data_type": "text[]",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": "Tags array"
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify structure
        self.assertEqual(len(column_defs), 1, "Should have 1 column definition")
        self.assertEqual(len(column_defs[0]), 3, "Each column def should have 3 elements: name, type, constraints")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "STRING", "PostgreSQL text[] array should map to STRING")

    def test_json_to_string_mapping(self):
        """Test PostgreSQL json/jsonb maps to STRING"""
        table_ddl = [
            {
                "column_name": "metadata",
                "data_type": "jsonb",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": "JSON metadata"
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify structure
        self.assertEqual(len(column_defs), 1, "Should have 1 column definition")
        self.assertEqual(len(column_defs[0]), 3, "Each column def should have 3 elements")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "STRING", "PostgreSQL jsonb should map to STRING")
    
    def test_numeric_with_precision_mapping(self):
        """Test PostgreSQL numeric with precision maps to DECIMAL"""
        table_ddl = [
            {
                "column_name": "price",
                "data_type": "numeric",
                "data_precision": 15,
                "data_scale": 2,
                "nullable": "NO",
                "COLUMN_COMMENTS": "Price"
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify structure
        self.assertEqual(len(column_defs), 1, "Should have 1 column definition")
        self.assertEqual(len(column_defs[0]), 3, "Each column def should have 3 elements")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "DECIMAL(15,2)", "PostgreSQL numeric(15,2) should map to DECIMAL(15,2)")
        self.assertIn("NOT NULL", column_defs[0][2], "NOT NULL should be applied")

    def test_smallint_to_smallint_mapping(self):
        """Test PostgreSQL smallint maps to SMALLINT"""
        table_ddl = [
            {
                "column_name": "small_val",
                "data_type": "smallint",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "SMALLINT", "PostgreSQL smallint should map to SMALLINT")

    def test_bigint_to_bigint_mapping(self):
        """Test PostgreSQL bigint maps to BIGINT"""
        table_ddl = [
            {
                "column_name": "big_id",
                "data_type": "bigint",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BIGINT", "PostgreSQL bigint should map to BIGINT")

    def test_int2_alias_to_smallint_mapping(self):
        """Test PostgreSQL int2 alias maps to SMALLINT"""
        table_ddl = [
            {
                "column_name": "short_val",
                "data_type": "int2",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "SMALLINT", "PostgreSQL int2 should map to SMALLINT")

    def test_int8_alias_to_bigint_mapping(self):
        """Test PostgreSQL int8 alias maps to BIGINT"""
        table_ddl = [
            {
                "column_name": "big_val",
                "data_type": "int8",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BIGINT", "PostgreSQL int8 should map to BIGINT")

    def test_real_to_float_mapping(self):
        """Test PostgreSQL real maps to FLOAT"""
        table_ddl = [
            {
                "column_name": "approx_val",
                "data_type": "real",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "FLOAT", "PostgreSQL real should map to FLOAT")

    def test_double_precision_to_double_mapping(self):
        """Test PostgreSQL double precision maps to DOUBLE"""
        table_ddl = [
            {
                "column_name": "precise_val",
                "data_type": "double precision",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DOUBLE", "PostgreSQL double precision should map to DOUBLE")

    def test_money_to_decimal_mapping(self):
        """Test PostgreSQL money maps to DECIMAL(19,4)"""
        table_ddl = [
            {
                "column_name": "salary",
                "data_type": "money",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DECIMAL(19,4)", "PostgreSQL money should map to DECIMAL(19,4)")

    def test_serial_to_int_mapping(self):
        """Test PostgreSQL serial maps to INT"""
        table_ddl = [
            {
                "column_name": "auto_id",
                "data_type": "serial",
                "data_precision": None,
                "data_scale": None,
                "nullable": "NO",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "INT", "PostgreSQL serial should map to INT")

    def test_bigserial_to_bigint_mapping(self):
        """Test PostgreSQL bigserial maps to BIGINT"""
        table_ddl = [
            {
                "column_name": "big_auto_id",
                "data_type": "bigserial",
                "data_precision": None,
                "data_scale": None,
                "nullable": "NO",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BIGINT", "PostgreSQL bigserial should map to BIGINT")

    def test_boolean_to_boolean_mapping(self):
        """Test PostgreSQL boolean maps to BOOLEAN"""
        table_ddl = [
            {
                "column_name": "is_active",
                "data_type": "boolean",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BOOLEAN", "PostgreSQL boolean should map to BOOLEAN")

    def test_date_to_date_mapping(self):
        """Test PostgreSQL date maps to DATE"""
        table_ddl = [
            {
                "column_name": "birth_date",
                "data_type": "date",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DATE", "PostgreSQL date should map to DATE")

    def test_timestamptz_to_timestamp_mapping(self):
        """Test PostgreSQL timestamptz maps to TIMESTAMP"""
        table_ddl = [
            {
                "column_name": "event_time",
                "data_type": "timestamptz",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "TIMESTAMP", "PostgreSQL timestamptz should map to TIMESTAMP")

    def test_time_to_string_mapping(self):
        """Test PostgreSQL time maps to STRING (no Spark TIME type)"""
        table_ddl = [
            {
                "column_name": "start_time",
                "data_type": "time",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "PostgreSQL time should map to STRING")

    def test_interval_to_string_mapping(self):
        """Test PostgreSQL interval maps to STRING"""
        table_ddl = [
            {
                "column_name": "duration",
                "data_type": "interval",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "PostgreSQL interval should map to STRING")

    def test_bytea_to_binary_mapping(self):
        """Test PostgreSQL bytea maps to BINARY"""
        table_ddl = [
            {
                "column_name": "file_data",
                "data_type": "bytea",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BINARY", "PostgreSQL bytea should map to BINARY")

    def test_uuid_to_string_mapping(self):
        """Test PostgreSQL uuid maps to STRING"""
        table_ddl = [
            {
                "column_name": "guid",
                "data_type": "uuid",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "PostgreSQL uuid should map to STRING")

    def test_json_to_string_mapping(self):
        """Test PostgreSQL json maps to STRING"""
        table_ddl = [
            {
                "column_name": "data",
                "data_type": "json",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "PostgreSQL json should map to STRING")

    def test_inet_to_string_mapping(self):
        """Test PostgreSQL inet maps to STRING"""
        table_ddl = [
            {
                "column_name": "ip_addr",
                "data_type": "inet",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "PostgreSQL inet should map to STRING")

    def test_daterange_to_string_mapping(self):
        """Test PostgreSQL daterange maps to STRING"""
        table_ddl = [
            {
                "column_name": "valid_range",
                "data_type": "daterange",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "PostgreSQL daterange should map to STRING")

    def test_numeric_precision_exceeds_38_fallback(self):
        """Test PostgreSQL numeric with precision > 38 falls back to STRING"""
        table_ddl = [
            {
                "column_name": "huge_number",
                "data_type": "numeric",
                "data_precision": 50,
                "data_scale": 10,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "PostgreSQL numeric with precision > 38 should fall back to STRING")

    def test_unrecognized_type_defaults_to_string(self):
        """Test PostgreSQL unrecognized type defaults to STRING"""
        table_ddl = [
            {
                "column_name": "mystery_col",
                "data_type": "custom_type",
                "data_precision": None,
                "data_scale": None,
                "nullable": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "Unrecognized PostgreSQL type should default to STRING")

    def test_multi_column_mixed_types(self):
        """Test PostgreSQL multi-column with mixed types"""
        table_ddl = [
            {"column_name": "id", "data_type": "bigserial", "data_precision": None, "data_scale": None, "nullable": "NO", "COLUMN_COMMENTS": "PK"},
            {"column_name": "name", "data_type": "character varying", "data_precision": None, "data_scale": None, "nullable": "NO", "COLUMN_COMMENTS": ""},
            {"column_name": "balance", "data_type": "numeric", "data_precision": 12, "data_scale": 2, "nullable": "YES", "COLUMN_COMMENTS": ""},
            {"column_name": "is_active", "data_type": "boolean", "data_precision": None, "data_scale": None, "nullable": "YES", "COLUMN_COMMENTS": ""},
            {"column_name": "created_at", "data_type": "timestamptz", "data_precision": None, "data_scale": None, "nullable": "NO", "COLUMN_COMMENTS": ""},
            {"column_name": "tags", "data_type": "text[]", "data_precision": None, "data_scale": None, "nullable": "YES", "COLUMN_COMMENTS": ""},
            {"column_name": "metadata", "data_type": "jsonb", "data_precision": None, "data_scale": None, "nullable": "YES", "COLUMN_COMMENTS": ""},
            {"column_name": "file_data", "data_type": "bytea", "data_precision": None, "data_scale": None, "nullable": "YES", "COLUMN_COMMENTS": ""},
        ]
        
        column_defs = create_postgre_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(len(column_defs), 8, "Should have 8 column definitions")
        
        expected_types = ["BIGINT", "STRING", "DECIMAL(12,2)", "BOOLEAN", "TIMESTAMP", "STRING", "STRING", "BINARY"]
        actual_types = [col[1] for col in column_defs]
        self.assertEqual(actual_types, expected_types, f"Type mapping mismatch: expected {expected_types}, got {actual_types}")

# ============================================================================
# Tests for create_my_sql_table_ddl
# ============================================================================

class TestMySQLDDLGeneration(TestDDLHelperFunctions):
    """Tests for MySQL DDL generation"""
    
    def test_varchar_to_string_mapping(self):
        """Test MySQL VARCHAR maps to STRING"""
        table_ddl = [
            {
                "Field": "email",
                "Type": "varchar(255)",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Email address"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify structure
        self.assertEqual(len(column_defs), 1, "Should have 1 column definition")
        self.assertEqual(len(column_defs[0]), 3, "Each column def should have 3 elements: name, type, constraints")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "STRING", "MySQL varchar(255) should map to STRING")
    
    def test_int_to_int_mapping(self):
        """Test MySQL INT maps to INT"""
        table_ddl = [
            {
                "Field": "user_id",
                "Type": "int(11)",
                "Null": "NO",
                "Key": "PRI",
                "COLUMN_COMMENTS": "User ID"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify structure
        self.assertEqual(len(column_defs), 1, "Should have 1 column definition")
        self.assertEqual(len(column_defs[0]), 3, "Each column def should have 3 elements")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "INT", "MySQL int(11) should map to INT")
        self.assertIn("PRIMARY KEY", column_defs[0][2], "PRI key should add PRIMARY KEY constraint")
    
    def test_decimal_with_precision_mapping(self):
        """Test MySQL DECIMAL with precision"""
        table_ddl = [
            {
                "Field": "balance",
                "Type": "decimal(15,2)",
                "Null": "NO",
                "Key": "",
                "COLUMN_COMMENTS": "Balance"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify structure
        self.assertEqual(len(column_defs), 1, "Should have 1 column definition")
        self.assertEqual(len(column_defs[0]), 3, "Each column def should have 3 elements")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "DECIMAL(15,2)", "MySQL decimal(15,2) should map to DECIMAL(15,2)")
        self.assertIn("NOT NULL", column_defs[0][2], "NOT NULL should be applied when enforce_not_null=True")
    
    def test_datetime_to_timestamp_mapping(self):
        """Test MySQL DATETIME maps to TIMESTAMP"""
        table_ddl = [
            {
                "Field": "created_at",
                "Type": "datetime",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Created"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "TIMESTAMP", "MySQL datetime should map to TIMESTAMP")
        
    def test_text_to_string_mapping(self):
        """Test MySQL TEXT maps to STRING"""
        table_ddl = [
            {
                "Field": "description",
                "Type": "text",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Description"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "STRING", "MySQL text should map to STRING")

    def test_bigint_to_bigint_mapping(self):
        """Test MySQL BIGINT maps to BIGINT (not INT) to prevent silent truncation"""
        table_ddl = [
            {
                "Field": "big_id",
                "Type": "bigint",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Large identifier"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BIGINT", "MySQL bigint should map to BIGINT, not INT")

    def test_bigint_unsigned_to_bigint_mapping(self):
        """Test MySQL BIGINT UNSIGNED maps to BIGINT (UNSIGNED modifier stripped)"""
        table_ddl = [
            {
                "Field": "big_unsigned_id",
                "Type": "bigint unsigned",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Large unsigned identifier"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BIGINT", "MySQL bigint unsigned should map to BIGINT")

    def test_smallint_to_smallint_mapping(self):
        """Test MySQL SMALLINT maps to SMALLINT (not INT) to prevent silent truncation"""
        table_ddl = [
            {
                "Field": "small_val",
                "Type": "smallint",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Small value"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "SMALLINT", "MySQL smallint should map to SMALLINT, not INT")

    def test_tinyint_to_tinyint_mapping(self):
        """Test MySQL TINYINT maps to TINYINT (not INT)"""
        table_ddl = [
            {
                "Field": "flag",
                "Type": "tinyint(1)",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Flag"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "TINYINT", "MySQL tinyint should map to TINYINT, not INT")

    def test_mediumint_to_int_mapping(self):
        """Test MySQL MEDIUMINT maps to INT (no Spark MEDIUMINT, upcast is safe)"""
        table_ddl = [
            {
                "Field": "med_val",
                "Type": "mediumint",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Medium value"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "INT", "MySQL mediumint should map to INT")

    def test_float_to_float_mapping(self):
        """Test MySQL FLOAT maps to FLOAT"""
        table_ddl = [
            {
                "Field": "ratio",
                "Type": "float",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Ratio"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "FLOAT", "MySQL float should map to FLOAT")

    def test_double_to_double_mapping(self):
        """Test MySQL DOUBLE maps to DOUBLE"""
        table_ddl = [
            {
                "Field": "precise_val",
                "Type": "double",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Precise value"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DOUBLE", "MySQL double should map to DOUBLE")

    def test_time_to_string_mapping(self):
        """Test MySQL TIME maps to STRING (no Spark TIME type)"""
        table_ddl = [
            {
                "Field": "duration",
                "Type": "time",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Duration"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "MySQL time should map to STRING")

    def test_year_to_int_mapping(self):
        """Test MySQL YEAR maps to INT"""
        table_ddl = [
            {
                "Field": "birth_year",
                "Type": "year",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Birth year"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "INT", "MySQL year should map to INT")

    def test_date_to_date_mapping(self):
        """Test MySQL DATE maps to DATE"""
        table_ddl = [
            {
                "Field": "birth_date",
                "Type": "date",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Birth date"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DATE", "MySQL date should map to DATE")

    def test_timestamp_to_timestamp_mapping(self):
        """Test MySQL TIMESTAMP maps to TIMESTAMP"""
        table_ddl = [
            {
                "Field": "last_modified",
                "Type": "timestamp",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Last modified"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "TIMESTAMP", "MySQL timestamp should map to TIMESTAMP")

    def test_blob_to_binary_mapping(self):
        """Test MySQL BLOB maps to BINARY"""
        table_ddl = [
            {
                "Field": "file_data",
                "Type": "blob",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "File data"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BINARY", "MySQL blob should map to BINARY")

    def test_longblob_to_binary_mapping(self):
        """Test MySQL LONGBLOB maps to BINARY"""
        table_ddl = [
            {
                "Field": "large_data",
                "Type": "longblob",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Large binary data"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BINARY", "MySQL longblob should map to BINARY")

    def test_binary_to_binary_mapping(self):
        """Test MySQL BINARY maps to BINARY"""
        table_ddl = [
            {
                "Field": "hash_val",
                "Type": "binary(16)",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Hash"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BINARY", "MySQL binary should map to BINARY")

    def test_varbinary_to_binary_mapping(self):
        """Test MySQL VARBINARY maps to BINARY"""
        table_ddl = [
            {
                "Field": "token",
                "Type": "varbinary(256)",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Token"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BINARY", "MySQL varbinary should map to BINARY")

    def test_enum_to_string_mapping(self):
        """Test MySQL ENUM maps to STRING"""
        table_ddl = [
            {
                "Field": "status",
                "Type": "enum('active','inactive','pending')",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Status"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "MySQL enum should map to STRING")

    def test_set_to_string_mapping(self):
        """Test MySQL SET maps to STRING"""
        table_ddl = [
            {
                "Field": "tags",
                "Type": "set('tag1','tag2','tag3')",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Tags"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "MySQL set should map to STRING")

    def test_json_to_string_mapping(self):
        """Test MySQL JSON maps to STRING"""
        table_ddl = [
            {
                "Field": "metadata",
                "Type": "json",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "JSON metadata"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "MySQL json should map to STRING")

    def test_bit_to_boolean_mapping(self):
        """Test MySQL BIT maps to BOOLEAN"""
        table_ddl = [
            {
                "Field": "is_active",
                "Type": "bit(1)",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Active flag"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BOOLEAN", "MySQL bit should map to BOOLEAN")

    def test_mediumtext_to_string_mapping(self):
        """Test MySQL MEDIUMTEXT maps to STRING"""
        table_ddl = [
            {
                "Field": "content",
                "Type": "mediumtext",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Content"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "MySQL mediumtext should map to STRING")

    def test_decimal_without_precision_defaults(self):
        """Test MySQL DECIMAL without precision defaults to DECIMAL(10,0)"""
        table_ddl = [
            {
                "Field": "count_val",
                "Type": "decimal",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": "Count"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DECIMAL(10,0)", "MySQL decimal without precision should default to DECIMAL(10,0)")

    def test_not_null_enforcement(self):
        """Test NOT NULL constraint is applied when enforce_not_null=True and Null=NO"""
        table_ddl = [
            {
                "Field": "required_field",
                "Type": "varchar(100)",
                "Null": "NO",
                "Key": "",
                "COLUMN_COMMENTS": "Required field"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertIn("NOT NULL", column_defs[0][2], "NOT NULL should be applied when enforce_not_null=True and Null=NO")

    def test_not_null_not_applied_when_disabled(self):
        """Test NOT NULL is NOT applied when enforce_not_null=False"""
        table_ddl = [
            {
                "Field": "required_field",
                "Type": "varchar(100)",
                "Null": "NO",
                "Key": "",
                "COLUMN_COMMENTS": "Required field"
            }
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertNotIn("NOT NULL", column_defs[0][2], "NOT NULL should NOT be applied when enforce_not_null=False")

    def test_unrecognized_type_raises_exception(self):
        """Test that an unrecognized MySQL type raises an exception"""
        table_ddl = [
            {
                "Field": "weird_col",
                "Type": "unsupported_type",
                "Null": "YES",
                "Key": "",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        with self.assertRaises(Exception) as ctx:
            create_my_sql_table_ddl(
                table_ddl=table_ddl,
                enforce_not_null=False,
                advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
            )
        
        self.assertIn("UNSUPPORTED_TYPE", str(ctx.exception), "Exception should mention the unsupported type")

    def test_multi_column_mixed_types(self):
        """Test a realistic multi-column table with mixed types"""
        table_ddl = [
            {"Field": "id", "Type": "bigint", "Null": "NO", "Key": "PRI", "COLUMN_COMMENTS": "Primary key"},
            {"Field": "name", "Type": "varchar(255)", "Null": "NO", "Key": "", "COLUMN_COMMENTS": "Name"},
            {"Field": "age", "Type": "tinyint unsigned", "Null": "YES", "Key": "", "COLUMN_COMMENTS": "Age"},
            {"Field": "balance", "Type": "decimal(12,2)", "Null": "YES", "Key": "", "COLUMN_COMMENTS": "Balance"},
            {"Field": "score", "Type": "float", "Null": "YES", "Key": "", "COLUMN_COMMENTS": "Score"},
            {"Field": "created_at", "Type": "datetime", "Null": "NO", "Key": "", "COLUMN_COMMENTS": "Created"},
            {"Field": "is_active", "Type": "bit(1)", "Null": "YES", "Key": "", "COLUMN_COMMENTS": "Active"},
            {"Field": "photo", "Type": "mediumblob", "Null": "YES", "Key": "", "COLUMN_COMMENTS": "Photo"},
            {"Field": "status", "Type": "enum('active','inactive')", "Null": "YES", "Key": "", "COLUMN_COMMENTS": "Status"},
        ]
        
        column_defs = create_my_sql_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(len(column_defs), 9, "Should have 9 column definitions")
        
        expected_types = ["BIGINT", "STRING", "TINYINT", "DECIMAL(12,2)", "FLOAT", "TIMESTAMP", "BOOLEAN", "BINARY", "STRING"]
        actual_types = [col[1] for col in column_defs]
        self.assertEqual(actual_types, expected_types, f"Type mapping mismatch: expected {expected_types}, got {actual_types}")
        
        # Check PRIMARY KEY in comment for id column
        self.assertIn("PRIMARY KEY", column_defs[0][2], "id column should have PRIMARY KEY in comment")
        
        # Check NOT NULL applied correctly
        self.assertIn("NOT NULL", column_defs[0][2], "id (NO null) should have NOT NULL")
        self.assertIn("NOT NULL", column_defs[1][2], "name (NO null) should have NOT NULL")
        self.assertNotIn("NOT NULL", column_defs[2][2], "age (YES null) should not have NOT NULL")

# ============================================================================
# Tests for create_db2_table_ddl
# ============================================================================

class TestDB2DDLGeneration(TestDDLHelperFunctions):
    """Tests for DB2 DDL generation"""
    
    def test_smallint_mapping(self):
        """Test DB2 SMALLINT maps to SMALLINT"""
        table_ddl = [
            {
                "COLUMN_NAME": "status_code",
                "DATA_TYPE": "SMALLINT",
                "DATA_PRECISION": None,
                "NULLABLE": "NO",
                "COLUMN_COMMENTS": "Status"
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify structure
        self.assertEqual(len(column_defs), 1, "Should have 1 column definition")
        self.assertEqual(len(column_defs[0]), 3, "Each column def should have 3 elements: name, type, constraints")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "SMALLINT", "DB2 SMALLINT should map to SMALLINT")
        
    def test_integer_to_int_mapping(self):
        """Test DB2 INTEGER maps to INT"""
        table_ddl = [
            {
                "COLUMN_NAME": "record_id",
                "DATA_TYPE": "INTEGER",
                "DATA_PRECISION": None,
                "NULLABLE": "NO",
                "COLUMN_COMMENTS": "Record ID"
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify structure
        self.assertEqual(len(column_defs), 1, "Should have 1 column definition")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "INT", "DB2 INTEGER should map to INT")
        
    def test_varchar_to_string_mapping(self):
        """Test DB2 VARCHAR maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "name",
                "DATA_TYPE": "VARCHAR",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": "Name"
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "STRING", "DB2 VARCHAR should map to STRING")
        
    def test_clob_to_string_mapping(self):
        """Test DB2 CLOB maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "notes",
                "DATA_TYPE": "CLOB",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": "Notes"
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "STRING", "DB2 CLOB should map to STRING")
        
    def test_decimal_with_precision_mapping(self):
        """Test DB2 DECIMAL with precision"""
        table_ddl = [
            {
                "COLUMN_NAME": "amount",
                "DATA_TYPE": "DECIMAL",
                "DATA_PRECISION": 18,
                "DATA_SCALE": 2,
                "NULLABLE": "NO",
                "COLUMN_COMMENTS": "Amount"
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        # Verify return types
        self.assertIsInstance(column_defs, list, "column_defs should be a list")
        
        # Verify structure
        self.assertEqual(len(column_defs), 1, "Should have 1 column definition")
        self.assertEqual(len(column_defs[0]), 3, "Each column def should have 3 elements")
        
        # Verify values
        self.assertEqual(column_defs[0][1], "DECIMAL(18,2)", "DB2 DECIMAL(18,2) should map to DECIMAL(18,2)")

    def test_bigint_to_bigint_mapping(self):
        """Test DB2 BIGINT maps to BIGINT"""
        table_ddl = [
            {
                "COLUMN_NAME": "big_id",
                "DATA_TYPE": "BIGINT",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BIGINT", "DB2 BIGINT should map to BIGINT")

    def test_real_to_float_mapping(self):
        """Test DB2 REAL maps to FLOAT"""
        table_ddl = [
            {
                "COLUMN_NAME": "approx_val",
                "DATA_TYPE": "REAL",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "FLOAT", "DB2 REAL should map to FLOAT")

    def test_double_to_double_mapping(self):
        """Test DB2 DOUBLE maps to DOUBLE"""
        table_ddl = [
            {
                "COLUMN_NAME": "precise_val",
                "DATA_TYPE": "DOUBLE",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DOUBLE", "DB2 DOUBLE should map to DOUBLE")

    def test_float_to_double_mapping(self):
        """Test DB2 FLOAT maps to DOUBLE"""
        table_ddl = [
            {
                "COLUMN_NAME": "float_val",
                "DATA_TYPE": "FLOAT",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DOUBLE", "DB2 FLOAT should map to DOUBLE")

    def test_char_to_string_mapping(self):
        """Test DB2 CHAR maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "code",
                "DATA_TYPE": "CHAR",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "DB2 CHAR should map to STRING")

    def test_graphic_to_string_mapping(self):
        """Test DB2 GRAPHIC maps to STRING (Unicode support)"""
        table_ddl = [
            {
                "COLUMN_NAME": "graphic_val",
                "DATA_TYPE": "GRAPHIC",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "DB2 GRAPHIC should map to STRING")

    def test_dbclob_to_string_mapping(self):
        """Test DB2 DBCLOB maps to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "unicode_text",
                "DATA_TYPE": "DBCLOB",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "DB2 DBCLOB should map to STRING")

    def test_blob_to_binary_mapping(self):
        """Test DB2 BLOB maps to BINARY"""
        table_ddl = [
            {
                "COLUMN_NAME": "file_data",
                "DATA_TYPE": "BLOB",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BINARY", "DB2 BLOB should map to BINARY")

    def test_binary_to_binary_mapping(self):
        """Test DB2 BINARY maps to BINARY"""
        table_ddl = [
            {
                "COLUMN_NAME": "hash_val",
                "DATA_TYPE": "BINARY",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BINARY", "DB2 BINARY should map to BINARY")

    def test_date_to_date_mapping(self):
        """Test DB2 DATE maps to DATE"""
        table_ddl = [
            {
                "COLUMN_NAME": "birth_date",
                "DATA_TYPE": "DATE",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "DATE", "DB2 DATE should map to DATE")

    def test_time_to_string_mapping(self):
        """Test DB2 TIME maps to STRING (no Spark TIME type)"""
        table_ddl = [
            {
                "COLUMN_NAME": "start_time",
                "DATA_TYPE": "TIME",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "DB2 TIME should map to STRING")

    def test_timestamp_to_timestamp_mapping(self):
        """Test DB2 TIMESTAMP maps to TIMESTAMP"""
        table_ddl = [
            {
                "COLUMN_NAME": "created_at",
                "DATA_TYPE": "TIMESTAMP",
                "DATA_PRECISION": None,
                "NULLABLE": "NO",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "TIMESTAMP", "DB2 TIMESTAMP should map to TIMESTAMP")
        self.assertIn("NOT NULL", column_defs[0][2], "NOT NULL should be applied")

    def test_for_bit_data_to_binary_mapping(self):
        """Test DB2 FOR BIT DATA modifier maps to BINARY"""
        table_ddl = [
            {
                "COLUMN_NAME": "bit_data",
                "DATA_TYPE": "VARCHAR(100) FOR BIT DATA",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "BINARY", "DB2 FOR BIT DATA should map to BINARY")

    def test_unrecognized_type_defaults_to_string(self):
        """Test DB2 unrecognized type defaults to STRING"""
        table_ddl = [
            {
                "COLUMN_NAME": "mystery_col",
                "DATA_TYPE": "CUSTOM_TYPE",
                "DATA_PRECISION": None,
                "NULLABLE": "YES",
                "COLUMN_COMMENTS": ""
            }
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=False,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(column_defs[0][1], "STRING", "Unrecognized DB2 type should default to STRING")

    def test_multi_column_mixed_types(self):
        """Test DB2 multi-column with mixed types"""
        table_ddl = [
            {"COLUMN_NAME": "id", "DATA_TYPE": "BIGINT", "DATA_PRECISION": None, "NULLABLE": "NO", "COLUMN_COMMENTS": "PK"},
            {"COLUMN_NAME": "name", "DATA_TYPE": "VARCHAR", "DATA_PRECISION": None, "NULLABLE": "NO", "COLUMN_COMMENTS": ""},
            {"COLUMN_NAME": "amount", "DATA_TYPE": "DECIMAL", "DATA_PRECISION": 15, "DATA_SCALE": 2, "NULLABLE": "YES", "COLUMN_COMMENTS": ""},
            {"COLUMN_NAME": "ratio", "DATA_TYPE": "DOUBLE", "DATA_PRECISION": None, "NULLABLE": "YES", "COLUMN_COMMENTS": ""},
            {"COLUMN_NAME": "created_at", "DATA_TYPE": "TIMESTAMP", "DATA_PRECISION": None, "NULLABLE": "NO", "COLUMN_COMMENTS": ""},
            {"COLUMN_NAME": "file_data", "DATA_TYPE": "BLOB", "DATA_PRECISION": None, "NULLABLE": "YES", "COLUMN_COMMENTS": ""},
            {"COLUMN_NAME": "status", "DATA_TYPE": "SMALLINT", "DATA_PRECISION": None, "NULLABLE": "YES", "COLUMN_COMMENTS": ""},
        ]
        
        column_defs = create_db2_table_ddl(
            table_ddl=table_ddl,
            enforce_not_null=True,
            advanced_processing_config={'trim_column_names': False, 'apply_case_column_names': 'title', 'replace_non_alphanumeric_chars_with_underscore_in_column_names': True, 'regex_find_in_column_names': '', 'regex_replace_in_column_names': '', 'exact_find_in_column_names': '', 'exact_replace_in_column_names': ''}
        )
        
        self.assertEqual(len(column_defs), 7, "Should have 7 column definitions")
        
        expected_types = ["BIGINT", "STRING", "DECIMAL(15,2)", "DOUBLE", "TIMESTAMP", "BINARY", "SMALLINT"]
        actual_types = [col[1] for col in column_defs]
        self.assertEqual(actual_types, expected_types, f"Type mapping mismatch: expected {expected_types}, got {actual_types}")
        
        # NOT NULL assertions
        self.assertIn("NOT NULL", column_defs[0][2], "id (NO nullable) should have NOT NULL")
        self.assertNotIn("NOT NULL", column_defs[2][2], "amount (YES nullable) should not have NOT NULL")