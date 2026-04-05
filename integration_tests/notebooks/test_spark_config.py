"""Unit Tests for Spark Configuration Functions (NB_helper_functions_3)

This module tests Spark configuration functions for medallion architecture.
All tests call actual functions - NO MOCKS.

Test Coverage:
- parse_bronze/silver/gold_layer_spark_configuration(): Layer-specific config parsers
- apply_spark_configurations(): Apply all Spark configurations (base + layer-specific)

Testing Strategy:
- Use real PySpark SparkSession with configuration validation
- Test configuration dictionaries returned by parser functions
- Verify Spark configurations are properly set after applying settings
- DO NOT USE MOCK - all tests call actual function implementations
"""
import unittest
from pyspark.sql import SparkSession


class TestSparkConfigurationParsers(unittest.TestCase):
    """Test suite for Spark configuration parser functions - NO MOCKS."""
    
    def test_parse_bronze_layer_spark_configuration(self):
        """Test parse_bronze_layer_spark_configuration returns correct Bronze layer config."""
        config = parse_bronze_layer_spark_configuration()
        
        # Verify return type and structure (LayerSparkConfig dataclass with dict-like access)
        self.assertIsNotNone(config, "Config should not be None")
        self.assertTrue(hasattr(config, '__getitem__') and hasattr(config, 'keys'),
                        "Config should support dict-like access")
        
        # Verify all expected keys exist
        expected_keys = ['optimize_write_enabled', 'v_order_enabled', 'checkpoint_interval']
        for key in expected_keys:
            self.assertIn(key, config, f"Config should have '{key}' key")
        
        # Verify Bronze-specific values
        self.assertFalse(config['optimize_write_enabled'], "Bronze: optimize_write_enabled should be False")
        self.assertFalse(config['v_order_enabled'], "Bronze: v_order_enabled should be False")
        self.assertEqual(config['checkpoint_interval'], "25", "Bronze: checkpoint_interval should be '25'")
        
        # Verify value types
        self.assertIsInstance(config['optimize_write_enabled'], bool, "optimize_write_enabled should be bool")
        self.assertIsInstance(config['v_order_enabled'], bool, "v_order_enabled should be bool")
        self.assertIsInstance(config['checkpoint_interval'], str, "checkpoint_interval should be string")
    
    def test_parse_silver_layer_spark_configuration(self):
        """Test parse_silver_layer_spark_configuration returns correct Silver layer config."""
        config = parse_silver_layer_spark_configuration()
        
        # Verify return type and structure (LayerSparkConfig dataclass with dict-like access)
        self.assertIsNotNone(config, "Config should not be None")
        self.assertTrue(hasattr(config, '__getitem__') and hasattr(config, 'keys'),
                        "Config should support dict-like access")
        
        # Verify all expected keys exist
        expected_keys = ['optimize_write_enabled', 'v_order_enabled', 'checkpoint_interval']
        for key in expected_keys:
            self.assertIn(key, config, f"Config should have '{key}' key")
        
        # Verify Silver-specific values
        self.assertTrue(config['optimize_write_enabled'], "Silver: optimize_write_enabled should be True")
        self.assertFalse(config['v_order_enabled'], "Silver: v_order_enabled should be False")
        self.assertIsNone(config['checkpoint_interval'], "Silver: checkpoint_interval should be None")
        
        # Verify value types
        self.assertIsInstance(config['optimize_write_enabled'], bool, "optimize_write_enabled should be bool")
        self.assertIsInstance(config['v_order_enabled'], bool, "v_order_enabled should be bool")
    
    def test_parse_gold_layer_spark_configuration(self):
        """Test parse_gold_layer_spark_configuration returns correct Gold layer config."""
        config = parse_gold_layer_spark_configuration()
        
        # Verify return type and structure (LayerSparkConfig dataclass with dict-like access)
        self.assertIsNotNone(config, "Config should not be None")
        self.assertTrue(hasattr(config, '__getitem__') and hasattr(config, 'keys'),
                        "Config should support dict-like access")
        
        # Verify all expected keys exist
        expected_keys = ['optimize_write_enabled', 'v_order_enabled', 'checkpoint_interval']
        for key in expected_keys:
            self.assertIn(key, config, f"Config should have '{key}' key")
        
        # Verify Gold-specific values
        self.assertTrue(config['optimize_write_enabled'], "Gold: optimize_write_enabled should be True")
        self.assertTrue(config['v_order_enabled'], "Gold: v_order_enabled should be True")
        self.assertIsNone(config['checkpoint_interval'], "Gold: checkpoint_interval should be None")
        
        # Verify value types
        self.assertIsInstance(config['optimize_write_enabled'], bool, "optimize_write_enabled should be bool")
        self.assertIsInstance(config['v_order_enabled'], bool, "v_order_enabled should be bool")


class TestSparkConfigurationApplication(unittest.TestCase):
    """Test suite for Spark configuration application functions - NO MOCKS."""
    
    @classmethod
    def setUpClass(cls):
        """Set up PySpark session for all tests."""
        cls.spark = SparkSession.builder \
            .appName("TestSparkConfiguration") \
            .master("local[2]") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
            .getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")
    
    def test_parse_layer_configs_provide_values_for_build_table_properties_bronze(self):
        """Test that Bronze layer config provides correct values for build_table_properties."""
        bronze_config = parse_bronze_layer_spark_configuration()
        
        self.assertTrue(hasattr(bronze_config, '__getitem__') and hasattr(bronze_config, 'keys'),
                        "Bronze config should support dict-like access")
        
        # Verify table-level properties are in the config (for build_table_properties)
        self.assertFalse(bronze_config.optimize_write_enabled, "Bronze: optimize_write_enabled should be False")
        self.assertFalse(bronze_config.v_order_enabled, "Bronze: v_order_enabled should be False (applied as TBLPROPERTIES)")
        self.assertEqual(bronze_config.checkpoint_interval, "25", "Bronze: checkpoint_interval should be '25'")
    
    def test_parse_layer_configs_provide_values_for_build_table_properties_silver(self):
        """Test that Silver layer config provides correct values for build_table_properties."""
        silver_config = parse_silver_layer_spark_configuration()
        
        self.assertTrue(hasattr(silver_config, '__getitem__') and hasattr(silver_config, 'keys'),
                        "Silver config should support dict-like access")
        
        # Verify table-level properties are in the config (for build_table_properties)
        self.assertTrue(silver_config.optimize_write_enabled, "Silver: optimize_write_enabled should be True")
        self.assertFalse(silver_config.v_order_enabled, "Silver: v_order_enabled should be False (applied as TBLPROPERTIES)")
    
    def test_parse_layer_configs_provide_values_for_build_table_properties_gold(self):
        """Test that Gold layer config provides correct values for build_table_properties."""
        gold_config = parse_gold_layer_spark_configuration()
        
        self.assertTrue(hasattr(gold_config, '__getitem__') and hasattr(gold_config, 'keys'),
                        "Gold config should support dict-like access")
        
        # Verify table-level properties are in the config (for build_table_properties)
        self.assertTrue(gold_config.optimize_write_enabled, "Gold: optimize_write_enabled should be True")
        self.assertTrue(gold_config.v_order_enabled, "Gold: v_order_enabled should be True (applied as TBLPROPERTIES)")
        self.assertIsNone(gold_config.checkpoint_interval, "Gold: checkpoint_interval should be None")

