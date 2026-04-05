"""Comprehensive integration tests for NB_Helper_Functions_Lineage."""

import unittest
import networkx as nx
from types import SimpleNamespace
import os
import time


def _cfg_row(**kwargs):
    base = {
        "Table_ID": 1,
        "Configuration_Name": "",
        "Configuration_Value": "",
        "Configuration_Name_Instance_Number": 1,
        "Configuration_Attribute_Name": "",
        "Configuration_Attribute_Value": "",
    }
    base.update(kwargs)
    return SimpleNamespace(**base)


def _orch_row(**kwargs):
    base = {
        "Table_ID": 1,
        "Trigger_Name": "TestTrigger",
        "Target_Datastore": "silver",
        "Target_Entity": "dbo.orders",
        "Target_Type": "lakehouse",
        "Target_Workspace_Name": "WS1",
        "Target_Medallion_Layer": "Silver",
    }
    base.update(kwargs)
    return SimpleNamespace(**base)


def _get_spark_or_skip(test_case):
    spark_session = globals().get("spark")
    if spark_session is None:
        test_case.skipTest("Spark session is required for integration tests")
    return spark_session


class TestLineageNode(unittest.TestCase):
    def test_normalizes_prefixed_entity(self):
        node = LineageNode("bronze.dbo.orders", "bronze", "Bronze")
        self.assertEqual(node.entity_name, "dbo.orders")
        self.assertEqual(node.node_id, "bronze.dbo.orders")

    def test_non_prefixed_entity(self):
        node = LineageNode("dbo.orders", "bronze", "Bronze")
        self.assertEqual(node.entity_name, "dbo.orders")
        self.assertEqual(node.node_id, "bronze.dbo.orders")

    def test_hash_and_eq(self):
        a = LineageNode("dbo.orders", "bronze", "Bronze")
        b = LineageNode("bronze.dbo.orders", "bronze", "Bronze")
        self.assertEqual(a, b)
        self.assertEqual(hash(a), hash(b))


class TestMedallionAndDatastoreResolution(unittest.TestCase):
    def test_derive_medallion_layer_variants(self):
        self.assertEqual(derive_medallion_layer("bronze"), "Bronze")
        self.assertEqual(derive_medallion_layer("SILVER_LH"), "Silver")
        self.assertEqual(derive_medallion_layer("gold_reporting"), "Gold")
        self.assertEqual(derive_medallion_layer("stage"), "Unknown")
        self.assertEqual(derive_medallion_layer(None), "Unknown")

    def test_resolve_table_datastore_3_part(self):
        ds, layer = resolve_table_datastore("silver.dbo.customers")
        self.assertEqual(ds, "silver")
        self.assertEqual(layer, "Silver")

    def test_resolve_table_datastore_2_part_graph_resolution(self):
        g = nx.DiGraph()
        g.add_node("gold.dbo.fact_sales")
        ds, layer = resolve_table_datastore("dbo.fact_sales", g)
        self.assertEqual(ds, "gold")
        self.assertEqual(layer, "Gold")

    def test_resolve_table_datastore_unknown(self):
        ds, layer = resolve_table_datastore("dbo.unknown")
        self.assertIsNone(ds)
        self.assertEqual(layer, "Unknown")


class TestSourceDerivation(unittest.TestCase):
    def test_source_system_type_priority(self):
        cfg = [
            _cfg_row(Configuration_Name="source", Configuration_Value="oracle"),
            _cfg_row(Configuration_Name="table_name", Configuration_Value="dbo.orders"),
        ]
        self.assertEqual(derive_source_system_type(cfg), "oracle")

    def test_source_system_type_file_fallback(self):
        cfg = [_cfg_row(Configuration_Name="wildcard_folder_path", Configuration_Value="landing/*.csv")]
        self.assertEqual(derive_source_system_type(cfg), "file")

    def test_derive_source_external_entity(self):
        cfg = [
            _cfg_row(Configuration_Name="source", Configuration_Value="oracle"),
            _cfg_row(Configuration_Name="schema_name", Configuration_Value="SALES"),
            _cfg_row(Configuration_Name="table_name", Configuration_Value="ORDERS"),
        ]
        entity, ds, layer = derive_source_entity_and_datastore(cfg)
        self.assertEqual(entity, "SALES.ORDERS")
        self.assertEqual(ds, "oracle")
        self.assertEqual(layer, "External")

    def test_derive_source_file_entity(self):
        cfg = [
            _cfg_row(Configuration_Name="wildcard_folder_path", Configuration_Value="raw/orders/*.parquet"),
            _cfg_row(Configuration_Name="datastore_name", Configuration_Value="bronze"),
        ]
        entity, ds, layer = derive_source_entity_and_datastore(cfg)
        self.assertEqual(entity, "Files/raw/orders/*.parquet")
        self.assertEqual(ds, "bronze")
        self.assertEqual(layer, "Bronze")

    def test_derive_source_sftp_entity_uses_folder_path(self):
        cfg = [
            _cfg_row(Configuration_Name="source", Configuration_Value="sftp"),
            _cfg_row(Configuration_Name="datastore_name", Configuration_Value="sftp_uploads"),
            _cfg_row(Configuration_Name="sftp_wildcard_folder_path", Configuration_Value="/uploads/data"),
            _cfg_row(Configuration_Name="sftp_wildcard_file_name", Configuration_Value="*.csv"),
        ]
        entity, ds, layer = derive_source_entity_and_datastore(cfg)
        self.assertEqual(entity, "sftp:/uploads/data/*.csv")
        self.assertEqual(ds, "sftp_uploads")
        self.assertEqual(layer, "External")

    def test_derive_source_sftp_does_not_use_staging_path_fallback(self):
        cfg = [
            _cfg_row(Configuration_Name="source", Configuration_Value="sftp"),
            _cfg_row(Configuration_Name="datastore_name", Configuration_Value="sftp_uploads"),
            _cfg_row(Configuration_Name="staging_folder_path", Configuration_Value="sftp/Crew_Schema"),
        ]
        entity, ds, layer = derive_source_entity_and_datastore(cfg)
        self.assertEqual(entity, "sftp:unknown_path")
        self.assertEqual(ds, "sftp_uploads")
        self.assertEqual(layer, "External")

    def test_derive_source_external_with_staging_keeps_external_entity(self):
        cfg = [
            _cfg_row(Configuration_Name="source", Configuration_Value="oracle"),
            _cfg_row(Configuration_Name="datastore_name", Configuration_Value="oracle_sales"),
            _cfg_row(Configuration_Name="schema_name", Configuration_Value="SYSTEM"),
            _cfg_row(Configuration_Name="table_name", Configuration_Value="SALES"),
            _cfg_row(Configuration_Name="staging_lakehouse_name", Configuration_Value="bronze"),
            _cfg_row(Configuration_Name="staging_folder_path", Configuration_Value="oracle/sales"),
        ]
        entity, ds, layer = derive_source_entity_and_datastore(cfg)
        self.assertEqual(entity, "SYSTEM.SALES")
        self.assertEqual(ds, "oracle")
        self.assertEqual(layer, "External")


class TestExtendedDetails(unittest.TestCase):
    def setUp(self):
        self.workspace_variables = {
            "bronze_datastore_id": "bronze-id",
            "bronze_datastore_workspace_id": "ws-id",
            "bronze_datastore_workspace_name": "BronzeWS",
            "bronze_datastore_connection_id": "conn-1",
            "bronze_datastore_endpoint": "https://example",
            "oracle_sales_datastore_connection_id": "oracle-conn",
            "silver_datastore_id": "silver-id",
            "silver_datastore_workspace_id": "ws2-id",
            "silver_datastore_workspace_name": "SilverWS",
        }

    def test_extract_extended_source_details_external(self):
        cfg = [
            _cfg_row(Configuration_Name="source", Configuration_Value="oracle"),
            _cfg_row(Configuration_Name="datastore_name", Configuration_Value="oracle_sales"),
        ]
        details = extract_extended_source_details(cfg, self.workspace_variables)
        self.assertTrue(details.get("is_external"))
        self.assertEqual(details.get("connection_id"), "oracle-conn")

    def test_extract_extended_source_details_table(self):
        cfg = [
            _cfg_row(Configuration_Name="source", Configuration_Value="delta_table"),
            _cfg_row(Configuration_Name="table_name", Configuration_Value="bronze.dbo.orders"),
            _cfg_row(Configuration_Name="datastore_name", Configuration_Value="bronze"),
        ]
        details = extract_extended_source_details(cfg, self.workspace_variables)
        self.assertIn("abfss://", details.get("abfss_path", ""))
        self.assertEqual(details.get("workspace_name"), "BronzeWS")

    def test_extract_target_details(self):
        orch = _orch_row(Target_Datastore="silver", Target_Entity="dbo.orders")
        details = extract_target_details(orch, self.workspace_variables)
        self.assertEqual(details.get("workspace_name"), "SilverWS")
        self.assertIn("abfss://", details.get("abfss_path", ""))

    def test_build_source_details_from_node_table(self):
        node = {
            "entity_name": "dbo.orders",
            "datastore": "bronze",
            "medallion_layer": "Bronze",
            "system_type": "delta_table",
        }
        details = build_source_details_from_node(node, self.workspace_variables)
        self.assertEqual(details.get("workspace_name"), "BronzeWS")
        self.assertIn("Tables", details.get("abfss_path", ""))


class TestTransformationExtraction(unittest.TestCase):
    def test_extract_join_sources(self):
        cfg = [
            _cfg_row(Configuration_Name="join_data", Configuration_Name_Instance_Number=1,
                     Configuration_Attribute_Name="right_table_name", Configuration_Attribute_Value="silver.dbo.dim_customer"),
            _cfg_row(Configuration_Name="join_data", Configuration_Name_Instance_Number=1,
                     Configuration_Attribute_Name="join_type", Configuration_Attribute_Value="left"),
        ]
        joins = extract_join_sources(cfg)
        self.assertEqual(len(joins), 1)
        self.assertEqual(joins[0]["join_type"], "left")

    def test_extract_dimension_sources(self):
        cfg = [
            _cfg_row(Configuration_Name="attach_dimension_surrogate_key", Configuration_Name_Instance_Number=1,
                     Configuration_Attribute_Name="dimension_table_name", Configuration_Attribute_Value="gold.dbo.dim_date"),
        ]
        dims = extract_dimension_surrogate_key_sources(cfg)
        self.assertEqual(len(dims), 1)
        self.assertEqual(dims[0]["dimension_table_name"], "gold.dbo.dim_date")

    def test_extract_union_sources(self):
        cfg = [
            _cfg_row(Configuration_Name="union_data", Configuration_Name_Instance_Number=1,
                     Configuration_Attribute_Name="union_tables", Configuration_Attribute_Value="silver.dbo.a, silver.dbo.b"),
        ]
        unions = extract_union_sources(cfg)
        self.assertEqual(len(unions), 2)

    def test_extract_transformations_unique(self):
        cfg = [_cfg_row(Configuration_Name="join_data"), _cfg_row(Configuration_Name="join_data"), _cfg_row(Configuration_Name="union_data")]
        self.assertEqual(set(extract_transformations(cfg)), {"join_data", "union_data"})


class TestCustomFunctionExtraction(unittest.TestCase):
    def test_extract_custom_ingestion_function_info(self):
        cfg = [
            _cfg_row(Configuration_Name="custom_table_ingestion_function", Configuration_Value="MY_FUNCTION"),
            _cfg_row(Configuration_Name="custom_table_ingestion_function_notebook", Configuration_Value="NB_Custom"),
        ]
        fn_name, nb_name, function_type = extract_custom_ingestion_function_info(cfg)
        self.assertEqual(fn_name, "MY_FUNCTION")
        self.assertEqual(nb_name, "NB_Custom")
        self.assertEqual(function_type, "table")

    def test_extract_custom_transformation_function_info(self):
        cfg = [
            _cfg_row(
                Configuration_Name="custom_transformation_function",
                Configuration_Attribute_Name="functions_to_execute",
                Configuration_Attribute_Value="APPLY_SOMETHING"
            ),
            _cfg_row(
                Configuration_Name="custom_transformation_function",
                Configuration_Attribute_Name="notebooks_to_run",
                Configuration_Attribute_Value="NB_Transform"
            ),
        ]
        fn_name, nb_name = extract_custom_transformation_function_info(cfg)
        self.assertEqual(fn_name, "APPLY_SOMETHING")
        self.assertEqual(nb_name, "NB_Transform")


class TestSqlAndPathParsing(unittest.TestCase):
    def test_extract_table_from_abfss_path(self):
        p = "abfss://x@onelake.dfs.fabric.microsoft.com/bronze.Lakehouse/Tables/dbo/orders"
        self.assertEqual(extract_table_from_abfss_path(p), "bronze.dbo.orders")

    def test_extract_file_from_abfss_path(self):
        p = "abfss://x@onelake.dfs.fabric.microsoft.com/bronze.Lakehouse/Files/raw/orders.csv"
        self.assertEqual(extract_file_from_abfss_path(p), "bronze:Files/raw/orders.csv")

    def test_extract_tables_from_sql_from_and_join(self):
        sql = "SELECT * FROM silver.dbo.orders o JOIN silver.dbo.customers c ON o.id = c.id"
        tables = [x["table_name"] for x in extract_tables_from_sql(sql)]
        self.assertIn("silver.dbo.orders", tables)
        self.assertIn("silver.dbo.customers", tables)

    def test_extract_tables_from_sql_with_backticks(self):
        sql = "SELECT * FROM `{silver_workspace_name}`.Silver.dbo.orders"
        tables = extract_tables_from_sql(sql)
        self.assertEqual(tables[0]["table_name"], "Silver.dbo.orders")


class TestGraphAndDepth(unittest.TestCase):
    def test_find_root_sources(self):
        g = nx.DiGraph()
        g.add_edges_from([("A", "B"), ("B", "C"), ("D", "C")])
        roots = set(find_root_sources(g))
        self.assertEqual(roots, {"A", "D"})

    def test_calculate_lineage_depth_direct(self):
        g = nx.DiGraph()
        g.add_edges_from([
            ("oracle.SALES.ORDERS", "bronze.dbo.orders"),
            ("bronze.dbo.orders", "silver.dbo.orders"),
        ])
        depth, path = calculate_lineage_depth_and_path(g, "silver.dbo.orders", "bronze.dbo.orders", "direct")
        self.assertEqual(depth, 2)
        self.assertIn("oracle.SALES.ORDERS", path)

    def test_calculate_lineage_depth_secondary(self):
        g = nx.DiGraph()
        g.add_edges_from([("silver.dbo.dim_customer", "gold.dbo.fact_sales")])
        depth, path = calculate_lineage_depth_and_path(g, "gold.dbo.fact_sales", "silver.dbo.dim_customer", "join")
        self.assertEqual(depth, 1)
        self.assertIn("→", path)

    def test_build_lineage_graph_simple(self):
        orch_records = [_orch_row(Table_ID=1, Target_Datastore="silver", Target_Entity="dbo.orders")]
        primary_by_table = {1: [_cfg_row(Configuration_Name="table_name", Configuration_Value="bronze.dbo.orders")]}
        g = build_lineage_graph(orch_records, primary_by_table, {})
        self.assertIn("bronze.dbo.orders", g.nodes())
        self.assertIn("silver.dbo.orders", g.nodes())
        self.assertGreaterEqual(g.number_of_edges(), 1)

    def test_build_lineage_graph_custom_file_ingestion_keeps_direct_source_target(self):
        orch_records = [_orch_row(Table_ID=1, Target_Datastore="silver", Target_Entity="dbo.orders")]
        primary_by_table = {
            1: [
                _cfg_row(Configuration_Name="source", Configuration_Value="sftp"),
                _cfg_row(Configuration_Name="datastore_name", Configuration_Value="sftp_uploads"),
                _cfg_row(Configuration_Name="sftp_wildcard_folder_path", Configuration_Value="/uploads/data"),
                _cfg_row(Configuration_Name="sftp_wildcard_file_name", Configuration_Value="*.csv"),
                _cfg_row(Configuration_Name="custom_file_ingestion_function", Configuration_Value="PARSE_CSV"),
                _cfg_row(Configuration_Name="custom_file_ingestion_function_notebook", Configuration_Value="NB_Custom_File_Ingestion"),
            ]
        }

        g = build_lineage_graph(orch_records, primary_by_table, {}, extract_custom_transformation_function_lineage=True)

        direct_edge = g.get_edge_data("sftp_uploads.sftp:/uploads/data/*.csv", "silver.dbo.orders")
        self.assertIsNotNone(direct_edge)
        self.assertIn("custom_file_ingestion_function: PARSE_CSV", direct_edge.get("transformation_applied", ""))
        self.assertEqual(direct_edge.get("relationship_type"), "direct")

        custom_ingestion_edges = [
            d for _, _, d in g.edges(data=True)
            if "custom_file_ingestion_function" in str(d.get("relationship_type", ""))
        ]
        self.assertEqual(custom_ingestion_edges, [])


class TestNarrativesAndFingerprinting(unittest.TestCase):
    def test_generate_lineage_summary_cross_trigger(self):
        rec = {
            "Source_Entity": "bronze.dbo.orders",
            "Target_Entity": "silver.dbo.orders",
            "Source_Medallion_Layer": "Bronze",
            "Target_Medallion_Layer": "Silver",
            "Relationship_Type": "direct",
            "Lineage_Depth": 2,
            "Transformation_Applied": "cleanse_data,derived_column",
            "Is_Cross_Trigger": True,
        }
        out = generate_lineage_summary(rec)
        self.assertIn("Cross-trigger", out)
        self.assertIn("Depth 2", out)

    def test_generate_target_narrative_no_data(self):
        out = generate_target_lineage_narrative([], "gold.dbo.fact_sales")
        self.assertIn("No lineage data", out)

    def test_generate_target_narrative_external_origin(self):
        recs = [{
            "Source_Entity": "SALES.ORDERS",
            "Target_Entity": "gold.dbo.fact_sales",
            "Source_Medallion_Layer": "External",
            "Target_Medallion_Layer": "Gold",
            "Relationship_Type": "direct",
            "Lineage_Depth": 3,
            "Lineage_Path": "oracle.SALES.ORDERS → bronze.dbo.orders → silver.dbo.orders → gold.dbo.fact_sales",
            "Transformation_Applied": "cleanse_data",
        }]
        out = generate_target_lineage_narrative(recs, "gold.dbo.fact_sales")
        self.assertIn("gold.dbo.fact_sales", out)

    def test_generate_lineage_summary_custom_transformation_wording(self):
        rec = {
            "Source_Entity": "silver.dbo.orders",
            "Target_Entity": "gold.dbo.fact_sales",
            "Source_Medallion_Layer": "Silver",
            "Target_Medallion_Layer": "Gold",
            "Relationship_Type": "custom_transformation_function (APPLY_RULES)",
            "Lineage_Depth": 2,
            "Transformation_Applied": "custom_transformation_function: APPLY_RULES",
            "Is_Cross_Trigger": False,
        }
        out = generate_lineage_summary(rec)
        self.assertIn("custom transformation", out)
        self.assertNotIn("custom ingestion", out)

    def test_generate_source_narrative_with_targets(self):
        recs = [{"Source_Entity": "bronze.dbo.orders", "Target_Entity": "silver.dbo.orders", "Lineage_Depth": 1}]
        cache = {"silver.dbo.orders": "silver narrative"}
        out = generate_source_narrative("bronze.dbo.orders", recs, cache)
        self.assertIn("bronze.dbo.orders", out)

    def test_compute_lineage_fingerprint_stable(self):
        recs = [{"Source_Entity": "A", "Target_Entity": "B"}]
        self.assertEqual(compute_lineage_fingerprint(recs), compute_lineage_fingerprint(recs))

    def test_compute_table_fingerprints_and_detect_changes(self):
        current = [
            {"Target_Table_ID": 1, "Source_Entity": "A", "Target_Entity": "B"},
            {"Target_Table_ID": 2, "Source_Entity": "C", "Target_Entity": "D"},
        ]
        previous = [
            {"Target_Table_ID": 1, "Source_Entity": "A", "Target_Entity": "B"},
            {"Target_Table_ID": 2, "Source_Entity": "C", "Target_Entity": "X"},
            {"Target_Table_ID": 3, "Source_Entity": "M", "Target_Entity": "N"},
        ]
        changes = detect_table_level_changes(current, previous)
        self.assertEqual(changes["unchanged"], [1])
        self.assertEqual(changes["changed"], [2])
        self.assertEqual(changes["removed"], [3])
        self.assertEqual(changes["added"], [])


class TestGrouping(unittest.TestCase):
    def test_compute_lineage_groups_disconnected_components(self):
        g = nx.DiGraph()
        g.add_edges_from([("A", "B"), ("C", "D")])
        groups = compute_lineage_groups(g)
        self.assertNotEqual(groups["A"]["group_id"], groups["C"]["group_id"])

    def test_compute_lineage_groups_table_count_excludes_file_nodes(self):
        g = nx.DiGraph()
        g.add_node("sftp_uploads.sftp:/uploads/data/*.csv", entity_name="sftp:/uploads/data/*.csv", datastore="sftp_uploads", medallion_layer="External")
        g.add_node("bronze.files/orders", entity_name="Files/orders", datastore="bronze", medallion_layer="Bronze")
        g.add_node("silver.dbo.orders", entity_name="dbo.orders", datastore="silver", medallion_layer="Silver")
        g.add_edge("sftp_uploads.sftp:/uploads/data/*.csv", "bronze.files/orders")
        g.add_edge("bronze.files/orders", "silver.dbo.orders")

        groups = compute_lineage_groups(g)
        self.assertEqual(groups["silver.dbo.orders"]["group_size"], 3)
        self.assertEqual(groups["silver.dbo.orders"]["group_table_count"], 1)

    def test_compute_lineage_groups_case_mismatch_stays_single_group(self):
        orch_records = [
            _orch_row(Table_ID=1, Target_Datastore="bronze", Target_Entity="dbo.CREW_MANHOURS", Trigger_Name="TRG_BRONZE"),
            _orch_row(Table_ID=2, Target_Datastore="silver", Target_Entity="dbo.slr_crew_manhours", Trigger_Name="TRG_SILVER"),
        ]
        primary_by_table = {
            1: [
                _cfg_row(Table_ID=1, Configuration_Name="source", Configuration_Value="oracle"),
                _cfg_row(Table_ID=1, Configuration_Name="schema_name", Configuration_Value="CREW_OWN"),
                _cfg_row(Table_ID=1, Configuration_Name="table_name", Configuration_Value="CREW_MANHOURS"),
            ],
            2: [
                _cfg_row(Table_ID=2, Configuration_Name="table_name", Configuration_Value="bronze.dbo.crew_manhours"),
                _cfg_row(Table_ID=2, Configuration_Name="datastore_name", Configuration_Value="bronze"),
            ],
        }

        g = build_lineage_graph(orch_records, primary_by_table, {})
        groups = compute_lineage_groups(g)

        bronze_group = groups["bronze.dbo.crew_manhours"]["group_id"]
        silver_group = groups["silver.dbo.slr_crew_manhours"]["group_id"]
        self.assertEqual(bronze_group, silver_group)

    def test_generate_group_narrative(self):
        g = nx.DiGraph()
        g.add_edge("oracle.SALES.ORDERS", "bronze.dbo.orders")
        g.add_edge("bronze.dbo.orders", "silver.dbo.orders")
        g.nodes["oracle.SALES.ORDERS"].update({"medallion_layer": "External", "entity_name": "SALES.ORDERS"})
        g.nodes["bronze.dbo.orders"].update({"medallion_layer": "Bronze", "entity_name": "dbo.orders"})
        g.nodes["silver.dbo.orders"].update({"medallion_layer": "Silver", "entity_name": "dbo.orders"})

        info = {
            "group_id": "LG_0001",
            "group_size": 3,
            "group_roots": ["oracle.SALES.ORDERS"],
            "group_leaves": ["silver.dbo.orders"],
        }
        out = generate_lineage_group_narrative(info, g, [{"Source_Entity": "dbo.orders", "Target_Entity": "dbo.orders", "Trigger_Name": "OrdersTrigger"}])
        self.assertIn("LG_0001", out)
        self.assertIn("connected entities", out)


class TestPrepareBridgeFunctions(unittest.TestCase):
    def test_prepare_graph_inputs_active_filter_and_maps(self):
        spark_session = _get_spark_or_skip(self)
        orch_df = spark_session.createDataFrame([
            {"Table_ID": 1, "Ingestion_Active": 1},
            {"Table_ID": 2, "Ingestion_Active": 0},
        ])
        primary_df = spark_session.createDataFrame([
            {"Table_ID": 1, "Configuration_Category": "source_details", "Configuration_Name": "table_name", "Configuration_Value": "bronze.dbo.orders"},
            {"Table_ID": 2, "Configuration_Category": "other", "Configuration_Name": "x", "Configuration_Value": "y"},
        ])
        advanced_df = spark_session.createDataFrame([
            {
                "Table_ID": 1,
                "Configuration_Category": "data_transformation_steps",
                "Configuration_Name": "join_data",
                "Configuration_Attribute_Name": "right_table_name",
                "Configuration_Attribute_Value": "silver.dbo.dim_customer",
                "Configuration_Name_Instance_Number": 1,
            },
        ])

        orch_records, primary_map, advanced_map = prepare_graph_inputs(orch_df, primary_df, advanced_df)

        self.assertEqual(len(orch_records), 1)
        self.assertEqual(orch_records[0].Table_ID, 1)
        self.assertIn(1, primary_map)
        self.assertIn(1, advanced_map)

    def test_prepare_log_lookups_returns_processed_records(self):
        spark_session = _get_spark_or_skip(self)
        logs_df = spark_session.createDataFrame([
            {"Table_ID": 1, "Ingestion_Status": "Processed", "Trigger_Name": "T1", "Trigger_Execution_ID": "E1", "Source_Type": "oracle", "Target_Type": "lakehouse"},
            {"Table_ID": 2, "Ingestion_Status": "Processed", "Trigger_Name": "T2", "Trigger_Execution_ID": "E2", "Source_Type": "file", "Target_Type": "lakehouse"},
            {"Table_ID": 3, "Ingestion_Status": "Failed", "Trigger_Name": "T1", "Trigger_Execution_ID": "E1", "Source_Type": "oracle", "Target_Type": "warehouse"},
        ])

        tables, source_lookup, target_lookup = prepare_log_lookups(logs_df)

        self.assertEqual(tables, {1, 2})
        self.assertEqual(source_lookup[1], "oracle")
        self.assertEqual(source_lookup[2], "file")
        self.assertEqual(target_lookup[1], "lakehouse")
        self.assertEqual(target_lookup[2], "lakehouse")


class TestGenerateRecordsAndFingerprintEdges(unittest.TestCase):
    def test_generate_lineage_records_skips_tables_without_logs(self):
        g = nx.DiGraph()
        g.add_node("bronze.dbo.orders", entity_name="dbo.orders", datastore="bronze", medallion_layer="Bronze", system_type="delta_table")
        g.add_node("silver.dbo.orders", entity_name="dbo.orders", datastore="silver", medallion_layer="Silver", system_type="delta_table")
        g.add_edge(
            "bronze.dbo.orders",
            "silver.dbo.orders",
            table_id=1,
            trigger_name="T1",
            relationship_type="direct",
            transformation_applied="cleanse_data"
        )

        workspace_vars = {
            "bronze_datastore_workspace_name": "BronzeWS",
            "bronze_datastore_workspace_id": "w1",
            "bronze_datastore_id": "d1",
            "silver_datastore_workspace_name": "SilverWS",
            "silver_datastore_workspace_id": "w2",
            "silver_datastore_id": "d2",
        }
        orch_lookup = {1: _orch_row(Table_ID=1, Target_Datastore="silver", Target_Entity="dbo.orders")}
        primary_source_by_table = {1: [
            _cfg_row(Configuration_Name="table_name", Configuration_Value="bronze.dbo.orders"),
            _cfg_row(Configuration_Name="datastore_name", Configuration_Value="bronze"),
        ]}

        records = generate_lineage_records(
            g,
            tables_with_logs=set(),
            source_type_lookup={1: "delta_table"},
            target_type_lookup={1: "lakehouse"},
            orch_lookup=orch_lookup,
            primary_source_by_table=primary_source_by_table,
            workspace_variables=workspace_vars,
            lineage_groups=compute_lineage_groups(g),
            lineage_version=2,
        )
        self.assertEqual(records, [])

    def test_generate_lineage_records_populates_core_fields(self):
        g = nx.DiGraph()
        g.add_node("bronze.dbo.orders", entity_name="dbo.orders", datastore="bronze", medallion_layer="Bronze", system_type="delta_table")
        g.add_node("silver.dbo.orders", entity_name="dbo.orders", datastore="silver", medallion_layer="Silver", system_type="delta_table")
        g.add_edge(
            "bronze.dbo.orders",
            "silver.dbo.orders",
            table_id=1,
            trigger_name="T1",
            relationship_type="direct",
            transformation_applied="cleanse_data"
        )
        workspace_vars = {
            "bronze_datastore_workspace_name": "BronzeWS",
            "bronze_datastore_workspace_id": "w1",
            "bronze_datastore_id": "d1",
            "silver_datastore_workspace_name": "SilverWS",
            "silver_datastore_workspace_id": "w2",
            "silver_datastore_id": "d2",
        }
        orch_lookup = {1: _orch_row(Table_ID=1, Target_Datastore="silver", Target_Entity="dbo.orders")}
        primary_source_by_table = {1: [
            _cfg_row(Configuration_Name="table_name", Configuration_Value="bronze.dbo.orders"),
            _cfg_row(Configuration_Name="datastore_name", Configuration_Value="bronze"),
        ]}

        records = generate_lineage_records(
            g,
            tables_with_logs={1},
            source_type_lookup={1: "delta_table"},
            target_type_lookup={1: "lakehouse"},
            orch_lookup=orch_lookup,
            primary_source_by_table=primary_source_by_table,
            workspace_variables=workspace_vars,
            lineage_groups=compute_lineage_groups(g),
            lineage_version=3,
        )
        self.assertEqual(len(records), 1)
        self.assertIsNone(records[0]["Source_Table_ID"])
        self.assertEqual(records[0]["Target_Table_ID"], 1)
        self.assertEqual(records[0]["Source_Type"], "Fabric Lakehouse (Tables)")
        self.assertEqual(records[0]["Lineage_Version"], 3)
        self.assertEqual(records[0]["Trigger_Name"], "T1")

    def test_generate_lineage_records_infers_target_type_from_target_entity(self):
        g = nx.DiGraph()
        g.add_node("bronze.dbo.orders", entity_name="dbo.orders", datastore="bronze", medallion_layer="Bronze", system_type="delta_table")
        g.add_node("silver.dbo.orders", entity_name="dbo.orders", datastore="silver", medallion_layer="Silver", system_type="delta_table")
        g.add_edge(
            "bronze.dbo.orders",
            "silver.dbo.orders",
            table_id=1,
            trigger_name="T1",
            relationship_type="direct",
            transformation_applied="cleanse_data"
        )

        workspace_vars = {
            "bronze_datastore_workspace_name": "BronzeWS",
            "bronze_datastore_workspace_id": "w1",
            "bronze_datastore_id": "d1",
            "silver_datastore_workspace_name": "SilverWS",
            "silver_datastore_workspace_id": "w2",
            "silver_datastore_id": "d2",
        }
        orch_lookup = {1: _orch_row(Table_ID=1, Target_Datastore="silver", Target_Entity="dbo.orders")}
        primary_source_by_table = {1: [
            _cfg_row(Configuration_Name="table_name", Configuration_Value="bronze.dbo.orders"),
            _cfg_row(Configuration_Name="datastore_name", Configuration_Value="bronze"),
        ]}

        records = generate_lineage_records(
            g,
            tables_with_logs={1},
            source_type_lookup={1: "delta_table"},
            target_type_lookup={1: "Fabric Lakehouse (Files)"},
            orch_lookup=orch_lookup,
            primary_source_by_table=primary_source_by_table,
            workspace_variables=workspace_vars,
            lineage_groups=compute_lineage_groups(g),
            lineage_version=3,
        )

        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["Target_Type"], "Fabric Lakehouse (Tables)")

    def test_generate_lineage_records_populates_source_table_id_for_internal_upstream(self):
        g = nx.DiGraph()
        g.add_node("bronze.dbo.orders", entity_name="dbo.orders", datastore="bronze", medallion_layer="Bronze", system_type="delta_table")
        g.add_node("silver.dbo.orders", entity_name="dbo.orders", datastore="silver", medallion_layer="Silver", system_type="delta_table")
        g.add_node("gold.dbo.fact_orders", entity_name="dbo.fact_orders", datastore="gold", medallion_layer="Gold", system_type="delta_table")

        g.add_edge(
            "bronze.dbo.orders",
            "silver.dbo.orders",
            table_id=1,
            trigger_name="T1",
            relationship_type="direct",
            transformation_applied="cleanse_data"
        )
        g.add_edge(
            "silver.dbo.orders",
            "gold.dbo.fact_orders",
            table_id=2,
            trigger_name="T2",
            relationship_type="direct",
            transformation_applied="aggregate"
        )

        workspace_vars = {
            "bronze_datastore_workspace_name": "BronzeWS",
            "bronze_datastore_workspace_id": "w1",
            "bronze_datastore_id": "d1",
            "silver_datastore_workspace_name": "SilverWS",
            "silver_datastore_workspace_id": "w2",
            "silver_datastore_id": "d2",
            "gold_datastore_workspace_name": "GoldWS",
            "gold_datastore_workspace_id": "w3",
            "gold_datastore_id": "d3",
        }
        orch_lookup = {
            1: _orch_row(Table_ID=1, Target_Datastore="silver", Target_Entity="dbo.orders"),
            2: _orch_row(Table_ID=2, Target_Datastore="gold", Target_Entity="dbo.fact_orders"),
        }
        primary_source_by_table = {
            1: [
                _cfg_row(Configuration_Name="table_name", Configuration_Value="bronze.dbo.orders"),
                _cfg_row(Configuration_Name="datastore_name", Configuration_Value="bronze"),
            ],
            2: [
                _cfg_row(Table_ID=2, Configuration_Name="table_name", Configuration_Value="silver.dbo.orders"),
                _cfg_row(Table_ID=2, Configuration_Name="datastore_name", Configuration_Value="silver"),
            ],
        }

        records = generate_lineage_records(
            g,
            tables_with_logs={1, 2},
            source_type_lookup={1: "delta_table", 2: "delta_table"},
            target_type_lookup={1: "lakehouse", 2: "lakehouse"},
            orch_lookup=orch_lookup,
            primary_source_by_table=primary_source_by_table,
            workspace_variables=workspace_vars,
            lineage_groups=compute_lineage_groups(g),
            lineage_version=5,
        )

        downstream_record = next(r for r in records if r["Target_Table_ID"] == 2)
        self.assertEqual(downstream_record["Source_Table_ID"], 1)
        self.assertEqual(downstream_record["Target_Table_ID"], 2)

    def test_generate_lineage_records_populates_source_table_id_cross_trigger_case_mismatch(self):
        g = nx.DiGraph()
        g.add_node("BRONZE.DBO.ORDERS", entity_name="dbo.orders", datastore="BRONZE", medallion_layer="Bronze", system_type="delta_table")
        g.add_node("silver.dbo.orders", entity_name="dbo.orders", datastore="silver", medallion_layer="Silver", system_type="delta_table")
        g.add_node("gold.dbo.fact_orders", entity_name="dbo.fact_orders", datastore="gold", medallion_layer="Gold", system_type="delta_table")

        # Trigger A (bronze -> silver)
        g.add_edge(
            "BRONZE.DBO.ORDERS",
            "silver.dbo.orders",
            table_id=1,
            trigger_name="TRG_A",
            relationship_type="direct",
            transformation_applied="cleanse_data"
        )
        # Trigger B (silver -> gold)
        g.add_edge(
            "silver.dbo.orders",
            "gold.dbo.fact_orders",
            table_id=2,
            trigger_name="TRG_B",
            relationship_type="direct",
            transformation_applied="aggregate"
        )

        workspace_vars = {
            "bronze_datastore_workspace_name": "BronzeWS",
            "bronze_datastore_workspace_id": "w1",
            "bronze_datastore_id": "d1",
            "silver_datastore_workspace_name": "SilverWS",
            "silver_datastore_workspace_id": "w2",
            "silver_datastore_id": "d2",
            "gold_datastore_workspace_name": "GoldWS",
            "gold_datastore_workspace_id": "w3",
            "gold_datastore_id": "d3",
        }
        orch_lookup = {
            1: _orch_row(Table_ID=1, Target_Datastore="silver", Target_Entity="dbo.orders"),
            2: _orch_row(Table_ID=2, Target_Datastore="gold", Target_Entity="dbo.fact_orders"),
        }
        primary_source_by_table = {
            1: [
                _cfg_row(Configuration_Name="table_name", Configuration_Value="bronze.dbo.orders"),
                _cfg_row(Configuration_Name="datastore_name", Configuration_Value="bronze"),
            ],
            2: [
                _cfg_row(Table_ID=2, Configuration_Name="table_name", Configuration_Value="silver.dbo.orders"),
                _cfg_row(Table_ID=2, Configuration_Name="datastore_name", Configuration_Value="silver"),
            ],
        }

        records = generate_lineage_records(
            g,
            tables_with_logs={1, 2},
            source_type_lookup={1: "delta_table", 2: "delta_table"},
            target_type_lookup={1: "lakehouse", 2: "lakehouse"},
            orch_lookup=orch_lookup,
            primary_source_by_table=primary_source_by_table,
            workspace_variables=workspace_vars,
            lineage_groups=compute_lineage_groups(g),
            lineage_version=5,
        )

        downstream_record = next(r for r in records if r["Target_Table_ID"] == 2)
        self.assertEqual(downstream_record["Source_Table_ID"], 1)

    def test_generate_lineage_records_resolves_target_table_id_when_edge_table_id_missing(self):
        g = nx.DiGraph()
        g.add_node("bronze.dbo.orders", entity_name="dbo.orders", datastore="bronze", medallion_layer="Bronze", system_type="delta_table")
        g.add_node("silver.dbo.orders", entity_name="dbo.orders", datastore="silver", medallion_layer="Silver", system_type="delta_table")
        g.add_edge(
            "bronze.dbo.orders",
            "silver.dbo.orders",
            trigger_name="T1",
            relationship_type="direct",
            transformation_applied="cleanse_data"
        )

        workspace_vars = {
            "bronze_datastore_workspace_name": "BronzeWS",
            "bronze_datastore_workspace_id": "w1",
            "bronze_datastore_id": "d1",
            "silver_datastore_workspace_name": "SilverWS",
            "silver_datastore_workspace_id": "w2",
            "silver_datastore_id": "d2",
        }
        orch_lookup = {1: _orch_row(Table_ID=1, Target_Datastore="silver", Target_Entity="dbo.orders")}
        primary_source_by_table = {1: [
            _cfg_row(Configuration_Name="table_name", Configuration_Value="bronze.dbo.orders"),
            _cfg_row(Configuration_Name="datastore_name", Configuration_Value="bronze"),
        ]}

        records = generate_lineage_records(
            g,
            tables_with_logs={1},
            source_type_lookup={1: "delta_table"},
            target_type_lookup={1: "lakehouse"},
            orch_lookup=orch_lookup,
            primary_source_by_table=primary_source_by_table,
            workspace_variables=workspace_vars,
            lineage_groups=compute_lineage_groups(g),
            lineage_version=4,
        )

        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["Target_Table_ID"], 1)

    def test_generate_lineage_records_keeps_direct_sftp_source_type(self):
        g = nx.DiGraph()
        g.add_node("sftp_uploads.sftp:/uploads/data/*.csv", entity_name="sftp:/uploads/data/*.csv", datastore="sftp_uploads", medallion_layer="External", system_type="sftp")
        g.add_node("bronze.files/orders", entity_name="Files/orders", datastore="bronze", medallion_layer="Bronze", system_type="file")
        g.add_edge(
            "sftp_uploads.sftp:/uploads/data/*.csv",
            "bronze.files/orders",
            table_id=1,
            trigger_name="T1",
            relationship_type="direct",
            transformation_applied="ingest"
        )

        workspace_vars = {
            "bronze_datastore_workspace_name": "BronzeWS",
            "bronze_datastore_workspace_id": "w1",
            "bronze_datastore_id": "d1",
            "sftp_uploads_datastore_workspace_name": "SftpWS",
            "sftp_uploads_datastore_workspace_id": "w2",
            "sftp_uploads_datastore_id": "d2",
        }
        orch_lookup = {1: _orch_row(Table_ID=1, Target_Datastore="bronze", Target_Entity="Files/orders")}
        primary_source_by_table = {1: [
            _cfg_row(Configuration_Name="source", Configuration_Value="sftp"),
            _cfg_row(Configuration_Name="datastore_name", Configuration_Value="sftp_uploads"),
            _cfg_row(Configuration_Name="sftp_wildcard_folder_path", Configuration_Value="/uploads/data"),
            _cfg_row(Configuration_Name="sftp_wildcard_file_name", Configuration_Value="*.csv"),
        ]}

        records = generate_lineage_records(
            g,
            tables_with_logs={1},
            source_type_lookup={1: "Fabric Lakehouse (Files)"},
            target_type_lookup={1: "Fabric Lakehouse (Files)"},
            orch_lookup=orch_lookup,
            primary_source_by_table=primary_source_by_table,
            workspace_variables=workspace_vars,
            lineage_groups=compute_lineage_groups(g),
            lineage_version=4,
        )

        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["Source_Type"], "sftp")

    def test_generate_lineage_records_uses_group_table_count(self):
        g = nx.DiGraph()
        g.add_node("sftp_uploads.sftp:/uploads/data/*.csv", entity_name="sftp:/uploads/data/*.csv", datastore="sftp_uploads", medallion_layer="External", system_type="sftp")
        g.add_node("silver.dbo.orders", entity_name="dbo.orders", datastore="silver", medallion_layer="Silver", system_type="delta_table")
        g.add_edge(
            "sftp_uploads.sftp:/uploads/data/*.csv",
            "silver.dbo.orders",
            table_id=1,
            trigger_name="T1",
            relationship_type="direct",
            transformation_applied="custom_file_ingestion_function: PARSE"
        )

        workspace_vars = {
            "silver_datastore_workspace_name": "SilverWS",
            "silver_datastore_workspace_id": "w1",
            "silver_datastore_id": "d1",
            "sftp_uploads_datastore_workspace_name": "SftpWS",
            "sftp_uploads_datastore_workspace_id": "w2",
            "sftp_uploads_datastore_id": "d2",
        }
        orch_lookup = {1: _orch_row(Table_ID=1, Target_Datastore="silver", Target_Entity="dbo.orders")}
        primary_source_by_table = {1: [
            _cfg_row(Configuration_Name="source", Configuration_Value="sftp"),
            _cfg_row(Configuration_Name="datastore_name", Configuration_Value="sftp_uploads"),
            _cfg_row(Configuration_Name="sftp_wildcard_folder_path", Configuration_Value="/uploads/data"),
            _cfg_row(Configuration_Name="sftp_wildcard_file_name", Configuration_Value="*.csv"),
        ]}

        records = generate_lineage_records(
            g,
            tables_with_logs={1},
            source_type_lookup={1: "sftp"},
            target_type_lookup={1: "lakehouse"},
            orch_lookup=orch_lookup,
            primary_source_by_table=primary_source_by_table,
            workspace_variables=workspace_vars,
            lineage_groups=compute_lineage_groups(g),
            lineage_version=7,
        )

        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["Lineage_Group_Table_Count"], 1)

    def test_validate_lineage_record_ids_allows_null_source_table_id(self):
        records = [
            {
                "Source_Table_ID": None,
                "Target_Table_ID": 101,
                "Source_Entity": "SALES.ORDERS",
                "Target_Entity": "dbo.orders",
            }
        ]

        validate_lineage_record_ids(records)

    def test_validate_lineage_record_ids_raises_when_target_table_id_missing(self):
        records = [
            {
                "Source_Table_ID": 12,
                "Target_Table_ID": None,
                "Source_Entity": "dbo.orders",
                "Target_Entity": "dbo.fact_orders",
            }
        ]

        with self.assertRaises(ValueError) as err:
            validate_lineage_record_ids(records)
        self.assertIn("Target_Table_ID is required", str(err.exception))

    def test_generate_lineage_records_backfills_source_location_from_node_when_direct_source_details_incomplete(self):
        g = nx.DiGraph()
        g.add_node("bronze.dbo.orders", entity_name="dbo.orders", datastore="bronze", medallion_layer="Bronze", system_type="delta_table")
        g.add_node("silver.dbo.orders", entity_name="dbo.orders", datastore="silver", medallion_layer="Silver", system_type="delta_table")
        g.add_edge(
            "bronze.dbo.orders",
            "silver.dbo.orders",
            table_id=1,
            trigger_name="T1",
            relationship_type="direct",
            transformation_applied="cleanse_data"
        )

        workspace_vars = {
            "bronze_datastore_workspace_name": "BronzeWS",
            "bronze_datastore_workspace_id": "w1",
            "bronze_datastore_id": "d1",
            "silver_datastore_workspace_name": "SilverWS",
            "silver_datastore_workspace_id": "w2",
            "silver_datastore_id": "d2",
        }
        orch_lookup = {1: _orch_row(Table_ID=1, Target_Datastore="silver", Target_Entity="dbo.orders")}

        # Intentionally omit datastore_name so extract_extended_source_details cannot build source location.
        primary_source_by_table = {1: [
            _cfg_row(Configuration_Name="table_name", Configuration_Value="bronze.dbo.orders"),
        ]}

        records = generate_lineage_records(
            g,
            tables_with_logs={1},
            source_type_lookup={1: "Fabric Lakehouse (Tables)"},
            target_type_lookup={1: "lakehouse"},
            orch_lookup=orch_lookup,
            primary_source_by_table=primary_source_by_table,
            workspace_variables=workspace_vars,
            lineage_groups=compute_lineage_groups(g),
            lineage_version=3,
        )

        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["Source_Workspace_Name"], "BronzeWS")
        self.assertEqual(
            records[0]["Source_ABFSS_Path"],
            "abfss://w1@onelake.dfs.fabric.microsoft.com/d1/Tables/dbo/orders"
        )

    def test_compute_table_fingerprints_direct(self):
        records = [
            {"Target_Table_ID": 10, "Source_Entity": "A", "Target_Entity": "B", "Lineage_Path": "A → B"},
            {"Target_Table_ID": 10, "Source_Entity": "C", "Target_Entity": "D", "Lineage_Path": "C → D"},
            {"Target_Table_ID": 20, "Source_Entity": "X", "Target_Entity": "Y", "Lineage_Path": "X → Y"},
        ]
        fps = compute_table_fingerprints(records)
        self.assertIn(10, fps)
        self.assertIn(20, fps)
        self.assertNotEqual(fps[10], fps[20])


class TestHighRowCountScenarios(unittest.TestCase):
    def test_compute_table_fingerprints_many_rows(self):
        records = []
        # 100 tables, 10 lineage rows each = 1000 records
        for table_id in range(1, 101):
            for i in range(10):
                records.append({
                    "Target_Table_ID": table_id,
                    "Source_Entity": f"source_{table_id}_{i}",
                    "Source_Datastore": "bronze",
                    "Source_Medallion_Layer": "Bronze",
                    "Target_Entity": f"target_{table_id}",
                    "Target_Datastore": "silver",
                    "Target_Medallion_Layer": "Silver",
                    "Relationship_Type": "direct",
                    "Transformation_Applied": "cleanse_data",
                    "Lineage_Path": f"source_{table_id}_{i} → target_{table_id}",
                })

        fps = compute_table_fingerprints(records)
        self.assertEqual(len(fps), 100)
        self.assertTrue(all(table_id in fps for table_id in range(1, 101)))

    def test_detect_table_level_changes_many_rows(self):
        previous = []
        current = []

        # Baseline: 1..80 unchanged
        for table_id in range(1, 81):
            row = {
                "Target_Table_ID": table_id,
                "Source_Entity": f"s_{table_id}",
                "Target_Entity": f"t_{table_id}",
                "Lineage_Path": f"s_{table_id} → t_{table_id}",
            }
            previous.append(dict(row))
            current.append(dict(row))

        # Changed: 81..90
        for table_id in range(81, 91):
            previous.append({
                "Target_Table_ID": table_id,
                "Source_Entity": f"s_{table_id}",
                "Target_Entity": f"t_{table_id}",
                "Lineage_Path": f"s_{table_id} → t_{table_id}",
            })
            current.append({
                "Target_Table_ID": table_id,
                "Source_Entity": f"s_{table_id}",
                "Target_Entity": f"t_{table_id}_changed",
                "Lineage_Path": f"s_{table_id} → t_{table_id}_changed",
            })

        # Removed: 91..95 (present only in previous)
        for table_id in range(91, 96):
            previous.append({
                "Target_Table_ID": table_id,
                "Source_Entity": f"s_{table_id}",
                "Target_Entity": f"t_{table_id}",
                "Lineage_Path": f"s_{table_id} → t_{table_id}",
            })

        # Added: 96..100 (present only in current)
        for table_id in range(96, 101):
            current.append({
                "Target_Table_ID": table_id,
                "Source_Entity": f"s_{table_id}",
                "Target_Entity": f"t_{table_id}",
                "Lineage_Path": f"s_{table_id} → t_{table_id}",
            })

        changes = detect_table_level_changes(current, previous)

        self.assertEqual(changes["unchanged"], list(range(1, 81)))
        self.assertEqual(changes["changed"], list(range(81, 91)))
        self.assertEqual(changes["removed"], list(range(91, 96)))
        self.assertEqual(changes["added"], list(range(96, 101)))

    def test_build_lineage_persistence_plan_first_run(self):
        current_records = [
            {"Target_Table_ID": 1, "Source_Entity": "A", "Target_Entity": "B"},
            {"Target_Table_ID": 2, "Source_Entity": "C", "Target_Entity": "D"},
        ]

        plan = build_lineage_persistence_plan(current_records, previous_records=[], previous_version=0)

        self.assertTrue(plan["lineage_changed"])
        self.assertEqual(plan["lineage_version"], 1)
        self.assertEqual(len(plan["records_to_append"]), 2)
        self.assertTrue(all(r.get("Lineage_Version") == 1 for r in plan["records_to_append"]))

    def test_build_lineage_persistence_plan_no_changes(self):
        current_records = [
            {"Target_Table_ID": 1, "Source_Entity": "A", "Target_Entity": "B"},
        ]
        previous_records = [
            {"Target_Table_ID": 1, "Source_Entity": "A", "Target_Entity": "B"},
        ]

        plan = build_lineage_persistence_plan(current_records, previous_records, previous_version=3)

        self.assertFalse(plan["lineage_changed"])
        self.assertEqual(plan["lineage_version"], 3)
        self.assertEqual(plan["records_to_append"], [])
        self.assertEqual(plan["table_changes"]["unchanged"], [1])

    def test_build_lineage_persistence_plan_changed_and_added_only(self):
        current_records = [
            {"Target_Table_ID": 1, "Source_Entity": "A", "Target_Entity": "B_changed"},
            {"Target_Table_ID": 2, "Source_Entity": "C", "Target_Entity": "D"},
        ]
        previous_records = [
            {"Target_Table_ID": 1, "Source_Entity": "A", "Target_Entity": "B"},
        ]

        plan = build_lineage_persistence_plan(current_records, previous_records, previous_version=5)

        self.assertTrue(plan["lineage_changed"])
        self.assertEqual(plan["lineage_version"], 6)
        self.assertEqual(sorted(plan["table_changes"]["changed"]), [1])
        self.assertEqual(sorted(plan["table_changes"]["added"]), [2])
        self.assertEqual(sorted(r.get("Target_Table_ID") for r in plan["records_to_append"]), [1, 2])
        self.assertTrue(all(r.get("Lineage_Version") == 6 for r in plan["records_to_append"]))

    def test_generate_lineage_records_many_edges(self):
        g = nx.DiGraph()
        workspace_vars = {
            "bronze_datastore_workspace_name": "BronzeWS",
            "bronze_datastore_workspace_id": "w1",
            "bronze_datastore_id": "d1",
            "silver_datastore_workspace_name": "SilverWS",
            "silver_datastore_workspace_id": "w2",
            "silver_datastore_id": "d2",
        }

        orch_lookup = {}
        primary_source_by_table = {}
        tables_with_logs = set()
        source_type_lookup = {}
        target_type_lookup = {}

        # Build 200 independent edges/tables
        for table_id in range(1, 201):
            source_node_id = f"bronze.dbo.src_{table_id}"
            target_node_id = f"silver.dbo.tgt_{table_id}"
            g.add_node(source_node_id, entity_name=f"dbo.src_{table_id}", datastore="bronze", medallion_layer="Bronze", system_type="delta_table")
            g.add_node(target_node_id, entity_name=f"dbo.tgt_{table_id}", datastore="silver", medallion_layer="Silver", system_type="delta_table")
            g.add_edge(
                source_node_id,
                target_node_id,
                table_id=table_id,
                trigger_name=f"TRG_{table_id % 5}",
                relationship_type="direct",
                transformation_applied="cleanse_data",
            )

            orch_lookup[table_id] = _orch_row(Table_ID=table_id, Target_Datastore="silver", Target_Entity=f"dbo.tgt_{table_id}")
            primary_source_by_table[table_id] = [
                _cfg_row(Configuration_Name="table_name", Configuration_Value=source_node_id),
                _cfg_row(Configuration_Name="datastore_name", Configuration_Value="bronze"),
            ]
            tables_with_logs.add(table_id)
            source_type_lookup[table_id] = "delta_table"
            target_type_lookup[table_id] = "lakehouse"

        records = generate_lineage_records(
            g,
            tables_with_logs=tables_with_logs,
            source_type_lookup=source_type_lookup,
            target_type_lookup=target_type_lookup,
            orch_lookup=orch_lookup,
            primary_source_by_table=primary_source_by_table,
            workspace_variables=workspace_vars,
            lineage_groups=compute_lineage_groups(g),
            lineage_version=7,
        )

        self.assertEqual(len(records), 200)
        self.assertTrue(all(r["Lineage_Version"] == 7 for r in records))
        self.assertTrue(all(r["Relationship_Type"] == "direct" for r in records))
        self.assertTrue(all(r["Target_Table_ID"] in tables_with_logs for r in records))


class TestPerformanceGuardrail(unittest.TestCase):
    def test_generate_lineage_records_performance_guardrail(self):
        g = nx.DiGraph()
        workspace_vars = {
            "bronze_datastore_workspace_name": "BronzeWS",
            "bronze_datastore_workspace_id": "w1",
            "bronze_datastore_id": "d1",
            "silver_datastore_workspace_name": "SilverWS",
            "silver_datastore_workspace_id": "w2",
            "silver_datastore_id": "d2",
        }

        orch_lookup = {}
        primary_source_by_table = {}
        tables_with_logs = set()
        source_type_lookup = {}
        target_type_lookup = {}

        edge_count = 1000
        for table_id in range(1, edge_count + 1):
            source_node_id = f"bronze.dbo.src_perf_{table_id}"
            target_node_id = f"silver.dbo.tgt_perf_{table_id}"
            g.add_node(source_node_id, entity_name=f"dbo.src_perf_{table_id}", datastore="bronze", medallion_layer="Bronze", system_type="delta_table")
            g.add_node(target_node_id, entity_name=f"dbo.tgt_perf_{table_id}", datastore="silver", medallion_layer="Silver", system_type="delta_table")
            g.add_edge(
                source_node_id,
                target_node_id,
                table_id=table_id,
                trigger_name=f"TRG_{table_id % 10}",
                relationship_type="direct",
                transformation_applied="cleanse_data",
            )

            orch_lookup[table_id] = _orch_row(Table_ID=table_id, Target_Datastore="silver", Target_Entity=f"dbo.tgt_perf_{table_id}")
            primary_source_by_table[table_id] = [
                _cfg_row(Configuration_Name="table_name", Configuration_Value=source_node_id),
                _cfg_row(Configuration_Name="datastore_name", Configuration_Value="bronze"),
            ]
            tables_with_logs.add(table_id)
            source_type_lookup[table_id] = "delta_table"
            target_type_lookup[table_id] = "lakehouse"

        lineage_groups = compute_lineage_groups(g)
        started = time.perf_counter()
        records = generate_lineage_records(
            g,
            tables_with_logs=tables_with_logs,
            source_type_lookup=source_type_lookup,
            target_type_lookup=target_type_lookup,
            orch_lookup=orch_lookup,
            primary_source_by_table=primary_source_by_table,
            workspace_variables=workspace_vars,
            lineage_groups=lineage_groups,
            lineage_version=9,
        )
        elapsed_seconds = time.perf_counter() - started

        self.assertEqual(len(records), edge_count)
        max_seconds = float(os.getenv("LINEAGE_PERF_MAX_SECONDS", "8.0"))
        self.assertLessEqual(
            elapsed_seconds,
            max_seconds,
            msg=(
                f"Performance guardrail exceeded: generate_lineage_records took "
                f"{elapsed_seconds:.3f}s for {edge_count} edges (limit {max_seconds:.3f}s)."
            )
        )