from fabric_cicd import FabricWorkspace, publish_all_items, unpublish_all_orphan_items, append_feature_flag

# Initialize the FabricWorkspace object with the required parameters
# DO NOT edit the parameters below to match your Fabric workspace details.
# Those placeholders will be replaced with your actual workspace details when you the ci/cd script runs.
target_workspace = FabricWorkspace(
    workspace_id = "INSERT_WORKSPACEID",
    environment = "INSERT_ENVIRONMENT",
    repository_directory = "INSERT_GITFOLDERNAME/",
    item_type_in_scope = "INSERT_ITEMS_IN_SCOPE"
)

# Enable shortcut publishing so shortcuts defined in Lakehouse Git definitions are deployed
append_feature_flag("enable_shortcut_publish")

# Publish all items defined in item_type_in_scope
publish_all_items(target_workspace)

# Unpublish all items defined in item_type_in_scope not found in repository
unpublish_all_orphan_items(target_workspace)
