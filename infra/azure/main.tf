variable "subscription_id" { type = string }
variable "location" { default = "eastus2" }
variable "name" {
  type = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9]{4,17}$", var.name))
    error_message = "Usa de 5 a 18 caracteres en minúscula, comenzando por letra."
  }
}
variable "admin_name" { type = string }
variable "admin_object_id" { type = string }
variable "cluster_id" {
  description = "ID del clúster de Databricks con Unity Catalog. Activa el pipeline al proporcionarlo."
  type        = string
  default     = ""
}
resource "azurerm_resource_group" "rg" {
  name     = "rg-${var.name}"
  location = var.location
  tags     = { environment = "lab", project = "DataFlow" }
}
locals {
  group    = azurerm_resource_group.rg.name
  location = azurerm_resource_group.rg.location
  ready    = var.cluster_id == "" ? 0 : 1
}
resource "azurerm_storage_account" "lake" {
  name                            = "${var.name}lake"
  resource_group_name             = local.group
  location                        = local.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  account_kind                    = "StorageV2"
  is_hns_enabled                  = true
  min_tls_version                 = "TLS1_2"
  shared_access_key_enabled       = false
  allow_nested_items_to_be_public = false
}
resource "azurerm_storage_container" "data" {
  name                  = "dataflow"
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}
resource "azurerm_databricks_workspace" "spark" {
  name                = "dbw-${var.name}"
  resource_group_name = local.group
  location            = local.location
  sku                 = "premium"
}
resource "azurerm_databricks_access_connector" "uc" {
  name                = "uc-${var.name}"
  resource_group_name = local.group
  location            = local.location
  identity { type = "SystemAssigned" }
}
resource "azurerm_role_assignment" "lake" {
  scope                = azurerm_storage_container.data.resource_manager_id
  principal_id         = azurerm_databricks_access_connector.uc.identity[0].principal_id
  role_definition_name = "Storage Blob Data Contributor"
}
resource "azurerm_mssql_server" "sql" {
  name                          = "sql-${var.name}"
  resource_group_name           = local.group
  location                      = local.location
  version                       = "12.0"
  public_network_access_enabled = false
  minimum_tls_version           = "1.2"
  azuread_administrator {
    login_username              = var.admin_name
    object_id                   = var.admin_object_id
    azuread_authentication_only = true
  }
}
resource "azurerm_mssql_database" "mart" {
  name      = "dataflow"
  server_id = azurerm_mssql_server.sql.id
  sku_name  = "Basic"
}
resource "azurerm_data_factory" "adf" {
  name                            = "adf-${var.name}"
  location                        = local.location
  resource_group_name             = local.group
  managed_virtual_network_enabled = true
  identity { type = "SystemAssigned" }
}
resource "azurerm_data_factory_integration_runtime_azure" "ir" {
  name                    = "PrivateSql"
  data_factory_id         = azurerm_data_factory.adf.id
  location                = local.location
  virtual_network_enabled = true
}
resource "azurerm_data_factory_managed_private_endpoint" "sql" {
  name               = "mart"
  data_factory_id    = azurerm_data_factory.adf.id
  target_resource_id = azurerm_mssql_server.sql.id
  subresource_name   = "sqlServer"
  depends_on         = [azurerm_data_factory_integration_runtime_azure.ir]
}
resource "azurerm_data_factory_linked_custom_service" "sql" {
  name            = "GoldSql"
  data_factory_id = azurerm_data_factory.adf.id
  type            = "AzureSqlDatabase"
  integration_runtime { name = azurerm_data_factory_integration_runtime_azure.ir.name }
  type_properties_json = jsonencode({
    server                 = azurerm_mssql_server.sql.fully_qualified_domain_name
    database               = azurerm_mssql_database.mart.name
    authenticationType     = "SystemAssignedManagedIdentity"
    encrypt                = "mandatory"
    trustServerCertificate = false
  })
}
resource "azurerm_data_factory_linked_service_azure_databricks" "cluster" {
  count                      = local.ready
  name                       = "DeltaSpark"
  data_factory_id            = azurerm_data_factory.adf.id
  adb_domain                 = "https://${azurerm_databricks_workspace.spark.workspace_url}"
  msi_work_space_resource_id = azurerm_databricks_workspace.spark.id
  existing_cluster_id        = var.cluster_id
}
resource "azurerm_data_factory_pipeline" "reconcile" {
  count           = local.ready
  name            = "ReconcileWallet"
  data_factory_id = azurerm_data_factory.adf.id
  concurrency     = 1
  activities_json = jsonencode([
    {
      name              = "Reconcile"
      type              = "DatabricksNotebook"
      linkedServiceName = { referenceName = azurerm_data_factory_linked_service_azure_databricks.cluster[0].name, type = "LinkedServiceReference" }
      policy            = { timeout = "0.01:00:00", retry = 1, retryIntervalInSeconds = 60 }
      typeProperties = {
        notebookPath   = "/Shared/DataFlow/Reconcile"
        baseParameters = { root = "abfss://dataflow@${azurerm_storage_account.lake.name}.dfs.core.windows.net" }
      }
    },
    {
      name              = "PublishDaily"
      type              = "SqlServerStoredProcedure"
      dependsOn         = [{ activity = "Reconcile", dependencyConditions = ["Succeeded"] }]
      linkedServiceName = { referenceName = azurerm_data_factory_linked_custom_service.sql.name, type = "LinkedServiceReference" }
      policy            = { timeout = "0.00:10:00", retry = 1, retryIntervalInSeconds = 30 }
      typeProperties = {
        storedProcedureName = "dbo.publish_daily"
        storedProcedureParameters = {
          payload = {
            type  = "String"
            value = { type = "Expression", value = "@string(activity('Reconcile').output.runOutput)" }
          }
        }
      }
    }
  ])
}
output "connector" { value = azurerm_databricks_access_connector.uc.id }
output "root" { value = "abfss://dataflow@${azurerm_storage_account.lake.name}.dfs.core.windows.net" }
output "factory" { value = azurerm_data_factory.adf.name }
output "sql_host" { value = azurerm_mssql_server.sql.fully_qualified_domain_name }
output "workspace" { value = azurerm_databricks_workspace.spark.workspace_url }
