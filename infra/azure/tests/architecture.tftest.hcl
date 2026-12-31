mock_provider "azurerm" {}
variables {
  subscription_id = "00000000-0000-4000-9000-000000000001"
  name            = "testdataflow"
  admin_name      = "LabAdmin"
  admin_object_id = "00000000-0000-4000-9000-000000000002"
}
run "foundation" {
  command = plan
  assert {
    condition     = azurerm_storage_account.lake.is_hns_enabled && !azurerm_storage_account.lake.shared_access_key_enabled && azurerm_storage_container.data.container_access_type == "private"
    error_message = "ADLS exige HNS y acceso privado al contenedor."
  }
  assert {
    condition     = !azurerm_mssql_server.sql.public_network_access_enabled && azurerm_mssql_server.sql.azuread_administrator[0].azuread_authentication_only && length(azurerm_data_factory_pipeline.reconcile) == 0
    error_message = "SQL privado, Entra ID y orquestación desactivada hasta configurar el clúster."
  }
}
run "integrated" {
  command = plan
  variables { cluster_id = "1231-001122-abcxyz12" }
  assert {
    condition     = azurerm_data_factory_pipeline.reconcile[0].concurrency == 1 && jsondecode(azurerm_data_factory_pipeline.reconcile[0].activities_json)[1].dependsOn[0].dependencyConditions[0] == "Succeeded"
    error_message = "Publicación secuencial tras conciliación correcta."
  }
}
run "invalid_name" {
  command = plan
  variables { name = "INVALID!" }
  expect_failures = [var.name]
}
