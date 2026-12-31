let
    // Cambia el host por la salida sql_host de Terraform.
    Origen = Sql.Database("sql-ejemplo.database.windows.net","dataflow"),
    Diario = Origen{[Schema="dbo", Item="reconciliation_daily"]}[Data],
    Tipos = Table.TransformColumnTypes(Diario, {
        {"day", type date}, {"status", type text}, {"operations", Int64.Type},
        {"duplicates", Int64.Type}, {"wallet_cents", Int64.Type}, {"bank_cents", Int64.Type},
        {"delta_cents", Int64.Type}, {"absolute_cents", Int64.Type}
    })
in
    Tipos
