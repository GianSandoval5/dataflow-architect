# Laboratorio Azure

El objetivo es ejecutar con datos de prueba el mismo motor de conciliación en un clúster Spark de Databricks y publicar un agregado por día y estado en Azure SQL. **Crear recursos en una suscripción genera cargos.** El arranque local y los tests con proveedor simulado no usan Azure.

## Qué valida el repositorio

- [Terraform](../infra/azure/main.tf) define ADLS Gen2, contenedor, workspace de Databricks, conector de acceso, rol para el contenedor, Azure Data Factory, runtime con red administrada, endpoint privado para SQL, servidor y base Azure SQL con autenticación Entra.
- [La canalización](../infra/azure/main.tf) se activa al proporcionar el ID de un clúster. Una actividad de notebook precede al procedimiento SQL. Se permite una ejecución simultánea. El notebook detiene el proceso cuando el JSON supera 1.5 MB para acotar el tráfico del plano de control. Para series más extensas se recomienda publicar particiones y usar Copy Activity con staging.
- [La CI](../.github/workflows/azure.yml) ejecuta fmt, validate y tres planes simulados, genera el notebook y ejecuta el procedimiento en SQL Server 2022 en un contenedor temporal. Esas pruebas no validan redes, permisos de un tenant, capacidad regional ni ejecución en el servicio administrado.

## Validar localmente

Terminal nueva de macOS o Linux en la raíz. Usa Python 3.12 y Terraform 1.12.2.

```bash
python3 cloud/build_notebook.py
terraform -chdir=infra/azure init -backend=false
terraform -chdir=infra/azure fmt -check -recursive
terraform -chdir=infra/azure validate
terraform -chdir=infra/azure test
```

## Preparar una suscripción de laboratorio

Estos pasos son opcionales. Se necesita Azure CLI, permisos para crear recursos y asignar roles, acceso de administración en Databricks y acceso privado a SQL para ejecutar el esquema. El entorno no crea una VPN ni una red de cliente. Se requiere un espacio de trabajo con Unity Catalog y metastore compatible en la región. Mantén estado y planes privados. Antes de usarlo en equipo configura un backend remoto y revisa cuotas y políticas.

En una terminal Bash desde la raíz, inicia sesión con una cuenta de usuario, confirma la suscripción de prueba y elige un prefijo disponible.

```bash
az login
az account show --query '{subscription:name,id:id,tenant:tenantId}'
export TF_VAR_subscription_id="$(az account show --query id -o tsv)"
export TF_VAR_name="dflabprueba123"
export TF_VAR_admin_name="$(az ad signed-in-user show --query userPrincipalName -o tsv)"
export TF_VAR_admin_object_id="$(az ad signed-in-user show --query id -o tsv)"
terraform -chdir=infra/azure init
terraform -chdir=infra/azure plan -out=lab.tfplan
```

Solo tras revisar el destino y presupuesto, aplica la primera etapa desde esa misma terminal.

```bash
terraform -chdir=infra/azure apply lab.tfplan
terraform -chdir=infra/azure output
```

1. Aprueba la conexión privada pendiente de Data Factory en el servidor SQL. Desde un cliente con su propia ruta privada y DNS resuelto, ejecuta [azure.sql](../cloud/azure.sql) en la base dataflow. Sustituye el nombre por la salida factory y ejecuta los permisos siguientes con el administrador de Entra.
2. En Databricks registra el conector de acceso de la salida connector como credencial de almacenamiento en Unity Catalog y crea una ubicación externa para la salida root. Concede lectura y escritura de archivos sobre esa ubicación a la identidad que ejecuta el notebook. Usa un clúster con Spark 4 y Delta, por ejemplo DBR 17.3 LTS compatible con el modo de acceso de tu organización. Configura autoapagado.
3. Registra la identidad administrada de Data Factory en el workspace. Configura su autorización para la integración MSI en Azure y los permisos de ejecución del notebook y de uso del clúster. Revisa el alcance de los roles con el responsable del tenant antes de habilitarlos.
4. Importa work/Reconcile.py como notebook de origen Python en /Shared/DataFlow/Reconcile. Carga wallet.csv y bank.csv en la carpeta landing del contenedor dataflow, con un usuario con permisos de carga. La ruta del notebook requiere que ambos archivos estén completos antes de arrancar.
5. El contenedor usa permisos de identidad y la cuenta permite llegar al endpoint de almacenamiento por la red pública. Para ampliar este laboratorio a datos sensibles, diseña conectividad privada para ADLS y Databricks, permisos por capa, registro de auditoría, retención, rotación y recuperación.

```sql
CREATE USER [adf-dflabprueba123] FROM EXTERNAL PROVIDER;
GRANT EXECUTE ON OBJECT::dbo.publish_daily TO [adf-dflabprueba123];
```

En la terminal anterior, sustituye el ID por el del clúster configurado y revisa el nuevo plan antes de aplicarlo.

```bash
export TF_VAR_cluster_id="1231-001122-abcxyz12"
terraform -chdir=infra/azure plan -out=integration.tfplan
terraform -chdir=infra/azure apply integration.tfplan
az datafactory pipeline create-run --resource-group "rg-$TF_VAR_name" --factory-name "adf-$TF_VAR_name" --name ReconcileWallet
```

Guarda el identificador devuelto y revisa las dos actividades en Monitor de ADF. Comprueba desde SQL los valores con el lote de demostración de 30 000 pagos.

```sql
SELECT status, SUM(operations) AS operations, SUM(delta_cents) AS delta_cents
FROM dbo.reconciliation_daily GROUP BY status;
```

Se esperan 29 019 coincidencias, 559 montos distintos, 422 registros exclusivos de la billetera y 150 exclusivos del banco. Al repetir el lote deben mantenerse los totales.

## Power BI

Con acceso privado y permiso SELECT sobre dbo.reconciliation_daily, crea una consulta vacía llamada DataFlow en Power BI Desktop. Pega [DataFlow.pq](powerbi/DataFlow.pq) en el editor avanzado y cambia el servidor por sql_host. Como alternativa local importa daily.csv, tipa day como fecha y los contadores como enteros. Agrega por separado las [medidas DAX](powerbi/Medidas.dax). Usa un segmentador de fecha, tarjetas de operaciones y diferencia absoluta, una serie por día y una matriz de estados. El repositorio entrega la consulta y las medidas. No incluye un informe PBIX publicado.

## Cierre

Detén el clúster, elimina en Unity Catalog solo las referencias creadas para la prueba y revisa `terraform -chdir=infra/azure plan -destroy` desde la raíz. Antes de destruir confirma el alcance y conserva cualquier salida que necesites. Una base vacía o un clúster detenido no eliminan el resto de los recursos facturables.

## Referencias de integración

- [Actividad de notebook de Databricks](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-notebook)
- [Conector de Azure SQL](https://learn.microsoft.com/en-us/azure/data-factory/connector-azure-sql-database)
- [Actividad de procedimiento almacenado](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-using-stored-procedure)
