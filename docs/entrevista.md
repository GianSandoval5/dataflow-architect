# Demostración técnica de cinco minutos

**Primer minuto.** Abre el panel. Cuenta que el proyecto compara dos fuentes independientes y preserva las diferencias pequeñas. Selecciona un día en la gráfica, exporta el CSV y regresa al mes completo.

**Segundo minuto.** Explica por qué el valor absoluto es útil. Una diferencia de +10 y otra de −10 céntimos dan un neto cero, aunque todavía queden 20 céntimos por revisar. Muestra las cuatro categorías de la tabla.

**Tercer minuto.** Abre Calidad de datos. Un reintento idéntico se deduplica. Dos importes bajo el mismo ID en una misma fuente obligan a aislar ese ID para evitar una elección arbitraria. Enseña el test de una diferencia de un céntimo en tests/test_data.py.

**Cuarto minuto.** Recorre el código de flow/lake.py y el notebook generado. Explica qué trabajo escala en Spark y qué llega al proceso Python. Solo se recolectan estadísticas, series diarias y una muestra limitada. Muestra la reanudación por checkpoint en tests/stream.py.

**Quinto minuto.** Enseña el pipeline Terraform y la prueba SQL de reversión. Explica el alcance real del laboratorio y los pasos para pasar a Azure. El proveedor se simuló, el motor Spark se ejecutó localmente y el procedimiento se probó en SQL Server.

## Preguntas frecuentes

**¿Qué harías si el banco envía la liquidación mañana?** Conservaría la referencia original y ambas fechas. Al reprocesar el historial, la operación pasa de pendiente a conciliada si coincide el importe. En volúmenes mayores actualizaría solo claves afectadas y sus particiones diarias.

**¿Cómo evitarías duplicar el pago tras un fallo?** El checkpoint controla el avance de lectura. Una segunda emisión del productor puede tener otro offset. Por eso se aplica una segunda validación por identificador y contenido antes de sumar.

**¿Qué función tiene cada servicio Azure?** Data Factory administra las dependencias. ADLS conserva archivos y tablas Delta. Databricks ejecuta las transformaciones. SQL publica el agregado para consultas y Power BI.

**¿Qué cambiarías para producción?** Acordaría con negocio reglas para reversiones, comisiones, pagos parciales y vencimientos. Incorporaría contratos versionados, auditoría de ejecuciones, controles de acceso, red privada, alertas de frescura, retención y pruebas de recuperación. Mediría el coste por lote y la distribución de claves antes de escalar el clúster.
