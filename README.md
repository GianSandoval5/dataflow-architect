# DataFlow Architect

[![DataFlow](https://github.com/GianSandoval5/dataflow-architect/actions/workflows/verify.yml/badge.svg)](https://github.com/GianSandoval5/dataflow-architect/actions/workflows/verify.yml)
[![Azure contracts](https://github.com/GianSandoval5/dataflow-architect/actions/workflows/azure.yml/badge.svg)](https://github.com/GianSandoval5/dataflow-architect/actions/workflows/azure.yml)

¿Qué ocurre cuando la billetera registra S/ 85.50 y el banco liquida S/ 85.49? DataFlow cruza ambos registros, detecta el céntimo de diferencia y conserva las filas originales para investigar. La demo funciona con datos ficticios, sin suscripción a Azure ni conexión a un banco.

[Arquitectura y decisiones](docs/arquitectura.md) · [Fuentes, Kafka y pruebas](docs/laboratorio.md) · [Azure y Power BI](docs/azure.md) · [Guía para entrevistas](docs/entrevista.md)

![Panel interactivo con el lote predeterminado](docs/dashboard.png)

## Probar en Mac, Linux o Windows

Abre Docker Desktop y espera a que esté listo. Necesitas Git y Docker Compose v2. Se recomiendan al menos 5 GB disponibles para Docker. La primera instalación descarga Java, Spark y las imágenes.

**Terminal nueva, carpeta de proyectos**. En Windows puedes usar PowerShell.

```bash
git clone https://github.com/GianSandoval5/dataflow-architect.git
cd dataflow-architect
docker compose up -d --build --wait --wait-timeout 240
```

Abre [localhost:8088](http://localhost:8088). El contenedor batch finaliza con código 0 cuando termina de trabajar. El servidor web y la base de datos quedan activos.

1. Verifica las **30 150 operaciones únicas**. Hay 30 000 pagos de billetera y 150 registros adicionales en el banco. El resultado incluye 29 019 coincidencias y 1 131 casos por revisar.
2. Pulsa una barra de volumen diario y exporta el CSV. Pulsa **Todo** para restablecer el mes. Las barras naranjas señalan días atípicos según Isolation Forest.
3. Abre **Calidad de datos**. Encontrarás 218 copias idénticas omitidas y cuatro filas en cuarentena. **Casos de muestra** enseña hasta 50 diferencias de todo el lote.
4. Para una demo sin Docker descarga DataFlow-offline en la última [ejecución correcta del proyecto](https://github.com/GianSandoval5/dataflow-architect/actions/workflows/verify.yml), descomprime el artefacto y abre DataFlow.html en un navegador. GitHub requiere iniciar sesión para descargar los artefactos.

**Terminal en la raíz de dataflow-architect**

| Acción | Comando |
| --- | --- |
| Ver todos los contenedores | `docker compose ps -a` |
| Ver el resultado del proceso | `docker compose logs batch` |
| Guardar el panel para abrirlo sin conexión | `docker compose cp dashboard:/lake/public/index.html DataFlow.html` |
| Descargar datos para Power BI | `docker compose cp dashboard:/lake/public/daily.csv daily.csv` |
| Detener conservando los datos | `docker compose down` |
| Volver a ejecutar sin recompilar | `docker compose up -d --no-build --wait --wait-timeout 240` |
| Probar un millón de pagos con los servicios activos | `docker compose run --rm batch python -m flow --count 1000000` |

La prueba grande reemplaza el resumen de la demo. Recarga la página cuando termine. Para recuperar el lote original ejecuta `docker compose run --rm batch`. Usa un único proceso de escritura a la vez. Para cambiar el puerto, escribe `DATAFLOW_PORT=8091` en un archivo .env en la raíz y vuelve a levantar el proyecto.

## Qué se implementó

| Área | Función |
| --- | --- |
| Ingesta | CSV sintéticos o exportación de [PayFlow Architect](https://github.com/GianSandoval5/payflow-architect). Kafka con Spark Structured Streaming y checkpoint opcional |
| Procesamiento | PySpark 4, Delta Lake, capas Bronze, Silver y Gold, cuarentena y control de duplicados |
| Análisis | PostgreSQL, panel de consulta sin servicios externos, exportación CSV y detección de días atípicos con scikit-learn |
| Archivo opcional | Airflow comprueba los totales y archiva el resumen diario en RustFS con lectura de verificación |
| Azure | Terraform para ADLS Gen2, Data Factory, Databricks y Azure SQL. Notebook y procedimiento de publicación. Consulta Power Query y medidas DAX |
| Pruebas | GitHub Actions, pytest, cobertura XML, Chromium, pruebas SQL y planes simulados de Terraform |

## Resultado reproducible de la prueba grande

Con semilla 42 y un millón de pagos, el motor leyó 1 998 219 filas y encontró 1 005 000 identificadores válidos entre ambos sistemas. De ellos, 967 314 coincidieron, 18 602 tenían importes distintos, 14 084 aparecían solo en la billetera y 5 000 solo en el banco. Se omitieron 7 299 copias y se aislaron cuatro filas. Los datos son sintéticos. La prueba mide exactitud y volumen por lote, sin prometer una tasa de transacciones por segundo.

## Alcance

El modo local usa un único nodo. Las credenciales incluidas son de laboratorio y PostgreSQL no publica puertos al host. Evita datos personales y credenciales de producción. El laboratorio en Azure requiere configuración del tenant y puede generar cargos. El repositorio valida los planes con un proveedor simulado y el T-SQL en SQL Server. La guía detalla lo pendiente para una ejecución real.

## Autor

**Gian Sandoval · Software Architect**

[LinkedIn](https://www.linkedin.com/in/giansandoval/) · [GitHub](https://github.com/GianSandoval5) · [Portafolio](https://giansandoval.com)
