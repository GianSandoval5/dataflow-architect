# Arquitectura y decisiones

## Contexto C4

Una persona de operaciones compara los pagos de dos fuentes y exporta agregados diarios. El entorno de pruebas usa exclusivamente dinero ficticio.

```mermaid
flowchart TD
  P["PayFlow o generador"] -->|Pagos| D["DataFlow Architect"]
  B["Banco simulado"] -->|Liquidaciones| D
  D -->|Informe y excepciones| O["Analista de operaciones"]
  D -->|Resumen por día| BI["Power BI"]
  O -->|Consulta| BI
```

## Contenedores y datos

```mermaid
flowchart TD
  A["Archivos CSV"] --> B["Bronze · eventos"]
  K["Kafka"] --> S["Structured Streaming"]
  S -->|Registro Delta y checkpoint| B
  B --> V["PySpark · validación"]
  V --> Q["Cuarentena"]
  V --> L["Silver · pagos únicos"]
  L --> D["Gold · detalle"]
  D --> G["Gold · día y estado"]
  G --> P["PostgreSQL"]
  G --> R["HTML y CSV"]
  D -->|Muestra acotada| R
  R --> X["Airflow · control"]
  X --> M["RustFS · archivo"]
```

El navegador abre los datos publicados por Nginx. Solo el directorio public está expuesto. En Azure, ADF ejecuta la misma lógica Spark sobre ADLS y envía el agregado a Azure SQL. La [guía de Azure](azure.md) separa los prerrequisitos de los recursos declarados.

## Contrato y linaje

Dos archivos de texto UTF-8, con nombres fijos wallet.csv y bank.csv y la misma cabecera. CSV restringido sin campos entrecomillados, espacios, comas internas ni saltos de línea dentro de un campo. Se ignora la línea exacta de cabecera. Una fila representa una operación completa en PEN.

| Campo | Significado y límites |
| --- | --- |
| id | Referencia de negocio compartida, sensible a mayúsculas. De 1 a 64 caracteres ASCII alfanuméricos, guion o guion bajo. Empieza por letra o dígito |
| day | Fecha local de operación o liquidación, AAAA-MM-DD desde 1900. Para PayFlow se usa America/Lima |
| cents | Entero positivo de 1 a 100 000 000 céntimos, máximo nueve dígitos. No se admiten decimales ni signos |

- Bronze registra fuente y texto sin interpretar de cada línea de datos. En Kafka también se conserva el registro de partición y offset. Los archivos originales se conservan aparte si se requiere trazabilidad binaria.
- Silver valida campos, agrupa por identificador entre ambas fuentes y mantiene fechas e importes independientes. Una fecha o importe distinto dentro de **una misma fuente** vuelve ambiguo el identificador. Un registro inválido con ID válido también aísla sus contrapartidas. La cuarentena conserva las líneas involucradas y el motivo.
- Gold clasifica cada ID. Dos fechas distintas entre fuentes son admisibles. Los reportes usan la fecha de billetera y, si falta, la del banco. Esta política supone un identificador estable sin liquidaciones parciales.
- La tabla diaria agrupa por día y estado. El panel presenta hasta 50 ejemplos, totales del lote y como máximo 3660 días distintos. El directorio de datos y las descargas deben permanecer en un entorno de confianza.

| Estado | Regla | Diferencia en céntimos |
| --- | --- | --- |
| ok | Mismo importe en las dos fuentes | 0 |
| mismatch | Importes distintos | Billetera menos banco |
| wallet_only | Falta la liquidación | Importe de billetera |
| bank_only | Falta el pago | Importe del banco con signo negativo |

## ADR 01 · Conservar los dos lados

Una unión interna perdería movimientos exclusivos de una fuente. En su lugar se agrupan de manera distribuida los registros por ID, comparando mínimo y máximo de cada par fecha e importe por fuente. Esto identifica versiones incompatibles antes de sumar, sin multiplicar filas al cruzar duplicados. Se revisan dos invariantes.

- Filas leídas = operaciones únicas válidas + pares presentes en ambas fuentes + copias válidas omitidas + filas aisladas.
- Diferencia neta = suma de importes válidos de la billetera menos suma de importes válidos del banco. Para medir el volumen pendiente también se suma el valor absoluto de cada diferencia.

## ADR 02 · Publicar una instantánea por vez

Cada tabla Delta tiene su propia transacción. Un fallo intermedio puede dejar capas de versiones distintas. El agregado diario se sustituye tras validar las invariantes. PostgreSQL y Azure SQL usan transacciones locales para proteger la versión anterior. Los informes se reemplazan archivo a archivo. El DAG comprueba que JSON y CSV coincidan antes de archivar. Si falla una etapa, corrige el lote y repite la instantánea completa con las mismas entradas. Para múltiples escritores convendría usar rutas versionadas por ejecución y promover un único manifiesto de publicación.

## ADR 03 · Calcular fuera del sistema de pagos

La exportación PostgreSQL utiliza una transacción de solo lectura y excluye las emisiones iniciales, operaciones de contactos simulados, alias y notas. Una réplica de lectura permitiría aislar el coste de consultas pesadas. Los eventos Kafka de este proyecto llevan fecha e importe. El mensaje de riesgo de PayFlow contiene solo referencias y requiere enriquecimiento antes de poder reutilizarse.

## ADR 04 · Interpretar anomalías

Isolation Forest recibe volumen diario, proporción de excepciones e importe absoluto por operación. Se ajusta al lote de al menos 14 fechas con semilla 42 y fracción esperada de atípicos de 0.07. Resalta días para revisión. No predice fraude futuro ni modifica una transferencia. Una evaluación predictiva requeriría etiquetas, validación temporal, seguimiento de deriva y revisión humana.
