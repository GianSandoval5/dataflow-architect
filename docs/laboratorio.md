# Laboratorio local y verificación

Para la demo basta con el [inicio con Docker](../README.md). Los apartados siguientes son independientes y están pensados para desarrollar y probar. Los comandos de terminal usan Bash en macOS, Linux o WSL. Mantén los datos en un equipo de confianza.

## Ejecutar sin contenedores

Requiere JDK 21, Python 3.12 y acceso a PyPI y Maven Central durante la instalación. La raíz del repositorio debe ser el directorio actual. Los JAR se descargan con verificación SHA-256 antes de iniciar Spark.

**Terminal nueva en la raíz de dataflow-architect**

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m flow.jars
export SPARK_LOCAL_IP=127.0.0.1
python -m flow
```

Abre work/public/index.html directamente. Los archivos de entrada ficticios quedan en work/demo, las tablas Delta en work/lake y los archivos de consulta en work/public. Los importes de salida se expresan en céntimos. El panel los presenta en soles.

**Terminal anterior en la raíz**, para repetir la prueba de volumen en una carpeta independiente.

```bash
python -m flow --count 1000000 --work work/scale
```

Para contrastar el resultado, ejecuta `python docs/verificar.py work/scale` desde esa misma raíz. El [control independiente](verificar.py) usa SQLite 3.39 o posterior en memoria. Vuelve a leer los dos CSV sintéticos, excluye únicamente los ID de prueba inválidos y compara los 120 grupos mediante una unión externa completa. Ante cualquier diferencia devuelve un error.

Con semilla 42, verifica 230 244 192 céntimos netos y 403 981 656 céntimos de diferencia absoluta. La consola reporta conteos y el panel muestra el balance completo. La prueba se realizó con Spark local de dos hilos. La opción count controla filas base del generador y admite entre 1 y 10 000 000. Para datos mayores revisa recursos, particionado y almacenamiento antes de ejecutar.

## Usar PayFlow como fuente

Crea una operación ficticia en [PayFlow](https://github.com/GianSandoval5/payflow-architect). El extracto contiene solo id, día e importe de pagos de cuentas demo o personales. El ingreso desde el fondo y los pagos de contactos de prueba se excluyen.

**Terminal 1 en la raíz de dataflow-architect**. Para un PayFlow en Docker local, ajusta la ruta del proyecto vecino si hace falta. La redirección escribe el resultado en DataFlow. Este comando se ejecuta desde Bash y no expone PostgreSQL a la red.

```bash
mkdir -p work/import
docker compose -f ../payflow-architect/compose.yaml exec -T db psql -U postgres -d payflow -v ON_ERROR_STOP=1 -c "COPY (SELECT j.id,to_char(j.posted_at AT TIME ZONE 'America/Lima','YYYY-MM-DD') AS day,j.cents FROM journal j JOIN wallets w ON j.sender=w.id WHERE w.kind IN ('demo','person') ORDER BY j.seq) TO STDOUT WITH CSV HEADER" > work/import/wallet.csv
```

Si ya tienes acceso por red a PostgreSQL, la alternativa es definir PAYFLOW_DSN en tu entorno con un rol que tenga lectura de las columnas usadas por [el conector](../flow/payflow.py) y ejecutar `python -m flow.payflow` en la raíz con el entorno virtual activo. No agregues esa variable al repositorio.

Proporciona work/import/bank.csv con las referencias de la liquidación. Para simular una diferencia controlada, utiliza el bloque siguiente únicamente sobre una exportación de prueba sin bank.csv previo. Crea un nuevo archivo, incrementa un céntimo en el primer pago y conserva el resto.

**Terminal 1 en la raíz con el entorno virtual activo**

```bash
python - <<'PY'
from pathlib import Path
p = Path("work/import/wallet.csv")
rows = p.read_text().splitlines()
if len(rows)<2:
    raise SystemExit("Primero envía un pago ficticio desde PayFlow")
row, amount = rows[1].rsplit(",", 1)
rows[1] = row + "," + str(int(amount) + 1)
with p.with_name("bank.csv").open("x") as f:
    f.write("\n".join(rows)+"\n")
PY
python -m flow --input work/import --work work/payflow
```

El panel work/payflow/public/index.html mostrará un neto de −S/ 0.01 y una diferencia absoluta de S/ 0.01. Para renovar los datos de prueba utiliza otro directorio o conserva antes la versión anterior. El modo de entrada no genera registros adicionales.

## Kafka y pagos tardíos

El consumidor mantiene una tabla Delta de eventos con tópico, partición y offset y un checkpoint independiente. Procesa lo disponible al inicio y finaliza. Se vuelve a ejecutar para leer nuevos mensajes. La conciliación recalcula sobre el registro acumulado. Los temas df-wallet y df-bank usan una línea de texto id,day,cents sin cabecera por mensaje. Se exige al menos un evento de cada fuente. El broker local no utiliza TLS, se limita a pruebas en la misma máquina y no se conecta al tópico de riesgo de PayFlow.

**Terminal nueva en la raíz del proyecto, con Docker disponible**

```bash
source .venv/bin/activate
export SPARK_LOCAL_IP=127.0.0.1
python -m pip install confluent-kafka==2.12.2
docker run --rm -d --name df-kafka -p 127.0.0.1:9092:9092 apache/kafka:3.9.1
PYTHONPATH=. python tests/stream.py
python -m flow.stream
python -m flow.stream
```

La prueba crea los dos tópicos en un broker nuevo y verifica cinco mensajes, una copia omitida y dos pagos conciliados. Las dos llamadas posteriores deben conservar el resultado en work/kafka/public. Cada checkpoint y registro corresponde a un broker y conjunto de tópicos. Para reiniciar el experimento en otro broker usa una ruta diferente con --work. Desde la misma raíz detén el broker de prueba con `docker stop df-kafka`.

## Auditoría y archivo S3 opcionales

Tras el arranque completo de la demo Docker, desde una terminal Bash en la raíz ejecuta `sh ops/archive.sh`. Necesitas OpenSSL. Se genera una clave de laboratorio en .env.archive excluida de Git. Se inicia RustFS sin publicar puertos y se ejecuta un DAG de Airflow en modo de prueba, sin un scheduler persistente.

El DAG compara cada registro de daily.csv con report.json, comprueba la diferencia neta y archiva el CSV diario en el bucket dataflow-gold bajo snapshots/huella/daily.csv. Después lee el objeto y lo compara byte por byte. El identificador del contenido evita crear una segunda ruta al repetir una instantánea idéntica. Las claves de administrador de laboratorio no deben usarse en producción.

Para detener el conjunto ampliado sin retirar los volúmenes, desde la misma raíz ejecuta el siguiente comando.

```bash
ARCHIVE_SECRET="$(cat .env.archive)" docker compose -f compose.yaml -f archive.yaml down
```

## Pruebas y cobertura

**Terminal nueva en la raíz, entorno Python ya instalado**

```bash
source .venv/bin/activate
export SPARK_LOCAL_IP=127.0.0.1
python -m pip install pytest==8.4.2 coverage==7.18.1 ruff==0.17.8 playwright==1.56.0
python -m playwright install --only-shell chromium
ruff check flow tests
python -m coverage run --source=flow -m flow.jars
python -m coverage run --append --source=flow -m pytest -q
python -m coverage report -m
python -m flow
python tests/browser.py
```

La prueba SQL de pytest requiere TEST_DSN apuntando a una base PostgreSQL temporal **vacía y exclusiva**. Crea tablas de prueba. Se omite si no se define. Para repetirla usa una base nueva. No apuntes TEST_DSN a PayFlow. MART_DSN es una opción distinta para publicar los resúmenes en una base de laboratorio propia y reemplaza la tabla lógica del lote.

La [CI](../.github/workflows/verify.yml) crea PostgreSQL y Kafka efímeros e incluye la prueba de streaming en la cobertura. Chromium valida la vista de escritorio, el ancho móvil, selección por fecha, intervalo vacío, navegación y exportación de datos. La métrica XML corresponde al paquete Python flow. Los controles de SQL Server y Terraform se ejecutan en el [flujo de Azure](../.github/workflows/azure.yml).
