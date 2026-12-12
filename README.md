# Mini central de energía

Prototipo local de telemetría energética con mediciones simuladas. El recorrido de una lectura es:

```text
simulator.py ── MQTT/QoS 1 ──> Mosquitto ──> app.py ──> SQLite ──> panel web
```

El proyecto no se conecta ni controla una instalación eléctrica real. Las cifras sirven para explorar mensajería, persistencia, histórico y detección de interrupciones.

## Arranque rápido

Requisitos: Docker Desktop y Docker Compose.

Desde la carpeta del proyecto:

```sh
docker compose up --build
```

Para ejecutar las comprobaciones locales, instala `requirements.txt` y ejecuta `python -m unittest discover -s tests -v`. Las pruebas crean sus bases SQLite en directorios temporales. GitHub Actions compila los módulos, ejecuta las mismas pruebas y valida Docker Compose en cada push o pull request a `main`.

Abre [http://localhost:8000](http://localhost:8000) (o el puerto indicado por `HTTP_PORT`, 8000 por defecto). La primera compilación descarga la imagen de Python y la del broker. Para detener los servicios, pulsa `Ctrl+C`; para arrancarlos en segundo plano, añade `-d` y después usa `docker compose down`.

Docker marca el servicio de ingesta como saludable cuando responden HTTP y SQLite. Si el broker se desconecta o el simulador deja de renovar su presencia, el estado de salud sigue indicando que el ingestor puede responder; `/healthz` informa de ambas conexiones por separado.

El historial y la configuración de los experimentos se conservan en el volumen `energy-data`; por defecto no se eliminan lecturas antiguas. `DATA_RETENTION_DAYS` permite activar una retención opcional; el nivel de batería simulado se guarda en `simulator-data`, incluso al recrear los contenedores. Si todavía no hay un estado guardado o no se puede leer, `SIMULATOR_INITIAL_BATTERY_PERCENT` define la carga inicial (64 % por defecto, de 0 a 100). Los contenedores del ingestor y el simulador usan una raíz de solo lectura y escriben en esos volúmenes y en `/tmp`. Docker conserva como máximo tres archivos de log de 10 MB por servicio. Para borrar todos los datos locales de la maqueta, ejecuta `docker compose down -v`.

`DATA_RETENTION_DAYS` admite `0` (desactivada, valor predeterminado) o un entero de `1` a `36500`. Al activarla, la limpieza se ejecuta al arrancar y cada hora en lotes, con una pausa breve entre los lotes completos para ceder las escrituras SQLite a la ingesta MQTT. Conserva además `MAX_ENERGY_GAP_SECONDS` de margen para que la interpolación energética pueda consultar lecturas anteriores al inicio de su ventana. La retención elimina filas antiguas de SQLite, pero no reduce automáticamente el tamaño del archivo: las páginas liberadas se reutilizan.

Puedes comprobar la integridad con `python maintenance.py check`; esta operación solo lee la base y puede tardar según su tamaño. Para revisar una copia concreta, indica su ruta: `python maintenance.py check backups/energy-backup.sqlite`. En Docker, `docker compose run --rm --no-deps ingestor python maintenance.py check` revisa la base activa; para una copia montada en la carpeta local, usa `docker compose run --rm --no-deps -v .:/backup ingestor python maintenance.py check /backup/energy-backup.sqlite`. Para crear una copia completa que incluya lecturas, tarifas y configuración, usa `python maintenance.py backup backups/energy-2026-12-12.sqlite`; el destino debe ser nuevo y no se sobrescribe. En Docker, desde la raíz del proyecto, monta una carpeta local de destino con `docker compose run --rm --no-deps -v .:/backup ingestor python maintenance.py backup /backup/energy-backup.sqlite`. La copia online puede ejecutarse mientras el ingestor escribe. Para recuperar espacio en disco, detén primero el ingestor y ejecuta `python maintenance.py vacuum` desde el proyecto. Con Docker, usa `docker compose stop ingestor`, después `docker compose run --rm --no-deps ingestor python maintenance.py vacuum` y finalmente `docker compose start ingestor`. La compactación requiere que no haya otros procesos escribiendo en la base y muestra el tamaño total de los archivos principal y WAL antes y después.

## Qué incluye

El estado funcional, lo pendiente y las comprobaciones realizadas se resumen en [Estado del proyecto](docs/ESTADO_PROYECTO.md).

- **Broker:** Mosquitto acepta conexiones MQTT locales en el puerto `1883`.
- **Simulador:** publica producción solar, consumo doméstico y nivel de batería con el intervalo de `SIMULATOR_INTERVAL_SECONDS` (3 segundos por defecto, de 1 a 86.400). La producción usa una aproximación de la altura solar según la fecha, hora, latitud (40.4168°) y longitud (-3.7038°) configuradas, con variación gradual de nubes y sin producción bajo el horizonte; su potencia pico se configura con `SIMULATOR_SOLAR_PEAK_KW` (5.2 kW por defecto, máximo 30 kW). La zona horaria predeterminada es `Europe/Madrid`. El consumo sigue un perfil orientativo con picos de mañana y tarde que cambian entre días laborables y fines de semana, y añade una variación suave entre lecturas; `SIMULATOR_CONSUMPTION_SCALE` lo escala (1.0 por defecto, de 0.1 a 10). El porcentaje de batería se calcula a partir de la diferencia entre potencia, capacidad configurable (15 kWh por defecto, de 0,1 a 1000), eficiencias de carga/descarga (95 % por defecto) y límites configurables de carga (8–95 % por defecto). Cambiar la capacidad conserva el porcentaje actual y recalcula la energía almacenada estimada.
- **Ingesta y API:** valida los mensajes, guarda lecturas en SQLite y expone el panel y el histórico por HTTP en el puerto definido por `HTTP_PORT` (`8000` por defecto).
- **Almacenamiento:** el panel muestra el tamaño del archivo SQLite, del WAL activo y el total de ambos para vigilar el espacio en disco. La retención puede liberar páginas para reutilizarlas, pero SQLite no reduce automáticamente el tamaño del archivo.
- **Panel:** muestra el último valor de cada magnitud, la energía almacenada estimada en la batería a partir de su porcentaje y capacidad configurada actual, identificada junto al cálculo, y avisa cuando la carga cae por debajo del 20 % o del 10 %, además de indicar cuándo alcanza el límite máximo configurado. También muestra el balance instantáneo teórico entre producción y consumo, y estima la energía importada de la red y el excedente exportado a partir del balance de potencia, junto con la cobertura de cada cálculo. Estas dos últimas cifras no modelan la carga y descarga de la batería. El panel calcula un coste energético neto estimado con las tarifas planas editables en el panel, que parten de los valores iniciales del entorno y se guardan en SQLite. En los formularios de tarifas y simulación, guardar se habilita cuando hay cambios y el panel indica si quedan cambios pendientes o valores inválidos. Incluye energía estimada de producción, consumo y balance neto en las últimas 24 horas, y un desglose diario de producción, consumo, balance, importación, excedente, coste de importación, crédito por excedentes y coste neto para periodos de 1 a 31 días. La tabla ordena primero el día más reciente, marca el día en curso como parcial e incluye totales del periodo con cobertura ponderada por duración de cada día. Los periodos diarios usan la zona configurada (Europe/Madrid por defecto); el panel incluye también el estado del broker, la conexión del simulador y sus fuentes, y un gráfico que se puede cambiar entre producción, consumo, batería en porcentaje, batería en kWh, balance, importación estimada y excedente estimado para periodos de 1, 6 o 24 horas, siete días o 30 días. Al seleccionar la batería en porcentaje, el gráfico señala los límites actuales de reserva y carga máxima. Las series de flujos de red se derivan de producción menos consumo y no modelan la batería. Cada nueva lectura de batería conserva la capacidad vigente en ese momento; las filas antiguas sin ese dato se calculan con la capacidad configurada actualmente y el gráfico avisa cuántas lecturas usan esa estimación. El gráfico permite explorar lecturas con ratón, toque o las flechas del teclado, y anuncia sus valores a lectores de pantalla. La métrica y los periodos se guardan en la URL para conservar o compartir una vista del histórico; el botón **Copiar vista** copia el enlace y atrás/adelante restauran las selecciones anteriores. En periodos largos el histórico conserva el primer y último punto y los valores mínimo y máximo de cada bloque temporal para no ocultar picos. Permite descargar todas las lecturas del periodo en CSV, aunque el gráfico esté muestreado, exportar el gráfico como PNG y consultar contadores de recepción, duplicados, retrasos, mensajes no válidos y errores de almacenamiento; el bloque indica también cuándo arrancó el ingestor, cuánto tiempo lleva activo y la retención configurada del histórico. Las consultas periódicas se pausan al ocultar la pestaña o al perder la conexión y se reanudan con una actualización completa al volver. Si el navegador pierde la conexión, el panel lo indica y actualiza los datos al recuperarla cuando la pestaña está visible.

La tabla diaria muestra la duración de cada día local para distinguir las jornadas de 23 o 25 horas durante los cambios de horario; el día actual indica solo el tiempo transcurrido desde medianoche. El eje y los detalles del gráfico, además del historial de tarifas, muestran las horas en la zona configurada en `SIMULATOR_TIMEZONE`, para que coincidan con los informes diarios. El eje del histórico usa la hora del servidor para mantener su ventana alineada con los datos aunque el reloj del navegador tenga un desfase.

Una fuente se marca como atrasada cuando supera `STALE_AFTER_SECONDS` (20 segundos por defecto) sin recibir una lectura nueva. Un mensaje se contabiliza como retrasado si su marca temporal supera `DELAYED_AFTER_SECONDS` (5 segundos por defecto); el ingestor admite marcas futuras hasta `FUTURE_TOLERANCE_SECONDS` (5 segundos por defecto). Estos umbrales, `MAX_ENERGY_GAP_SECONDS` y `DATA_RETENTION_DAYS` se pueden ajustar en `.env`; `DATA_RETENTION_DAYS=0` conserva todo el histórico; un valor de 1 a 36500 purga al arrancar y cada hora lecturas anteriores al límite más el margen de interpolación `MAX_ENERGY_GAP_SECONDS`. SQLite reutiliza las páginas liberadas, pero no reduce automáticamente el tamaño del archivo; `MAX_ENERGY_GAP_SECONDS` controla qué huecos entre lecturas se omiten en los cálculos energéticos. La presencia del simulador se renueva cada 10 segundos y caduca tras `SIMULATOR_PRESENCE_TIMEOUT_SECONDS` (30 segundos por defecto, entre 25 y 3.600 para permitir un latido perdido y 5 segundos de margen sin demorar demasiado la detección de desconexiones). Los contadores y la demora media empiezan de nuevo al reiniciar el ingestor; el histórico SQLite se conserva. Al pausar el simulador, el panel refleja la interrupción; al reanudarlo, las medidas vuelven a llegar. Si se detiene el broker, los procesos intentan reconectarse. La información en directo se actualiza cada 3 segundos; el gráfico consulta periodos de hasta 24 horas cada 3 segundos, el de 7 días cada 15 segundos y el de 30 días cada 30 segundos. Las consultas periódicas se pausan al ocultar la pestaña o al perder la conexión.

Las variables de entorno numéricas con rango documentado y `SIMULATOR_TIMEZONE` se validan al arrancar. Si un número está fuera de rango o tiene un formato incorrecto, o la zona horaria no es válida, el servicio afectado informa del nombre de la variable y no arranca con un valor recortado silenciosamente.

## Simular anomalías e interrupciones

En el panel, la sección **Experimentos del simulador** permite pausar las publicaciones, duplicar publicaciones o omitir el ciclo completo cada N ciclos, marcar cada N ciclos como retrasado o inyectar una lectura inválida de producción. Esta última puede tener la unidad incorrecta (`W` en vez de `kW`) o un valor fuera del rango permitido. También permite ajustar en caliente la capacidad de batería (0,1–1000 kWh), sus eficiencias de carga y descarga (0,1–1), la reserva mínima y carga máxima (0–99 % y 1–100 %, respectivamente), la potencia pico solar (0–30 kW), la escala de consumo doméstico (0,1–10; 1 mantiene el perfil normal), la latitud (−90° a 90°) y la longitud (−180° a 180°, este positivo) del perfil solar, que ajustan la altura solar y la hora local del mediodía. La reserva mínima predeterminada es 8 %, lo que permite observar el aviso de carga crítica por debajo del 10 %. Los cambios se guardan en SQLite y se envían por MQTT sin reiniciar; si el broker está caído, se publican al reconectar. El botón **Restablecer valores iniciales** recupera los valores de `BATTERY_CAPACITY_KWH`, `BATTERY_CHARGE_EFFICIENCY`, `BATTERY_DISCHARGE_EFFICIENCY`, `BATTERY_MIN_SOC_PERCENT`, `BATTERY_MAX_SOC_PERCENT` y las variables `SIMULATOR_*` del entorno y los aplica como cualquier otro cambio. Usa `0` para desactivar cada anomalía.

Para fijar valores iniciales también puedes crear un `.env` local:

```sh
cp .env.example .env
```

Edita, por ejemplo, `SIMULATOR_DUPLICATE_EVERY=5` para repetir cada cinco ciclos los mismos eventos, `SIMULATOR_DROP_EVERY=6` para omitir todas las publicaciones cada seis ciclos, `SIMULATOR_DELAY_EVERY=4` para marcar cada cuarto ciclo con ocho segundos de retraso, o `SIMULATOR_INVALID_EVERY=7` junto con `SIMULATOR_INVALID_KIND=range` para inyectar cada siete ciclos una lectura de producción fuera de rango. `SIMULATOR_INVALID_KIND` admite `unit` y `range`. Aplica esos valores iniciales recreando el simulador:

También puedes fijar `GRID_IMPORT_PRICE_EUR_KWH` y `GRID_EXPORT_PRICE_EUR_KWH` para los valores iniciales de importación y compensación de excedentes (0,25 €/kWh y 0,07 €/kWh por defecto). En el panel puedes editarlas y guardarlas en SQLite; **Restablecer valores iniciales** recupera los valores del entorno. El panel muestra los seis cambios más recientes. Cada cambio queda fechado y los periodos históricos usan las tarifas vigentes en cada fecha. Son tarifas planas orientativas: no representan una factura ni contemplan impuestos, periodos horarios o el uso de batería.

```sh
docker compose up -d --force-recreate simulator
```

Pon ambas opciones en `0` y vuelve a recrear el servicio para regresar al modo normal. Para observar una parada del emisor, ejecuta `docker compose stop simulator` y reanúdalo con `docker compose start simulator`. Para observar la reconexión al broker, puedes usar los mismos comandos con `broker`. El indicador de fuente atrasada aparece tras `STALE_AFTER_SECONDS` (20 segundos por defecto) sin lecturas, mientras que los contadores de demora detectan marcas temporales que superan `DELAYED_AFTER_SECONDS` (5 segundos por defecto).

## Mensajes MQTT

Se publican lecturas individuales en estos tópicos:

| Tópico | Magnitud | Unidad |
| --- | --- | --- |
| `energy/production` | Producción solar | `kW` |
| `energy/consumption` | Consumo de la vivienda | `kW` |
| `energy/battery` | Nivel de batería | `%` |

El tópico de control `energy/control/simulator` recibe una configuración JSON retenida por el broker. El ingestor la publica al conectar y el simulador la aplica al recibirla; contiene `paused`, `duplicate_every`, `drop_every`, `delay_every`, `delay_seconds`, `invalid_every` e `invalid_kind`; `drop_every` omite las tres magnitudes durante ese ciclo. El simulador publica su presencia retenida cada 10 segundos en `energy/status/simulator` con `online`, `updated_at` en UTC y `control_subscription` (`pendiente`, `aceptada`, `rechazada` o `error`); el ingestor descarta fechas demasiado adelantadas y la API considera caducada la conexión tras `SIMULATOR_PRESENCE_TIMEOUT_SECONDS` sin renovación (30 segundos por defecto, rango de 25 a 3.600). El broker publica `online: false` si se desconecta de forma inesperada y el simulador publica ese estado al cerrarse correctamente.

```json
{
  "paused": false,
  "duplicate_every": 5,
  "drop_every": 0,
  "delay_every": 0,
  "delay_seconds": 8,
  "invalid_every": 7,
  "invalid_kind": "range"
}
```

Ejemplo de payload de batería (las lecturas de producción y consumo no incluyen `battery_capacity_kwh`):

```json
{
  "event_id": "identificador-único",
  "timestamp": "2026-12-10T12:00:00.000Z",
  "source": "simulator-1",
  "value": 76.5,
  "unit": "%",
  "battery_capacity_kwh": 10.0
}
```

El broker limita los mensajes MQTT a 4 KiB. La ingesta descarta JSON incorrecto, unidades inesperadas, potencias fuera de `0–30 kW`, niveles de batería fuera de `0–100 %` y marcas temporales sin zona horaria o más de cinco segundos adelantadas respecto al ingestor. El ingestor confirma un mensaje MQTT después de guardarlo en SQLite o descartarlo por inválido; si falla la escritura, deja el mensaje sin confirmar para que pueda volver a entregarse. El identificador único hace que repetir un evento ya guardado no cree otra fila. El ingestor y el simulador registran en sus logs si no pueden solicitar o el broker rechaza una suscripción MQTT.

El ingestor y el simulador aplican también el máximo de 4 KiB al procesar lecturas, presencia y controles, incluso al usar un broker externo.

## API local

Las rutas de API rechazan con `400` los parámetros de consulta desconocidos o repetidos; cada ruta solo admite los que documenta a continuación. La página principal mantiene sus parámetros de navegación `metric`, `hours` y `days`.

- `GET /healthz`: disponibilidad del proceso y SQLite, además de la conexión del ingestor con MQTT, el resultado de sus suscripciones en `mqtt_subscriptions` (`pendiente`, `aceptada`, error al solicitar o rechazada), la presencia reciente del simulador, la hora de inicio `ingestor_started_at`, el tiempo activo `ingestor_uptime_seconds` y el estado de retención (`data_retention_days`, hora y resultado de la última limpieza y filas eliminadas). El mapa de suscripciones se vacía al desconectarse MQTT y vuelve a aparecer al iniciar las solicitudes de suscripción tras reconectar. Devuelve `503` si SQLite no responde; las conexiones MQTT desconectadas se informan en el JSON sin marcar la API como caída. `ingestion_ready` indica si la conexión MQTT y la suscripción `energy/+` ya permiten recibir lecturas. Las demás rutas GET que necesitan SQLite también devuelven un error JSON `503` si la base de datos no está disponible. Las respuestas `503` incluyen `Retry-After: 5`.
- `GET /api/simulator/config` y `POST /api/simulator/config`: consultar o cambiar en caliente la pausa, capacidad, eficiencias y límites de carga de batería, potencia pico, escala de consumo, latitud, longitud, duplicados, retrasos y lecturas inválidas. La capacidad admite de 0,1 a 1000 kWh, las eficiencias de 0,1 a 1 y los límites de carga admiten un mínimo de 0 a 99 % menor que un máximo de 1 a 100 %, la latitud de −90° a 90° y la longitud de −180° a 180°; los intervalos de duplicación, omisión, retraso e invalidez admiten de 0 a 10.000 ciclos y el retraso de 0 a 300 segundos. La respuesta del POST indica con `publish_queued` si el cliente MQTT aceptó la publicación; no confirma que el simulador ya la haya aplicado.
- `GET /api/status`: conexión y suscripciones MQTT del ingestor, presencia del simulador (última actualización, antigüedad, umbral de caducidad, estado actual de `simulator_control_subscription` y último valor recibido en `simulator_last_control_subscription`), valor y antigüedad de la última lectura de cada magnitud, tamaños en bytes `database_size_bytes`, `database_wal_size_bytes` y `database_total_size_bytes`, estadísticas del proceso de ingesta actual, indicador de preparación `ingestion_ready`, retención configurada y estadísticas de limpieza (`data_retention_days`, `data_retention_running`, `data_retention_current_run_deleted`, `data_retention_last_run_at`, `data_retention_last_deleted`, `data_retention_deleted_total` y `data_retention_last_success`), hora UTC de inicio `ingestor_started_at`, tiempo activo `ingestor_uptime_seconds`, zona `timezone` y hora UTC `server_time`. Los contadores de limpieza son del proceso actual; el total se actualiza al confirmar cada lote, incluso si una limpieza falla a mitad. El estado actual de suscripción pasa a `desconocida` cuando la presencia del simulador caduca o se desconecta.
- `GET /api/tariff` y `POST /api/tariff`: consultar o guardar las tarifas planas de importación y compensación de excedentes, incluido su historial de fechas efectivas. Admiten valores de 0 a 10 €/kWh y se conservan en SQLite; el POST acepta cambios parciales y conserva la otra tarifa.
- Los POST de configuración no admiten parámetros de consulta y requieren `Content-Type: application/json`; si incluyen `Origin`, debe coincidir con el origen del panel. Se rechazan con `400` los objetos JSON que repiten una clave, para evitar que un valor sobrescriba silenciosamente a otro. Si SQLite no puede guardar un cambio, responden `503` con un error JSON y el detalle queda en el log del ingestor.
- `GET /api/tariff.csv`: descarga el historial completo de cambios de tarifa en CSV UTF-8 separado por punto y coma.
- `GET /api/energy`: energía producida, consumida y balance neto estimado en una ventana móvil de 24 horas, junto con la cobertura y el número de lecturas de cada cálculo. El recuento incluye solo muestras dentro de la ventana; puede diferir de las usadas internamente para interpolar el inicio. La serie de balance incluye también importación y excedente estimados al separar las áreas negativas y positivas de la curva, y el coste neto calculado con las tarifas planas configuradas. Integra la potencia con el método trapezoidal e ignora intervalos mayores que `MAX_ENERGY_GAP_SECONDS` (120 segundos por defecto, configurable entre 1 y 3.600).
- `GET /api/energy/daily?days=7`: desglose diario de producción, consumo, balance, importación y excedente estimados, junto con coste, crédito y coste neto estimados. `days` admite de 1 a 31; valores vacíos, no enteros o fuera de rango, y parámetros desconocidos o repetidos responden `400`. Cada serie incluye cobertura y respeta los cambios de horario de la zona configurada.
- `GET /api/energy/daily.csv?days=7`: descarga el mismo desglose en CSV UTF-8 separado por punto y coma, con energía, cobertura, costes estimados, precio medio aplicado, duración del día, zona horaria y una fila final de totales ponderados. Valida `days` y los parámetros de consulta igual que `/api/energy/daily`.
- `GET /api/readings?metric=production&hours=24`: histórico ordenado por fecha. `metric` admite `production`, `consumption`, `battery`, `battery_energy`, `balance`, `grid_import` y `grid_export`; `hours` va de 1 a 720 y `limit` admite de 1 a 5.000 lecturas (1.200 por defecto). Los parámetros desconocidos, repetidos, vacíos, no enteros o fuera de rango responden `400`. `total_count` informa cuántas lecturas hay en el periodo y `sampled` indica si la respuesta se redujo. `limit=1` devuelve el punto más reciente; con límites de 2 o 3 reparte las muestras a lo largo del tiempo; para límites mayores conserva los extremos y los mínimos y máximos de bloques temporales. Las métricas derivadas de red emparejan producción y consumo con la misma marca temporal y separan los valores positivos y negativos del balance; no modelan la batería. `battery_energy` convierte el porcentaje usando la capacidad almacenada en cada nueva lectura; las filas históricas anteriores a esta versión usan la capacidad configurada actualmente. Para esta métrica, `capacity_fallback_count` informa cuántas lecturas del periodo usan ese valor estimado y cada lectura incluye `capacity_fallback` y `capacity_kwh` para identificar si fue estimada y cuánta capacidad se aplicó.
- `GET /api/export.csv?metric=production&hours=24`: descarga las lecturas del periodo en CSV UTF-8, separado por punto y coma y con fechas UTC. `hours` va de 1 a 720; los parámetros desconocidos, repetidos, vacíos, no enteros o fuera de rango responden `400`. Usa `all=1` para exportar todo el histórico de la métrica. Para `battery_energy`, el CSV incluye la capacidad aplicada y si estaba registrada o se estimó con la configuración actual. El servidor transmite el archivo en bloques para no cargar el periodo entero en memoria.

## Estructura

```text
app.py                  Ingesta MQTT, almacenamiento SQLite y API HTTP
simulator.py            Generador y publicador de mediciones
config_utils.py         Validación compartida de entorno y JSON
maintenance.py          Copias, comprobación y compactación de SQLite
tests/test_core.py      Pruebas de validación, ingesta, energía y mantenimiento
.github/workflows/ci.yml Compilación, pruebas y configuración Docker Compose
web/index.html          Panel adaptable a escritorio y móvil
mosquitto/mosquitto.conf Configuración del broker local
docker-compose.yml      Arranque conjunto de los servicios
docs/ESTADO_PROYECTO.md Estado y siguientes pasos
```
