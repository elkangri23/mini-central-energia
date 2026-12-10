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

Abre [http://localhost:8000](http://localhost:8000). La primera compilación descarga la imagen de Python y la del broker. Para detener los servicios, pulsa `Ctrl+C`; para arrancarlos en segundo plano, añade `-d` y después usa `docker compose down`.

El historial se conserva en el volumen `energy-data`, incluso al recrear los contenedores. Para borrar todos los datos locales de la maqueta, ejecuta `docker compose down -v`.

## Qué incluye

- **Broker:** Mosquitto acepta conexiones MQTT locales en el puerto `1883`.
- **Simulador:** publica producción solar, consumo doméstico y nivel de batería cada tres segundos. La producción sigue un ciclo de día y noche, con variación de nubes; el consumo tiene picos orientativos por la mañana y por la tarde.
- **Ingesta y API:** valida los mensajes, guarda lecturas en SQLite y expone el panel y el histórico por HTTP en el puerto `8000`.
- **Panel:** muestra el último valor de cada magnitud, el estado del broker y de las fuentes, y un gráfico que se puede cambiar entre métricas y periodos de 1, 6 o 24 horas, o siete días. En periodos largos el histórico se muestrea de forma uniforme y conserva el primer y último punto. Permite descargar las lecturas visibles en CSV y consultar contadores de recepción, duplicados, retrasos, mensajes no válidos y errores de almacenamiento.

Una fuente se marca como atrasada cuando pasan más de 20 segundos sin recibir una lectura nueva. Un mensaje se contabiliza como retrasado si su marca temporal llega con más de 5 segundos de demora. Los contadores y la demora media empiezan de nuevo al reiniciar el ingestor; el histórico SQLite se conserva. Al pausar el simulador, el panel refleja la interrupción; al reanudarlo, las medidas vuelven a llegar. Si se detiene el broker, los procesos intentan reconectarse.

## Simular anomalías e interrupciones

Puedes activar la publicación duplicada o con marca temporal atrasada desde un archivo `.env` local:

```sh
cp .env.example .env
```

Edita, por ejemplo, `SIMULATOR_DUPLICATE_EVERY=5` para repetir cada cinco ciclos los mismos eventos y `SIMULATOR_DELAY_EVERY=4` para marcar cada cuarto ciclo con ocho segundos de retraso. Después recrea el simulador:

```sh
docker compose up -d --force-recreate simulator
```

Pon ambas opciones en `0` y vuelve a recrear el servicio para regresar al modo normal. Para observar una parada del emisor, ejecuta `docker compose stop simulator` y reanúdalo con `docker compose start simulator`. Para observar la reconexión al broker, puedes usar los mismos comandos con `broker`. El indicador de fuente atrasada aparece tras 20 segundos sin lecturas, mientras que los contadores de demora detectan marcas temporales con más de cinco segundos de retraso.

## Mensajes MQTT

Se publican lecturas individuales en estos tópicos:

| Tópico | Magnitud | Unidad |
| --- | --- | --- |
| `energy/production` | Producción solar | `kW` |
| `energy/consumption` | Consumo de la vivienda | `kW` |
| `energy/battery` | Nivel de batería | `%` |

Ejemplo de payload:

```json
{
  "event_id": "identificador-único",
  "timestamp": "2026-12-10T12:00:00.000Z",
  "source": "simulator-1",
  "value": 2.45,
  "unit": "kW"
}
```

La ingesta descarta JSON incorrecto, unidades inesperadas, potencias fuera de `0–30 kW`, niveles de batería fuera de `0–100 %` y marcas temporales sin zona horaria o más de cinco segundos adelantadas respecto al ingestor. El identificador es único en SQLite, por lo que recibir de nuevo el mismo evento no crea una segunda fila.

## API local

- `GET /api/status`: conexión con MQTT, valor y antigüedad de la última lectura de cada magnitud, y estadísticas del proceso de ingesta actual.
- `GET /api/readings?metric=production&hours=24`: histórico ordenado por fecha. `metric` admite `production`, `consumption` y `battery`; `hours` va de 1 a 168.
- `GET /api/export.csv?metric=production&hours=24`: descarga las lecturas del periodo en CSV UTF-8, separado por punto y coma y con fechas UTC.

## Estructura

```text
app.py                  Ingesta MQTT, almacenamiento SQLite y API HTTP
simulator.py            Generador y publicador de mediciones
web/index.html          Panel adaptable a escritorio y móvil
mosquitto/mosquitto.conf Configuración del broker local
docker-compose.yml      Arranque conjunto de los servicios
```
