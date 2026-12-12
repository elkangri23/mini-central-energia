# Mini central de energía

Demostración local de telemetría energética. Genera mediciones simuladas, las recibe por MQTT, las guarda en SQLite y las presenta en un panel web.

## Qué es y para qué sirve

Sirve para explorar, en un solo proyecto ejecutable, el recorrido de una señal energética: generación de lecturas, publicación MQTT, validación, almacenamiento, cálculo de históricos y visualización. También permite experimentar con retrasos, duplicados, desconexiones y lecturas inválidas para observar cómo se detectan y diagnostican.

**El sistema solo mide datos simulados.** No incorpora un controlador para inversores, contadores ni baterías reales, y no puede operar una instalación. Los valores solares, de consumo, batería, importación, excedente y coste son modelos demostrativos. Antes de conectarlo a equipos físicos habría que implementar y validar un adaptador para el modelo y protocolo concretos, y acordar las unidades, la seguridad y la precisión requeridas.

## Alcance funcional

- Simulación de producción solar según fecha y ubicación, consumo orientativo del hogar y porcentaje de batería con capacidad, eficiencias y límites configurables.
- Ingesta MQTT con validación, deduplicación, confirmación tras persistir o descartar y reintento de mensajes cuando falla SQLite.
- Base SQLite persistente con migraciones, retención opcional, backup online, comprobación de integridad y compactación.
- Panel web en español con estado de servicios, lecturas en directo, energía y cobertura, tarifas orientativas, gráfico histórico y exportaciones.
- Controles para pausar el simulador e inyectar duplicados, ciclos omitidos, marcas retrasadas y datos inválidos.
- API HTTP local para estado, lecturas, energía, tarifas, configuración y descargas CSV.

Las estimaciones de importación y excedente se obtienen del balance entre producción y consumo: no representan una medición de red ni consideran la batería. Las tarifas planas no son una factura. Consulta [Estado del proyecto](docs/ESTADO_PROYECTO.md) para el alcance validado y los pendientes de ampliación.

## Arquitectura y stack

```text
┌──────────────────┐   MQTT / QoS 1   ┌──────────────┐
│ simulator.py     │ ────────────────> │ Mosquitto 2  │
│ Python 3.12      │                   │ MQTT local   │
└──────────────────┘                   └──────┬───────┘
                                               │ energy/+
                                               ▼
┌──────────────────┐   HTTP / JSON    ┌──────────────┐
│ Navegador        │ <───────────────> │ app.py       │
│ HTML/CSS/JS      │                   │ API + MQTT   │
└──────────────────┘                   └──────┬───────┘
                                               │
                                               ▼
                                         ┌──────────┐
                                         │ SQLite   │
                                         │ volumen  │
                                         └──────────┘
```

| Área | Tecnología | Uso |
| --- | --- | --- |
| Ejecución y servicios | Docker Compose, Dockerfile y Python 3.12 | Construir y arrancar broker, ingestor y simulador |
| Mensajería | Eclipse Mosquitto 2; Paho MQTT 2.x | Publicar lecturas y controles con MQTT |
| API y persistencia | Servidor HTTP de la biblioteca estándar de Python; SQLite en modo WAL | Servir el panel/API y guardar lecturas, tarifas y configuración |
| Interfaz | HTML, CSS y JavaScript nativos; gráfico en Canvas | Panel adaptable sin framework de frontend |
| Pruebas y automatización | `unittest`, `compileall`, GitHub Actions | Verificar validaciones, persistencia, cálculos, simulador, mantenimiento y Compose |

La descripción de módulos, mensajes y rutas está en [Arquitectura, datos y decisiones](docs/ARQUITECTURA.md). Los comandos de la API están desarrollados en [API local](#api-local).

## Decisiones principales

- **Local primero:** los puertos HTTP y MQTT se publican en `127.0.0.1`; el broker permite acceso anónimo para simplificar la maqueta. No expongas esos puertos a una red sin añadir autenticación, TLS y ACL.
- **Simulación aislada del ingestor:** el productor publica por MQTT como lo haría un emisor externo, así se puede probar el contrato y fallos de comunicación sin hardware.
- **SQLite sin servicio externo:** facilita ejecutar y transportar el prototipo. WAL permite lecturas mientras se ingieren medidas; los datos viven en volúmenes Docker.
- **Confirmar MQTT después de guardar:** evita confirmar lecturas que no se han persistido. `event_id` hace idempotentes los reintentos.
- **Guardar capacidad junto con cada lectura de batería:** las lecturas futuras conservan la capacidad aplicada en ese momento; los registros históricos previos usan una estimación con la capacidad actual, identificada en API y exportaciones.
- **Informar de cobertura y huecos:** los cálculos energéticos integran potencia con trapecios y omiten huecos superiores a `MAX_ENERGY_GAP_SECONDS`; no se extrapola silenciosamente una ventana sin datos.
- **Historial de tarifas efectivo por fecha:** los costes históricos usan la tarifa que estaba vigente en cada intervalo y siguen siendo orientativos.
- **Nada controla equipos:** las medidas y controles están acotados al simulador. La integración física se deja para una especificación aparte.

## Índice

- [Instalar, arrancar y detener](#instalar-arrancar-y-detener)
- [Comprobar el funcionamiento](#comprobar-el-funcionamiento)
- [Usar el panel](#usar-el-panel)
- [Configurar y simular anomalías](#configurar-y-simular-anomalías-e-interrupciones)
- [Backups, restauración y mantenimiento](#backups-restauración-y-mantenimiento)
- [Variables de configuración](docs/CONFIGURACION.md)
- [Arquitectura y decisiones](docs/ARQUITECTURA.md)
- [Mensajes MQTT](#mensajes-mqtt)
- [API local](#api-local)
- [Solución de problemas](#solución-de-problemas)
- [Estructura](#estructura)

## Instalar, arrancar y detener

### Requisitos

- Docker Desktop o Docker Engine con Docker Compose v2.
- Git para clonar el repositorio.
- Para ejecutar la suite fuera de Docker: Python 3.12 y `pip`.

No hace falta instalar Mosquitto aparte: Compose descarga y ejecuta la imagen del broker.

### Instalación

```sh
git clone https://github.com/elkangri23/mini-central-energia.git
cd mini-central-energia
```

El proyecto arranca con valores predeterminados sin un archivo `.env`. Para personalizarlos, copia `.env.example` a `.env` (en PowerShell: `Copy-Item .env.example .env`) y edita el archivo. `.env` es configuración local; no añadas secretos ni datos reales al repositorio.

### Arranque

```sh
docker compose up --build -d
docker compose ps
```

Abre [http://localhost:8000](http://localhost:8000). Si cambias `HTTP_PORT`, usa el puerto configurado. Espera a que ingestor indique `healthy` en `docker compose ps`. Para ver los logs:

```sh
docker compose logs -f broker ingestor simulator
```

Para salir de los logs sin detener los servicios, pulsa `Ctrl+C`. Para detener los contenedores conservando sus volúmenes de datos:

```sh
docker compose down
```

**Borrar datos:** `docker compose down -v` elimina también las lecturas SQLite, las tarifas/configuración y el estado del simulador. Úsalo solo si quieres reiniciar la demostración desde cero.

Docker marca el servicio de ingesta como saludable cuando responden HTTP y SQLite. Si el broker se desconecta o el simulador deja de renovar su presencia, el estado de salud sigue indicando que el ingestor puede responder; `/healthz` informa de ambas conexiones por separado.

## Comprobar el funcionamiento

1. Confirma que `docker compose ps` muestra los tres servicios en ejecución y `ingestor` como `healthy`.
2. Abre el panel. Debe indicar que el broker está conectado y que la ingesta está lista; después de unos segundos aparecerán producción, consumo y nivel de batería.
3. Comprueba el estado y los datos desde una terminal:

   ```sh
   curl -fsS http://localhost:8000/healthz
   curl -fsS "http://localhost:8000/api/status"
   curl -fsS "http://localhost:8000/api/readings?metric=production&hours=1&limit=5"
   ```

   En PowerShell puedes usar `Invoke-RestMethod` con las mismas URL, por ejemplo `Invoke-RestMethod http://localhost:8000/healthz`. `healthz.status` y `healthz.database` deben ser `ok`; una vez conectado Mosquitto, `ingestion_ready` debe pasar a `true`. En `/api/status`, las fuentes se identifican en `sources` y el número de lecturas recientes en `ingestion`.
4. Ejecuta las pruebas automatizadas (ver [Pruebas](#pruebas)). Las pruebas usan directorios temporales y no modifican el volumen local.

### Pruebas

Con Python 3.12 desde la raíz del proyecto. Se recomienda un entorno virtual. En Linux/macOS:

```sh
python3 -m venv .venv
. .venv/bin/activate
```

En PowerShell:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
```

Después, en cualquiera de los dos sistemas:

```sh
python -m pip install -r requirements.txt
python -m compileall -q app.py simulator.py config_utils.py maintenance.py tests
python -m unittest discover -s tests -v
docker compose config --quiet
```

La suite incluye 17 casos para validación de configuración y JSON, migración de SQLite, ingesta y deduplicación, histórico, muestreo, cálculos energéticos, retención, simulación y backups. GitHub Actions ejecuta estas comprobaciones en push y pull request a `main`.

### Usar el panel

- **Vista general:** las tarjetas muestran la última producción, consumo y batería, con la hora de actualización. El balance es producción menos consumo. Los estados de conexión distinguen el servicio HTTP/SQLite, el broker, el simulador y las fuentes de datos.
- **Energía y cobertura:** la energía de las últimas 24 horas y el desglose diario son estimaciones integradas a partir de las potencias recibidas. Cobertura indica cuánto tiempo de la ventana cuenta con datos utilizables; los huecos grandes quedan excluidos.
- **Tarifas:** cambia el precio plano de compra y el crédito por excedentes y pulsa **Guardar tarifas**. Los cambios se guardan en SQLite con su fecha efectiva. **Restablecer valores iniciales** recupera los valores del entorno.
- **Experimentos del simulador:** edita los controles y pulsa **Aplicar configuración**. La aplicación guarda la configuración y la publica por MQTT; el estado del simulador confirma si aceptó el mensaje.
- **Histórico:** elige magnitud y periodo, navega por los puntos con ratón, toque o teclas de flecha; usa CSV para descargar datos y PNG para guardar el gráfico. La URL conserva métrica y periodo y **Copiar vista** copia un enlace a la selección actual.

Las demás capacidades del panel y las fórmulas energéticas están descritas en [Qué incluye](#qué-incluye), [Simular anomalías e interrupciones](#simular-anomalías-e-interrupciones) y [Mensajes MQTT](#mensajes-mqtt).

## Backups, restauración y mantenimiento

### Persistencia y retención

El historial y la configuración de los experimentos se conservan en el volumen `energy-data`; por defecto no se eliminan lecturas antiguas. `DATA_RETENTION_DAYS` permite activar una retención opcional. El nivel de batería simulado se guarda en `simulator-data`, incluso al recrear los contenedores. Si todavía no hay un estado guardado o no se puede leer, `SIMULATOR_INITIAL_BATTERY_PERCENT` define la carga inicial (64 % por defecto, de 0 a 100). Los contenedores del ingestor y el simulador usan raíz de solo lectura y escriben en sus volúmenes y en `/tmp`. Docker conserva como máximo tres archivos de log de 10 MB por servicio.

`DATA_RETENTION_DAYS` admite `0` (desactivada, valor predeterminado) o un entero de `1` a `36500`. Al activarla, la limpieza se ejecuta al arrancar y cada hora en lotes, con una pausa breve entre los lotes completos para ceder las escrituras SQLite a la ingesta MQTT. Conserva además `MAX_ENERGY_GAP_SECONDS` de margen para que la interpolación energética pueda consultar lecturas anteriores al inicio de su ventana. La retención elimina filas antiguas de SQLite, pero no reduce automáticamente el tamaño del archivo: las páginas liberadas se reutilizan.

### Copia y comprobación

La operación `backup` usa la API de backup online de SQLite y no detiene la ingesta. El destino debe ser un archivo nuevo; nunca se sobrescribe.

```sh
mkdir -p backups
docker compose run --rm --no-deps -v .:/backup ingestor python maintenance.py backup /backup/energy-backup.sqlite
docker compose run --rm --no-deps -v .:/backup ingestor python maintenance.py check /backup/energy-backup.sqlite
```

En PowerShell crea la carpeta con `New-Item -ItemType Directory -Force backups` y ejecuta los dos comandos Docker del bloque. Elige un nombre de backup nuevo cada vez, porque `maintenance.py backup` se niega a sobrescribir un destino existente. `backups/`, `*.sqlite` y `*.sqlite3` están excluidos de Git. Guarda una copia adicional en otro dispositivo o ubicación: el directorio del proyecto no protege frente a pérdida del disco.

### Restaurar una copia en Docker

La restauración reemplaza el histórico activo; detén primero los escritores. Conserva una copia de respaldo reciente y no continúes si la comprobación de integridad falla.

```sh
docker compose stop ingestor simulator
docker compose run --rm --no-deps -v .:/backup ingestor python maintenance.py check /backup/energy-backup.sqlite
```

Si la comprobación devuelve `SQLite íntegra`, copia los datos a un archivo temporal en el volumen, vuelve a comprobarlo, conserva la base anterior y hace el cambio con renombrados en el mismo volumen:

```sh
docker compose run --rm --no-deps -v .:/backup ingestor python -c "import os, shutil, sqlite3; source='/backup/energy-backup.sqlite'; target='/data/energy.db'; temporary=target+'.restore'; previous=target+'.pre-restore'; assert os.path.isfile(source) and os.path.isfile(target); assert not os.path.exists(previous), 'Ya existe energy.db.pre-restore'; shutil.copy2(source, temporary); db=sqlite3.connect(temporary); result=db.execute('PRAGMA integrity_check').fetchone()[0]; db.close(); assert result == 'ok', result; [os.remove(target+suffix) for suffix in ('-wal','-shm','-journal') if os.path.exists(target+suffix)]; os.replace(target, previous); os.replace(temporary, target)"
docker compose run --rm --no-deps ingestor python maintenance.py check
docker compose start ingestor simulator
```

La base anterior queda en el volumen como `/data/energy.db.pre-restore` por si hay que volver atrás. Si la comprobación final falla, no arranques el ingestor: recupera esa base anterior con los servicios detenidos y vuelve a comprobarla. Cuando confirmes que la aplicación lee la restaurada, elimina el archivo anterior solo si ya no lo necesitas.

### Compactar la base

`vacuum` requiere que el ingestor esté detenido y que ningún otro proceso escriba en SQLite. Muestra los tamaños de base y WAL antes y después:

```sh
docker compose stop ingestor
docker compose run --rm --no-deps ingestor python maintenance.py vacuum
docker compose start ingestor
```

Para borrar todos los datos locales (lecturas, tarifas, configuración y estado del simulador), ejecuta `docker compose down -v`. Esta operación no se puede deshacer.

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

## Solución de problemas

| Síntoma | Qué comprobar |
| --- | --- |
| No abre el panel | Confirma que `ingestor` está `healthy` en `docker compose ps`, prueba `http://localhost:8000/healthz` y revisa `docker compose logs ingestor`. Si usas otro `HTTP_PORT`, abre ese puerto. |
| El puerto 8000 ya está ocupado | Cambia `HTTP_PORT` en `.env` y recrea el servicio con `docker compose up -d --force-recreate ingestor`. |
| El puerto MQTT 1883 ya está ocupado | Detén el broker que use ese puerto o cambia el puerto de host en `docker-compose.yml`; el puerto interno del servicio sigue siendo 1883. |
| El panel abre pero faltan lecturas | Consulta `/healthz`: revisa `mqtt_connected`, `mqtt_subscriptions`, `simulator_connected` e `ingestion_ready`; después revisa `docker compose logs broker ingestor simulator`. Espera al menos un ciclo de publicación. |
| El simulador aparece desconectado | Mira los logs del simulador y del broker. La presencia caduca si no se renueva en `SIMULATOR_PRESENCE_TIMEOUT_SECONDS`; al detener el simulador, el panel debe señalar la interrupción. |
| El servicio no arranca tras editar `.env` | Lee el log del servicio: las variables numéricas y la zona horaria se validan y no se recortan silenciosamente. Corrige el formato/rango y vuelve a recrear el servicio. |
| Quiero reiniciar solo un servicio | Usa `docker compose restart ingestor`, `docker compose restart simulator` o `docker compose restart broker`. Esto conserva volúmenes. |
| No se conservan ajustes o datos | `docker compose down` conserva volúmenes; revisa que no usaras `docker compose down -v`, que los elimina. |

Para observar deliberadamente una desconexión de emisor o broker, sigue la guía de [simulación de anomalías](#simular-anomalías-e-interrupciones). No uses el panel como protección ni como sustituto de la lectura de un equipo real.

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
docs/ARQUITECTURA.md  Componentes, flujo de datos y decisiones
docs/CONFIGURACION.md Variables de entorno, valores y límites
```
