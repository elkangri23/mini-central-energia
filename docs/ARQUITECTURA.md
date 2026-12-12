# Arquitectura, datos y decisiones

Este documento describe cómo se comporta el código actual. La guía de instalación, panel, API y operaciones está en el [README](../README.md); el alcance y las comprobaciones realizadas están en [Estado del proyecto](ESTADO_PROYECTO.md).

## Propósito y límites

Mini Central de Energía es una demostración local para desarrollar y observar un flujo de telemetría energética. El emisor que existe es un simulador, no un driver de un fabricante. No hay lectura de contador, control de inversor, carga de batería ni protecciones eléctricas reales.

El proyecto permite probar mensajería, persistencia, cálculos, históricos, exportaciones, estados de conexión y fallos simulados. Las estimaciones no deben usarse para facturación, dimensionamiento ni decisiones de seguridad.

## Componentes y flujo

```mermaid
flowchart LR
    S[simulator.py<br/>Python] -->|Lecturas MQTT QoS 1| M[Mosquitto 2]
    M -->|energy/+| A[app.py<br/>HTTP y MQTT]
    A -->|INSERT / consultas| D[(SQLite WAL<br/>energy.db)]
    A <-->|HTTP JSON / HTML| B[Navegador<br/>HTML CSS JS Canvas]
    A -->|Configuración retenida| M
    M -->|energy/control/simulator| S
    S -->|Presencia retenida y latido| M
    M -->|energy/status/simulator| A
```

### Responsabilidad por componente

| Componente | Responsabilidad | Persistencia / acceso |
| --- | --- | --- |
| `broker` | Enrutar MQTT, conservar controles/estado retenidos y mantener la persistencia de Mosquitto | Puerto de host `127.0.0.1:1883`; volumen `mosquitto-data` |
| `simulator` | Generar potencia solar, consumo y nivel de batería; escuchar controles; anunciar presencia | Publica por MQTT; estado de batería en `simulator-data` |
| `ingestor` | Validar y guardar lecturas; responder a panel, API, tarifas y controles; calcular energía y retención | HTTP en `127.0.0.1:8000`; SQLite `/data/energy.db` en `energy-data` |
| Navegador | Consultar la API y presentar tarjetas, tabla, controles y gráfico | No guarda el histórico en el navegador; `metric`, `hours` y `days` se reflejan en la URL |

Los servicios Python parten de `python:3.12-slim`; Mosquitto usa `eclipse-mosquitto:2`. La interfaz no usa un framework de JavaScript. Paho conecta Python con MQTT; SQLite y `http.server` proceden de la biblioteca estándar. Las restricciones de paquetes están en `requirements.txt`.

### Ciclo de una lectura

1. Cada `SIMULATOR_INTERVAL_SECONDS` (3 segundos por defecto) el simulador produce tres eventos: `production` en kW, `consumption` en kW y `battery` en %. Cada evento lleva `event_id`, marca temporal UTC, origen y valor. Batería incluye además `battery_capacity_kwh`.
2. El emisor publica a Mosquitto con QoS 1. El ingestor se suscribe a `energy/+`, aplica límite de 4 KiB y valida JSON, identificador, origen, unidad, magnitud, rango y fecha.
3. El ingestor guarda cada evento en SQLite. El identificador es clave primaria, por lo que un reintento no duplica una lectura ya guardada. El ACK manual de MQTT se envía tras guardar o descartar por inválida; un fallo de escritura queda sin ACK para permitir reentrega.
4. El panel consulta la API HTTP para tarjetas, energía, estado e histórico. El servidor calcula las derivadas, aplica límites/validaciones de parámetros y transmite CSV en bloques.

El simulador envía un latido de presencia retenido cada 10 segundos a `energy/status/simulator`; Mosquitto también publica su último estado si se desconecta inesperadamente. El ingestor publica el control retenido en `energy/control/simulator`, así una reconexión del emisor recupera la última configuración.

## Datos guardados

La base se inicializa al arrancar y habilita WAL. Las tablas principales son:

- `readings`: una fila por evento, con magnitud, valor, unidad, fuente, timestamp, hora de recepción y capacidad de batería si aplica. `event_id` identifica de forma única la fila; el índice por magnitud y timestamp acelera consultas del gráfico.
- `app_settings`: configuración del simulador y tarifas actuales persistidas.
- `tariff_history`: valores de compra y compensación junto con su instante efectivo para cálculos históricos.

La base está en el volumen Docker `energy-data`; la batería actual del simulador se mantiene como JSON atómico en `simulator-data`. `docker compose down` conserva ambos volúmenes. `docker compose down -v` elimina datos. La retención del histórico está desactivada si `DATA_RETENTION_DAYS=0`; si se activa, purga lecturas de forma periódica conservando margen de integración. Para compactar y reducir espacio en disco se requiere detener el ingestor y usar `maintenance.py vacuum`.

## Cálculos y significado

- **Energía:** integra muestras de potencia en kW con la regla del trapecio; kW·horas da kWh. Se ignoran pares de muestras separados por más de `MAX_ENERGY_GAP_SECONDS` y se informa la cobertura temporal calculada.
- **Balance:** compara producción y consumo en timestamps coincidentes. Un balance positivo significa excedente teórico; uno negativo, déficit teórico.
- **Importación y excedente:** separa las zonas negativas/positivas de la curva de balance interpolada. No resta carga/descarga de batería, pérdidas, autoconsumo medido ni importación/exportación real.
- **Batería en kWh:** `porcentaje × capacidad / 100`. Las nuevas muestras guardan la capacidad aplicada. Los registros antiguos sin capacidad usan la capacidad actual y la API/CSV marcan ese fallback.
- **Coste:** integra importación por tarifa plana de compra y excedente por tarifa plana de compensación, con la tarifa vigente en cada momento. No incluye impuestos, tramos horarios ni condiciones de contrato.
- **Días:** los límites se forman en `SIMULATOR_TIMEZONE`, por eso un día local puede durar 23, 24 o 25 horas al cambiar el horario estacional. Los timestamps en SQLite y MQTT se guardan en UTC.

## Decisiones de diseño y trade-offs

| Decisión | Motivo | Consecuencia |
| --- | --- | --- |
| Simulador se comunica por el mismo broker que un equipo externo | Permite ejercitar el contrato MQTT sin hardware | Las curvas son plausibles, no datos de campo ni calibrados |
| SQLite local en vez de un servidor separado | Instalación pequeña, reproducible y fácil de respaldar | Adecuado para el prototipo; no se ha dimensionado para alta concurrencia o despliegue distribuido |
| MQTT QoS 1, ACK manual y `event_id` | Reentrega ante fallos de escritura e idempotencia | La entrega es al menos una vez; el deduplicado elimina efectos repetidos al persistir |
| Timestamp UTC, informes en zona configurable | Evita ambigüedades en almacenamiento y cambios horarios | La UI convierte a hora local configurada para gráficas e informes |
| Conservar la capacidad en cada lectura de batería | Permite convertir históricos usando la capacidad real de simulación de ese momento | Los registros antiguos requieren fallback identificable |
| Huecos y cobertura explícitos | No ocultar la falta de mediciones integrando intervalos largos | Una ventana con pocos datos puede tener baja cobertura o valores nulos |
| Panel y broker ligados a loopback, sin login | Reduce exposición y facilita el arranque local | No publicar puertos en LAN/Internet; un despliegue remoto requiere TLS, autenticación, ACL y gestión de secretos |
| Sin framework web ni infraestructura adicional | Reduce dependencias de ejecución | La API, el servidor y el frontend se mantienen dentro del repositorio |

## Seguridad de la instalación

Compose publica únicamente HTTP y MQTT en `127.0.0.1`, pero Mosquitto permite clientes anónimos y la API no tiene autenticación. La página acepta POST solo desde su propio origen cuando el encabezado `Origin` está presente, pero esto no es autenticación de usuario. La configuración ayuda a mantener la demo local; no constituye una frontera de seguridad para un host compartido o una red.

Los contenedores `ingestor` y `simulator` tienen sistema de archivos raíz de solo lectura, capacidades retiradas, `no-new-privileges`, `/tmp` temporal y límites de logs. Estas defensas reducen privilegios del contenedor, pero no sustituyen las medidas necesarias para exponer el servicio a terceros.

## Mapa del repositorio

| Ruta | Contenido |
| --- | --- |
| `app.py` | Ingesta MQTT, esquema/migración SQLite, cálculos, API y servidor del panel |
| `simulator.py` | Modelos de generación/consumo/batería, publicaciones MQTT, controles y persistencia de SOC |
| `config_utils.py` | Validación de variables de entorno y rechazo de claves JSON duplicadas |
| `maintenance.py` | `check`, `backup` y `vacuum` para SQLite |
| `web/index.html` | Panel responsive, estilos, controles, interacción y Canvas |
| `docker-compose.yml`, `Dockerfile` | Servicios, volúmenes, puertos y endurecimiento de contenedores |
| `mosquitto/mosquitto.conf` | Persistencia, límite de payload y modo anónimo local |
| `tests/test_core.py` | Suite de pruebas de componentes y cálculos |
| `.github/workflows/ci.yml` | Validaciones automáticas en GitHub Actions |
| `.env.example` | Variables de entorno y valores predeterminados documentados |
