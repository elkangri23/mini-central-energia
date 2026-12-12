# Configuración

Compose lee las variables del archivo `.env` en la raíz del proyecto. `.env.example` contiene los valores iniciales; el servicio funciona sin crear `.env` si se aceptan los valores predeterminados.

```sh
cp .env.example .env
```

En PowerShell:

```powershell
Copy-Item .env.example .env
```

Edita `.env` antes del arranque. Para aplicar cambios a los valores predeterminados, recrea los servicios Python:

```sh
docker compose up -d --force-recreate ingestor simulator
```

Las entradas que cambies en el panel se guardan en SQLite y prevalecen frente al arranque siguiente. Pulsa **Restablecer valores iniciales** después de recrear los servicios para volver a usar los valores del entorno. `SIMULATOR_INITIAL_BATTERY_PERCENT` solo se utiliza cuando no hay un estado de batería guardado.

## Variables

| Variable | Predeterminado | Uso y límites |
| --- | ---: | --- |
| `HTTP_PORT` | `8000` | Puerto HTTP local, entero entre 1 y 65535. Compose enlaza el mismo número en el host y contenedor. |
| `STALE_AFTER_SECONDS` | `20` | Segundos sin una lectura antes de marcar una fuente como atrasada; entero mayor que cero. |
| `DELAYED_AFTER_SECONDS` | `5` | Antigüedad a partir de la que una lectura se cuenta como retrasada; número no negativo de segundos. |
| `FUTURE_TOLERANCE_SECONDS` | `5` | Cuánto puede adelantarse una marca de tiempo; número no negativo de segundos. |
| `MAX_ENERGY_GAP_SECONDS` | `120` | Hueco máximo entre muestras que se integra en energía; entero entre 1 y 3600. |
| `DATA_RETENTION_DAYS` | `0` | Retención: `0` desactiva purgas; de 1 a 36500 elimina lecturas antiguas, conservando margen `MAX_ENERGY_GAP_SECONDS`. |
| `SIMULATOR_PRESENCE_TIMEOUT_SECONDS` | `30` | Caducidad de presencia del simulador; entero entre 25 y 3600. |
| `SIMULATOR_INTERVAL_SECONDS` | `3` | Periodo entre ciclos; de 1 a 86400 segundos. |
| `SIMULATOR_TIMEZONE` | `Europe/Madrid` | Zona IANA usada para el perfil solar y los informes diarios. |
| `SIMULATOR_LATITUDE` | `40.4168` | Latitud en grados, −90 a 90. |
| `SIMULATOR_LONGITUDE` | `-3.7038` | Longitud en grados, −180 a 180; este positivo. |
| `SIMULATOR_SOLAR_PEAK_KW` | `5.2` | Potencia solar pico simulada, 0 a 30 kW. |
| `SIMULATOR_CONSUMPTION_SCALE` | `1.0` | Escala el perfil de consumo; 0.1 a 10. |
| `SIMULATOR_INITIAL_BATTERY_PERCENT` | `64` | Porcentaje inicial, 0 a 100, si no se puede recuperar estado persistido. |
| `BATTERY_CAPACITY_KWH` | `15` | Capacidad nominal simulada, 0.1 a 1000 kWh. |
| `BATTERY_CHARGE_EFFICIENCY` | `0.95` | Rendimiento de carga, de 0.1 a 1. |
| `BATTERY_DISCHARGE_EFFICIENCY` | `0.95` | Rendimiento de descarga, de 0.1 a 1. |
| `BATTERY_MIN_SOC_PERCENT` | `8` | Reserva mínima, 0 a 99 % y menor que el límite máximo. |
| `BATTERY_MAX_SOC_PERCENT` | `95` | Nivel máximo, 1 a 100 % y mayor que la reserva mínima. |
| `GRID_IMPORT_PRICE_EUR_KWH` | `0.25` | Tarifa plana estimada de importación, de 0 a 10 €/kWh. |
| `GRID_EXPORT_PRICE_EUR_KWH` | `0.07` | Compensación plana estimada de excedentes, de 0 a 10 €/kWh. |
| `SIMULATOR_DUPLICATE_EVERY` | `0` | Repite eventos cada N ciclos; 0 desactiva, máximo 10000. |
| `SIMULATOR_DROP_EVERY` | `0` | Omite el ciclo completo cada N ciclos; 0 desactiva, máximo 10000. |
| `SIMULATOR_DELAY_EVERY` | `0` | Marca eventos como antiguos cada N ciclos; 0 desactiva, máximo 10000. |
| `SIMULATOR_DELAY_SECONDS` | `8` | Antigüedad añadida al evento retrasado; 0 a 300 segundos. |
| `SIMULATOR_INVALID_EVERY` | `0` | Genera una lectura inválida cada N ciclos; 0 desactiva, máximo 10000. |
| `SIMULATOR_INVALID_KIND` | `unit` | Tipo de lectura inválida: `unit` (unidad incorrecta) o `range` (valor fuera de rango). |

Los intervalos de anomalías son ciclos del simulador, no segundos. Por ejemplo, `SIMULATOR_DUPLICATE_EVERY=5` genera un duplicado cada cinco ciclos. Los validadores impiden arrancar con varios valores fuera del formato o rango documentado; consulta los logs para identificar la variable.

## Parámetros internos de contenedor

En Compose, `MQTT_HOST=broker`, `MQTT_PORT=1883`, `DATABASE_PATH=/data/energy.db` y `SIMULATOR_STATE_PATH=/state/battery.json` conectan los servicios con la red y los volúmenes internos. No se suelen cambiar en `.env`. Para ejecutar Python fuera de Docker, hay que instalar y arrancar Mosquitto manualmente y configurar `MQTT_HOST`, `MQTT_PORT`, `DATABASE_PATH` y `SIMULATOR_STATE_PATH` en el entorno de los procesos.

No pongas credenciales, tokens ni datos personales en `.env` versionado. El archivo `.env` queda excluido por Git; las variables que usa esta demostración no incluyen claves de autenticación porque el broker/API locales no tienen login.
