# Estado del proyecto

**Corte:** 12 de diciembre de 2026

**Estado general:** prototipo local funcional con telemetría simulada, suite automatizada y CI.

El alcance entregado es una demostración local para explorar generación de lecturas, ingesta MQTT, persistencia, histórico y estimaciones energéticas. No se conecta ni controla una instalación eléctrica real. El prototipo se considera cerrado cuando la CI de `main` está verde, Compose valida y las pruebas automatizadas pasan. Una ampliación de alcance requiere completar las verificaciones y decisiones pendientes de abajo.

## Hecho

- **Arranque local:** Docker Compose levanta Mosquitto, el ingestor HTTP/MQTT y el simulador; los puertos publicados quedan ligados a `127.0.0.1`.
- **Simulación:** producción solar aproximada por fecha, hora y ubicación; consumo doméstico variable; estado de batería persistente entre reinicios. La capacidad, eficiencias, límites, escala de consumo y ubicación se pueden cambiar en caliente.
- **Experimentos:** pausa, duplicación, omisión completa de ciclos, retraso de marcas temporales e inyección de lecturas inválidas. Los valores iniciales también se pueden fijar en `.env`.
- **Ingesta MQTT:** validación de JSON, unidades, rangos y marcas temporales; deduplicación por `event_id`; confirmación manual tras guardar o descartar; reintento de almacenamiento si SQLite falla.
- **Histórico SQLite:** modo WAL, migración de capacidad de batería por lectura y retención opcional. Las lecturas antiguas sin capacidad conservan compatibilidad mediante la configuración actual y quedan identificadas en API, gráfico y CSV.
- **Panel:** estado del broker, simulador y fuentes; energía estimada, tarifas editables e historial de tarifas; resúmenes de 24 horas y por día; gráfico accesible, enlaces compartibles y exportaciones CSV/PNG.
- **API:** rutas de salud y estado, controles de simulación y tarifas, energía, desglose diario, histórico muestreado y exportaciones CSV. Las entradas se validan y los errores de almacenamiento se exponen como respuestas HTTP.
- **Operación SQLite:** `maintenance.py` permite comprobar integridad, crear backups en línea sin sobrescribir destinos y compactar la base cuando los servicios están detenidos.
- **Contenedores:** raíz de solo lectura, capacidades retiradas, `no-new-privileges`, límites de logs y healthcheck HTTP.
- **Calidad:** 17 pruebas `unittest` para validaciones, migración SQLite, idempotencia MQTT, capacidad histórica, muestreo, cálculos, retención, simulación y backup. Las bases de prueba son temporales. GitHub Actions compila Python, ejecuta las pruebas y valida Docker Compose.

## Por hacer

No bloquean el uso del prototipo local; sí son requisitos para desplegarlo fuera del equipo local o presentarlo como producto validado:

1. **Despliegue en red:** el broker y la API no tienen autenticación. Antes de retirar el enlace a `127.0.0.1`, definir y verificar TLS, credenciales, ACL por tópico, autenticación HTTP y gestión de secretos.
2. **Recuperación operativa:** ensayar la restauración de un backup en una instalación desechable y comprobar que la aplicación lee los datos restaurados; después decidir frecuencia, destino externo, retención y alertas de espacio.
3. **Validación manual del panel:** revisar escritorio y móvil con datos en ejecución, teclado y lector de pantalla, y comprobar cambios de configuración, desconexión MQTT, retención y exportación. La CI no sustituye esta revisión visual y funcional.
4. **Integración física y precisión:** solo si se amplía el alcance. Hace falta identificar inversor/contador, protocolo, unidades, frecuencia de muestreo y requisitos de seguridad. Las importaciones y excedentes actuales son estimaciones derivadas de producción menos consumo; no modelan carga, descarga, pérdidas ni medición real de red.

## Comprobaciones conocidas

En la última revisión, las 17 pruebas pasaron con Python 3.12, `compileall` terminó correctamente, `docker compose config --quiet` aceptó la configuración y `git diff --check` no detectó errores de formato. No se validó el panel en un navegador, una restauración completa en Docker ni una instalación con hardware real. El proyecto sigue siendo una demostración local, no un sistema para operar una instalación eléctrica.

## Referencias

- [Guía de arranque, configuración, MQTT y API](../README.md)
- [Estado de la rama principal](https://github.com/elkangri23/mini-central-energia)
