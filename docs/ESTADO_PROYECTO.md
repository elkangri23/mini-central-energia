# Estado del proyecto

**Corte:** 12 de diciembre de 2026

**Estado general:** prototipo local funcional con telemetría simulada.

El proyecto sirve para explorar generación de lecturas, ingesta MQTT, persistencia, histórico y estimaciones energéticas. No se conecta ni controla una instalación eléctrica real. No hay criterios de aceptación de producto ni una fecha de finalización acordados; las tareas pendientes de este documento son una propuesta de continuación, no una lista de fallos confirmados.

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

## Por hacer

Estas tareas requieren decidir el alcance final del proyecto. Conviene abordarlas en este orden:

1. **Definir el objetivo de entrega.** Confirmar si el producto termina como demostración local o si debe conectarse a una instalación real. Para hardware real hacen falta modelo de inversor/contador, protocolo, unidades, frecuencia de muestreo y requisitos de seguridad.
2. **Añadir pruebas automatizadas y CI.** El repositorio todavía no tiene una suite de pruebas ni un flujo de integración continua. Priorizar cálculos energéticos y cambios horarios, validadores, migración de una base antigua, almacenamiento MQTT, muestreo del histórico, exportaciones y comandos de mantenimiento.
3. **Preparar seguridad para cualquier despliegue en red.** El broker está configurado sin autenticación y la API no tiene autenticación. Aunque Compose publica los puertos en loopback, antes de permitir acceso desde una LAN o Internet se deben definir TLS, credenciales, ACL por tópico, autenticación HTTP y gestión de secretos.
4. **Validar recuperación operativa.** Hacer un ejercicio documentado de backup y restauración en una base desechable, y decidir frecuencia, destino externo, retención y alertas de espacio.
5. **Validar el panel en ejecución.** Revisar escritorio y móvil con datos reales de la aplicación, probar teclado y lector de pantalla, y comprobar los flujos de cambios de configuración, desconexión MQTT, retención y exportación.
6. **Definir el modelo energético si se amplía.** Las importaciones y excedentes son estimaciones derivadas de producción menos consumo y no modelan carga, descarga, pérdidas ni medición real de red. Acordar qué precisión se necesita antes de usarlas para decisiones o facturación.

## Comprobaciones conocidas

En la última revisión se compilaron los módulos Python, `docker compose config --quiet` aceptó la configuración y `git diff --check` no detectó errores de formato. No se ejecutó una suite automatizada ni se validó una instalación con hardware real. El proyecto debe seguir considerándose una demostración mientras esas validaciones y decisiones estén pendientes.

## Referencias

- [Guía de arranque, configuración, MQTT y API](../README.md)
- [Estado de la rama principal](https://github.com/elkangri23/mini-central-energia)
