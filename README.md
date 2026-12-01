# Mini central de energía

## De qué va

Un panel local que muestra producción y consumo a partir de mediciones simuladas. Un proceso publica datos, otro los recibe y los almacena, y una interfaz presenta valores actuales e históricos.

La central no controlará una instalación eléctrica real; es una maqueta para entender cómo viajan y se observan datos continuos.

## Objetivo

Montar una pequeña tubería de telemetría de extremo a extremo y comprobar qué ocurre cuando los mensajes se retrasan, se duplican o se interrumpe una parte del sistema.

## Qué queremos aprender

- Modelar mediciones con marca temporal, unidad y origen.
- Usar mensajería pub/sub y entender tópicos, suscripciones y calidad de servicio.
- Separar productor, transporte, almacenamiento y visualización.
- Procesar eventos continuos sin bloquear el panel.
- Consultar datos recientes e históricos y representarlos en gráficos.
- Recuperarse de una desconexión y detectar datos atrasados o ausentes.
- Diferenciar simulación de telemetría e integración con dispositivos reales.

## Concepto que probaremos

Un simulador genera producción solar, consumo doméstico y nivel de batería. Publica cada medición en un tópico. Un servicio suscrito valida y almacena los eventos, mientras un panel muestra valores en directo y series temporales. La interrupción del simulador o del broker permitirá comprobar cómo se recupera el flujo.

## Cómo la desarrollaríamos

1. **Modelo de datos.** Definir magnitudes, unidades, origen y timestamp para cada lectura.
2. **Simulador.** Generar valores plausibles con ciclos de día/noche, nubes y cambios de consumo.
3. **Mensajería.** Publicar las mediciones mediante MQTT en un broker local.
4. **Ingesta y persistencia.** Validar y guardar las mediciones con una estrategia simple para consultar por periodo.
5. **Panel.** Mostrar valores actuales, gráficos sencillos y el estado de conexión de cada fuente.
6. **Pruebas de interrupción.** Parar y reiniciar componentes, introducir retrasos y documentar las pérdidas, duplicados y recuperación.

## Alcance inicial

- Un simulador, un broker local, un proceso de ingesta y un panel.
- Tres señales simuladas: producción, consumo y batería.
- Gráfico histórico y valores en vivo.
- Ejecución local, por ejemplo mediante contenedores, para levantar el conjunto fácilmente.

## Tecnologías candidatas

MQTT con Mosquitto, un backend ligero con almacenamiento temporal/relacional y una interfaz web con gráficos. Los contenedores pueden simplificar el arranque en local. Ninguna tecnología de hardware real es necesaria para el prototipo.

## Terminado cuando

El panel refleja mediciones simuladas en directo, permite consultar el historial y comunica claramente si el flujo está conectado o interrumpido. Al reiniciar el emisor o el transporte, se observa y explica cómo vuelve a fluir la telemetría.

## Fuera del primer prototipo

Control de inversores, conexión a la instalación doméstica, automatizaciones eléctricas y datos de producción real. El prototipo no debe presentarse como herramienta de monitorización real.
