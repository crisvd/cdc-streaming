# cdc-streaming

**Captura de cambios (CDC) desde un Postgres real, con decodificación lógica, hacia una réplica en DuckDB y una agregación en streaming, hecha para sobrevivir a un consumidor que se cae una y otra vez.** Las garantías de entrega están definidas y medidas, no supuestas.

## Cómo funciona

El consumidor **lee** los cambios del slot de replicación (`peek`), los **aplica** en el destino y **solo entonces** confirma el slot. Una caída en medio redelivera: la entrega es *at-least-once*. El destino guarda el último LSN aplicado **en la misma transacción** que los datos, así que una transacción redelivereda se omite y el *efecto* es exactly-once. Cada transacción de origen es una transacción del destino; ante un cambio que no puede aplicar (tabla desconocida), **falla cerrado** y se detiene para que una persona decida. El slot se crea antes de la copia inicial, y el traslape se repite sin daño porque aplicar un cambio es idempotente por clave primaria. Una columna nueva se agrega sola; borrar, renombrar o cambiar tipos no se propaga. La agregación (ingresos por ventana de 5 minutos y estado) se mantiene con **retracciones** dentro de la misma transacción, porque los pedidos se actualizan y se borran.

## Qué se midió (Postgres 16 real; solo la carga de trabajo es simulada y con semilla)

| Experimento | Resultado |
|---|---|
| Convergencia: 4.018 transacciones confirmadas + 179 revertidas, una columna agregada a mitad del flujo, el consumidor **muerto 6 veces** | La réplica es igual a la fuente fila por fila; la agregación es igual a un recálculo completo |
| Rendimiento (un proceso Python, una sentencia SQL por cambio) | 22.525 cambios en 471 s = **48 cambios/s** |
| Consumidor detenido (6.000 pasos mientras estaba caído) | El slot retuvo **10,4 MB** de WAL; ponerse al día tomó 143 s |
| Slot perdido (`max_slot_wal_keep_size = 32MB`) | `wal_status = lost`; `resync` (slot nuevo, copia, repetición) restablece la igualdad |
| Retracción vs emitir-una-vez (747 ventanas) | Un trabajo que emite cada ventana una vez publicaría un valor errado o ausente en **736 de 747 ventanas** (ingresos −17,9 %) |

## Lo que esto NO demuestra

**48 cambios/s no es una afirmación sobre CDC**: es un portátil, Python y SQL fila a fila; no medí qué parte domina. **El −17,9 % es una propiedad de esta carga**: el generador actualiza pedidos antiguos al azar, así que la mayoría de los cambios caen en ventanas ya cerradas (5.607 de 7.118); lo que se demuestra es el mecanismo, no la cifra. `test_decoding` es un plugin de pruebas (producción usa `pgoutput` o `wal2json`, normalmente con Debezium); no probé Debezium ni Kafka. Un consumidor, un slot, dos tablas. Las caídas son las que inyecté. Una prueba de integración falló una vez en la suite completa y luego pasó 4 de 4 veces con la aserción original; no pude reproducirla, y cambié su aserción (de "retraso exactamente 0 bytes" a "nada pendiente y retraso menor a una décima parte"): es un chequeo más débil elegido después, y lo digo.

**Advertencia:** un slot que nadie consume hace que Postgres retenga WAL hasta llenar el disco; al terminar, detén el consumidor y borra el slot (`docker compose down -v`).

## Uso

```bash
docker compose up -d
python -m cdcstream setup && python -m cdcstream workload --steps 500 --add-column
python -m cdcstream run && python -m cdcstream verify
python -m unittest discover -s tests      # 35 pruebas
docker compose down -v
```
