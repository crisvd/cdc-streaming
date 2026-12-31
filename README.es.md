# cdc-streaming

**Captura de cambios (CDC) desde un Postgres real, con decodificación lógica, hacia una réplica en DuckDB y una agregación en streaming, hecha para sobrevivir a un consumidor que se cae una y otra vez.** Las garantías de entrega están definidas y medidas, no supuestas.

## Cómo funciona

El consumidor **lee** los cambios del slot de replicación (`peek`), los **aplica** en el destino y **solo entonces** confirma el slot. Una caída en medio redelivera: la entrega es *at-least-once*. El destino guarda el último LSN aplicado **en la misma transacción** que los datos, así que una transacción redelivereda se omite y el *efecto* es exactly-once. Cada transacción de origen es una transacción del destino; ante un cambio que no puede aplicar (tabla desconocida, o una actualización que omite una columna TOAST de una fila que la réplica no tiene), **falla cerrado** y se detiene para que una persona decida (`resync` o `quarantine`). El slot se crea antes de la copia inicial, y el traslape se repite sin daño porque aplicar un cambio es idempotente por clave primaria (salvo un caso poco común que detiene al consumidor: [DECISIONS](docs/DECISIONS.md), 5). La copia es una sola transacción: si falla, queda la réplica anterior. Una columna nueva se agrega sola; borrar, renombrar o cambiar tipos no se propaga. La agregación (ingresos por ventana de 5 minutos y estado) se mantiene con **retracciones** dentro de la misma transacción, porque los pedidos se actualizan y se borran.

## Qué se midió (Postgres 16 real; solo la carga de trabajo es simulada y con semilla)

| Experimento | Resultado |
|---|---|
| Convergencia: 4.018 transacciones confirmadas + 179 revertidas, una columna agregada a mitad del flujo, el consumidor **muerto 6 veces** | La réplica es igual a la fuente fila por fila; la agregación es igual a un recálculo completo |
| Rendimiento (un proceso Python, una sentencia SQL por cambio) | 22.525 cambios en 471 s = **48 cambios/s** |
| Consumidor detenido (6.000 pasos mientras estaba caído) | El slot retuvo **10,4 MB** de WAL; ponerse al día tomó 143 s |
| Slot perdido (`max_slot_wal_keep_size = 32MB`) | `wal_status = lost`; `resync` (slot nuevo, copia, repetición) restablece la igualdad |
| Retracción vs emitir-una-vez (747 ventanas) | Un trabajo que emite cada ventana una vez publicaría un valor errado o ausente en **736 de 747 ventanas** (ingresos −17,9 %) |

## Lo que esto NO demuestra

**48 cambios/s no es una afirmación sobre CDC**: es un portátil, Python y SQL fila a fila; no medí qué parte domina. **El −17,9 % es una propiedad de esta carga**: el generador actualiza pedidos antiguos al azar, así que la mayoría de los cambios caen en ventanas ya cerradas (5.607 de 7.118); lo que se demuestra es el mecanismo, no la cifra. `test_decoding` es un plugin de pruebas (producción usa `pgoutput` o `wal2json`, normalmente con Debezium); no probé Debezium ni Kafka. Un consumidor, un slot, dos tablas, solo columnas escalares: `TRUNCATE`, los arreglos y las fechas que Python no representa (`infinity`, a. C.) detienen al consumidor. Las caídas son las que inyecté. Una prueba de integración (`test_lag_is_visible_and_drains`) falló una vez en la suite completa; en su momento no pude reproducirla y debilité la aserción. **Ahora sí la reproduje y encontré la causa:** `lag_bytes` cuenta todo el WAL posterior a `confirmed_flush_lsn`, y tras una ráfaga de inserts el auto-ANALYZE de autovacuum escribe WAL de catálogo (`pg_class`, `pg_statistic`) que la decodificación lógica nunca emite. Ese WAL puede caer después del último commit decodificado; no hay nada que aplicar, la posición confirmada no puede avanzar y el retraso **no baja aunque se espere**. Con 5 iteraciones sueltas lo vi una vez (51.608 bytes con 0 transacciones pendientes, más que los 47.416 iniciales, así que **la aserción debilitada anterior también habría fallado**); `pg_waldump` mostró que el tramo eran escrituras en `pg_class`, `pg_statistic` y su índice. La prueba ahora afirma la propiedad real del consumidor (no queda nada decodificable pendiente y `confirmed_flush_lsn` alcanzó el último commit decodificado) y una prueba nueva, `test_lag_counts_wal_the_consumer_will_never_receive`, provoca la causa con `ANALYZE`. Límite: no hice 25 + 25 corridas completas (la máquina iba lenta) y no medí la frecuencia real del evento.

**Advertencia:** un slot que nadie consume hace que Postgres retenga WAL hasta llenar el disco; al terminar, detén el consumidor y borra el slot (`docker compose down -v`).

## Uso

```bash
docker compose up -d
python -m venv .venv && .venv/Scripts/python -m pip install -r requirements.txt     # luego activa el entorno
python -m cdcstream setup && python -m cdcstream workload --steps 500 --add-column
python -m cdcstream run && python -m cdcstream verify
python -m unittest discover -s tests      # 41 pruebas
docker compose down -v
```
