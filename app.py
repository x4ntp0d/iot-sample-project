import json
import logging
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
import smbus2

BROKER = "192.168.1.73"
PORT = 1883
KEEPALIVE_SEC = 60
TOPIC = "gateberry/i2c/temperature"

I2C_BUS = 1
I2C_ADDRESS = 0x48
PUBLISH_INTERVAL_SEC = 5
PUBLISH_TIMEOUT_SEC = 5

LOG_FORMAT = "%(asctime)s %(levelname)s %(message)s"
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger("publisher")

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        logger.info("Conectado al broker MQTT")
    else:
        logger.warning("Fallo al conectar al broker MQTT, rc=%s", rc)


def on_disconnect(client, userdata, rc):
    if rc != 0:
        logger.warning("Desconexion inesperada, rc=%s", rc)
    else:
        logger.info("Desconexion solicitada")


def read_sensor(bus):
    try:
        data = bus.read_i2c_block_data(I2C_ADDRESS, 0x00, 2)
        raw_val = (data[0] << 8) | data[1]
        temp_raw = raw_val  # ADT7410: 16-bit two's complement
        if temp_raw & 0x8000:
            temp_raw -= 1 << 16
        return temp_raw / 128.0
    except Exception as exc:
        logger.exception("Error leyendo I2C: %s", exc)
        return None


def connect_with_retry(client):
    delay_sec = 1
    while True:
        try:
            client.connect(BROKER, PORT, KEEPALIVE_SEC)
            return
        except Exception as exc:
            logger.warning("No se pudo conectar a MQTT: %s. Reintento en %s s", exc, delay_sec)
            time.sleep(delay_sec)
            delay_sec = min(delay_sec * 2, 60)


def main():
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.will_set(TOPIC + "/status", payload="offline", qos=1, retain=True)
    client.reconnect_delay_set(min_delay=1, max_delay=120)

    connect_with_retry(client)
    client.loop_start()
    client.publish(TOPIC + "/status", payload="online", qos=1, retain=True)

    bus = smbus2.SMBus(I2C_BUS)
    try:
        while True:
            value = read_sensor(bus)
            if value is None:
                time.sleep(PUBLISH_INTERVAL_SEC)
                continue

            data = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "sensor_id": "temp",
                "value": round(value, 2),
                "unit": "C",
            }

            result = client.publish(TOPIC, json.dumps(data), qos=1)
            result.wait_for_publish(timeout=PUBLISH_TIMEOUT_SEC)

            if result.is_published():
                logger.info("Enviado a %s: %s", TOPIC, data)
            else:
                logger.warning("Publicacion pendiente o fallida")

            time.sleep(PUBLISH_INTERVAL_SEC)
    finally:
        client.publish(TOPIC + "/status", payload="offline", qos=1, retain=True)
        client.disconnect()
        client.loop_stop()
        bus.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("Interrumpido por el usuario")
