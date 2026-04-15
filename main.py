import asyncio
from mqtt_as import MQTTClient
from mqtt_local import config
import json
import ubinascii
import dht, machine
from machine import unique_id, Pin

control_destello = False

pin_led_interno = machine.Pin("LED", Pin.OUT)
pin_rele = machine.Pin(14, Pin.OUT)

# Obtiene los bytes únicos del hardware, los convierte a hexadecimal y luego a string
ID = ubinascii.hexlify(unique_id()).decode()

config["queue_len"] = 1  # Use event interface with default queue size
config["ssl"] = True
MQTTClient.DEBUG = True  # Optional: print diagnostic messages
client = MQTTClient(config)

d = dht.DHT11(machine.Pin(15))

#Inicializar base de datos:

def cargar_config():
    try:
        with open("basededatos.json", "r") as f:
            config = json.load(f)
    except (OSError, ValueError):
        # si no existe o está vacío
        config = {
            "setpoint": 25.0,
            "periodo": 5,
            "modo": "auto",
            "rele": 0
        }
        guardar_params(config)

    return config


def guardar_params(config):
    with open("basededatos.json", "w") as f:
        json.dump(config, f)

parametros = cargar_config()

setpoint = parametros["setpoint"]
periodo = parametros["periodo"]
modo = parametros["modo"]
rele = parametros["rele"]

async def destello():

    for _ in range(5):
        pin_led_interno.toggle()
        await asyncio.sleep(1)
    pin_led_interno.off()

async def control_rele():

    while True:

        try:
            d.measure()
            parametros["temperatura"] = d.temperature()
        except OSError:
            pass

        if parametros["modo"] == "auto":
            if parametros["temperatura"] > parametros["setpoint"]:
                pin_rele.value(0)
            else:
                pin_rele.value(1)

        elif parametros["modo"] == "manual":
            if parametros["rele"] == "1":
                pin_rele.value(0)
            elif parametros["rele"] == "0":
                pin_rele.value(1)

        await asyncio.sleep(1)

async def messages(client):  # Responde a mensajes entrantes
    # If MQTT V5 is used this would read
    # async for topic, msg, retained, properties in client.queue:
    async for topic, msg, retained in client.queue:
        topico = topic.decode()
        mensaje = msg.decode()

        if topico.endswith("/setpoint"):
            setpoint = float(mensaje)
            parametros["setpoint"] = setpoint
            guardar_params(parametros)

        if topico.endswith("/periodo"):
            periodo = int(mensaje)
            parametros["periodo"] = periodo
            guardar_params(parametros)

        if topico.endswith("/modo"):
            modo = str(mensaje)
            parametros["modo"] = modo
            guardar_params(parametros)

        if topico.endswith("/rele"):
            rele = mensaje
            parametros["rele"] = rele
            guardar_params(parametros)

        if topico.endswith("/destello"):
            await asyncio.create_task(destello())

async def up(client):  # Respond to connectivity being (re)established
    while True:
        await client.up.wait()  # Wait on an Event
        client.up.clear()
        await client.subscribe(f"{ID}/setpoint", 1)  # renew subscriptions
        await client.subscribe(f"{ID}/destello", 1)
        await client.subscribe(f"{ID}/rele", 1)
        await client.subscribe(f"{ID}/periodo", 1)
        await client.subscribe(f"{ID}/modo", 1)

async def tarea_publicar(client):
    while True:
        try:
            d.measure()
            t = d.temperature()
            h = d.humidity()

            data = {
                "temperatura":t,
                "humedad":h,
                "rele": parametros["rele"],
                "modo": parametros["modo"],
                "periodo": parametros["periodo"],
                "setpoint": parametros["setpoint"]
            }

            await client.publish(ID, json.dumps(data), qos=1)

            print("Publicado:", data)

            await asyncio.sleep(parametros["periodo"])
        except Exception as e:
            print(f"Error en lectura/publicación: {e}")

async def main(client):
    print(f"\nID del dispositivo: {ID}")
    client = MQTTClient(config)
    await client.connect()

    asyncio.create_task(up(client))
    asyncio.create_task(messages(client))
    asyncio.create_task(tarea_publicar(client))
    asyncio.create_task(control_rele())
    while True:
        await asyncio.sleep(1)

try:
    asyncio.run(main(client))
finally:
    asyncio.new_event_loop()  # Prevent LmacRxBlk:1 errors
