import json
import random
import time
import paho.mqtt.client as mqtt

# AWS IoT Core Connection Details
AWS_IOT_ENDPOINT = "a3ncbr4hophorq-ats.iot.ap-south-1.amazonaws.com"
AWS_IOT_PORT = 8883
ROOT_CA = r"C:\Users\iot\Desktop\Projects\mail_middleware\rootCA.pem"
CERTIFICATE = r"C:\Users\iot\Desktop\Projects\mail_middleware\certificate.pem.crt"
PRIVATE_KEY = r"C:\Users\iot\Desktop\Projects\mail_middleware\privateKey.pem.key"
AWS_TOPIC = "$aws/rules/WMS_Ingest_pipeline_rule"

# List of device IDs
device_ids = [
    "c0:49:ef:fd:f8:4c",
    "c0:49:ef:fd:d6:78",
    "c0:49:ef:fd:d7:70",
    "c0:49:ef:fe:03:e0",
    "c0:49:ef:fd:d9:74",
    "c0:49:ef:fd:d9:d8"
]

# Function to determine air quality
def get_air_quality(nh3_value):
    if 90 <= nh3_value <= 95:
        return "Good"
    elif 96 <= nh3_value <= 110:
        return "Moderate"
    else:
        return "Bad"

# MQTT Connect Function
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("✅ Connected to AWS IoT Core")
    else:
        print(f"⚠️ Connection failed with code {rc}")

# Setup MQTT Client
client = mqtt.Client()
client.tls_set(ROOT_CA, certfile=CERTIFICATE, keyfile=PRIVATE_KEY)
client.on_connect = on_connect
client.connect(AWS_IOT_ENDPOINT, AWS_IOT_PORT, 60)
client.loop_start()  # Start MQTT loop in the background

# Continuous loop to send data
while True:
    shuffled_devices = random.sample(device_ids, len(device_ids))  # Shuffle devices every minute
    
    for device_id in shuffled_devices:
        nh3_value = round(random.uniform(90, 120), 6)  # Generate NH3 value
        air_quality = get_air_quality(nh3_value)

        payload = {
            "deviceId": device_id,
            "data": {
                "ADC Voltage": round(random.uniform(0.1, 0.5), 6),
                "Sensor Voltage": round(random.uniform(0.1, 0.5), 6),
                "Rs in Kohm": round(random.uniform(200, 250), 6),
                "NH3 in ppm": nh3_value,
                "Air Quality": air_quality
            }
        }

        # Convert to JSON and publish to AWS IoT Core
        payload_json = json.dumps(payload)
        print("📤 Publishing to AWS IoT:", payload_json)
        client.publish(AWS_TOPIC, payload_json, qos=1)

        time.sleep(10)  # Wait 10 seconds before sending the next device data
