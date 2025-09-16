
import ssl
import json
import time
import paho.mqtt.client as mqtt

# AWS IoT Core details
AWS_IOT_ENDPOINT = "a3ncbr4hophorq-ats.iot.ap-south-1.amazonaws.com"
AWS_IOT_PORT = 8883
ROOT_CA = r"C:\Users\iot\Desktop\Projects\mail_middleware\rootCA.pem"
CERTIFICATE = r"C:\Users\iot\Desktop\Projects\mail_middleware\certificate.pem.crt"
PRIVATE_KEY = r"C:\Users\iot\Desktop\Projects\mail_middleware\privateKey.pem.key"
AWS_TOPIC = "$aws/rules/WMS_Ingest_pipeline_rule"

# Kaiterra MQTT details
KAITERRA_IP = "164.52.197.111"
KAITERRA_PORT = 1883
KAITERRA_TOPIC = "kaiterra/device/history/+"
FOOTFALL_TOPIC = "4ct/meetingroom"

# Initialize AWS MQTT client
def setup_aws_client():
    client = mqtt.Client("AWS_Publisher")
    client.tls_set(
        ca_certs=ROOT_CA,
        certfile=CERTIFICATE,
        keyfile=PRIVATE_KEY,
        tls_version=ssl.PROTOCOL_TLSv1_2,
    )
    client.connect(AWS_IOT_ENDPOINT, AWS_IOT_PORT)
    client.loop_start()
    return client

aws_client = setup_aws_client()

# Callback for Kaiterra MQTT connection
def on_kaiterra_connect(client, userdata, flags, rc):
    if rc == 0:
        #print("Connected to Kaiterra MQTT broker")
        client.subscribe(KAITERRA_TOPIC)
        client.subscribe(FOOTFALL_TOPIC)
    else:
        print(f"Failed to connect to Kaiterra MQTT with error code {rc}")

# Callback for received messages from Kaiterra
def on_kaiterra_message(client, userdata, msg):
    try:
        payload = msg.payload.decode()
        print(f"Received message from {msg.topic}: {payload}")

        # Determine the source based on the topic
        source = "kaiterra" if msg.topic.startswith("kaiterra") else "footfall"

        # Prepare data for AWS IoT
        data_to_publish = {
            "source": source,
            "device": msg.topic.split("/")[-1],  # Extract device ID from topic
            "timestamp": time.time(),
            "data": json.loads(payload)  # Assuming the payload is JSON
        }

        # Publish to AWS IoT
        result = aws_client.publish(AWS_TOPIC, json.dumps(data_to_publish), qos=1)
        print(f"Published to AWS IoT: {data_to_publish}, Result: {result.rc}")

    except json.JSONDecodeError:
        print(f"Invalid JSON received from {msg.topic}: {msg.payload.decode()}")
    except Exception as e:
        print(f"Error processing message from {msg.topic}: {e}")

# Initialize Kaiterra MQTT client
def setup_kaiterra_client():
    client = mqtt.Client("Kaiterra_Subscriber")
    client.on_connect = on_kaiterra_connect
    client.on_message = on_kaiterra_message
    client.connect(KAITERRA_IP, KAITERRA_PORT)
    return client

kaiterra_client = setup_kaiterra_client()

# Start Kaiterra MQTT loop
try:
    print("Starting MQTT loop...")
    kaiterra_client.loop_forever()
except KeyboardInterrupt:
    print("Stopping the script...")
    kaiterra_client.disconnect()
    aws_client.loop_stop()
    aws_client.disconnect()
