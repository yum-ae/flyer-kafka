import websocket
import json
from confluent_kafka import Producer

# Kafka 設定
producer = Producer({'bootstrap.servers': 'kafka-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092'})
TOPIC = 'bitflyer-fx-trades'


# メッセージ送信コールバック
def acked(err, msg):
    if err is not None:
        print("Failed to deliver message:", err)
    else:
        print("Message produced:", msg.value().decode('utf-8'))

# WebSocket メッセージ受信処理
def on_message(ws, message):
    msg = json.loads(message)
    if "params" in msg:
        executions = msg["params"]["message"]
        for trade in executions:
            data = json.dumps(trade)
            producer.produce(TOPIC, value=data, callback=acked)
            producer.poll(0)

def on_open(ws):
    # チャンネル購読
    subscribe = {
        "method": "subscribe",
        "params": {
            "channel": "lightning_executions_FX_BTC_JPY"
        }
    }
    ws.send(json.dumps(subscribe))

# WebSocket 開始
ws = websocket.WebSocketApp(
    "wss://ws.lightstream.bitflyer.com/json-rpc",
    on_open=on_open,
    on_message=on_message
)

ws.run_forever()
