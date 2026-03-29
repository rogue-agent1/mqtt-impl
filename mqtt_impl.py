#!/usr/bin/env python3
"""MQTT broker with pub/sub, QoS levels, retained messages, and wildcards."""
import sys, re
from collections import defaultdict

class MQTTMessage:
    def __init__(self, topic, payload, qos=0, retain=False):
        self.topic, self.payload, self.qos, self.retain = topic, payload, qos, retain

class MQTTClient:
    def __init__(self, client_id): self.id = client_id; self.subscriptions = {}; self.inbox = []
    def subscribe(self, topic_filter, qos=0): self.subscriptions[topic_filter] = qos
    def unsubscribe(self, topic_filter): self.subscriptions.pop(topic_filter, None)

class MQTTBroker:
    def __init__(self):
        self.clients = {}; self.retained = {}; self.stats = {"messages":0,"subscriptions":0}
    def connect(self, client):
        self.clients[client.id] = client; return {"type":"CONNACK","code":0}
    def subscribe(self, client_id, topic_filter, qos=0):
        client = self.clients.get(client_id)
        if not client: return None
        client.subscribe(topic_filter, qos); self.stats["subscriptions"] += 1
        for topic, msg in self.retained.items():
            if self._match(topic_filter, topic): client.inbox.append(msg)
        return {"type":"SUBACK","qos":qos}
    def publish(self, msg):
        self.stats["messages"] += 1
        if msg.retain: self.retained[msg.topic] = msg
        delivered = 0
        for client in self.clients.values():
            for tf, qos in client.subscriptions.items():
                if self._match(tf, msg.topic):
                    effective_qos = min(msg.qos, qos)
                    client.inbox.append(MQTTMessage(msg.topic, msg.payload, effective_qos))
                    delivered += 1; break
        return delivered
    def _match(self, filter_, topic):
        fp = filter_.split("/"); tp = topic.split("/")
        for i, f in enumerate(fp):
            if f == "#": return True
            if i >= len(tp): return False
            if f != "+" and f != tp[i]: return False
        return len(fp) == len(tp)

def main():
    broker = MQTTBroker()
    c1 = MQTTClient("sensor-1"); c2 = MQTTClient("dashboard"); c3 = MQTTClient("logger")
    broker.connect(c1); broker.connect(c2); broker.connect(c3)
    broker.subscribe("dashboard", "home/+/temperature")
    broker.subscribe("logger", "home/#")
    n = broker.publish(MQTTMessage("home/living/temperature", "22.5", qos=1))
    print(f"  Published to {n} subscribers")
    n = broker.publish(MQTTMessage("home/kitchen/humidity", "65%", retain=True))
    print(f"  Published humidity to {n} subscribers")
    print(f"  Dashboard inbox: {[(m.topic, m.payload) for m in c2.inbox]}")
    print(f"  Logger inbox: {[(m.topic, m.payload) for m in c3.inbox]}")
    print(f"  Stats: {broker.stats}")

if __name__ == "__main__": main()
