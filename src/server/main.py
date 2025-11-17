import zmq
import msgpack
import json
import time
import os
import threading
import socket
import uuid

DATA_DIR = 'data'
USERS_FILE = os.path.join(DATA_DIR, 'users.json')
CHANNELS_FILE = os.path.join(DATA_DIR, 'channels.json')
MESSAGES_FILE = os.path.join(DATA_DIR, 'messages.log')

MY_NAME = os.environ.get('MY_HOSTNAME', socket.gethostname())
MY_RANK = -1
COORDINATOR_NAME = None

REPLICA_TOPIC = "__REPLICATION"
SERVERS_TOPIC = "servers"

logical_clock = 0
clock_lock = threading.Lock()
replica_lock = threading.Lock()
seen_events = set()
message_counter = 0

# Sockets
context = zmq.Context.instance()
pub_socket = context.socket(zmq.PUB)
ref_socket = context.socket(zmq.REQ)
ref_lock = threading.Lock()

def increment_clock():
    global logical_clock
    with clock_lock:
        logical_clock += 1
        return logical_clock
def update_clock(received_clock):
    global logical_clock
    with clock_lock:
        if received_clock is None: return logical_clock
        logical_clock = max(logical_clock, received_clock)
        return logical_clock

def ensure_data_dir(): os.makedirs(DATA_DIR, exist_ok=True)
def load_data(filepath):
    ensure_data_dir()
    if not os.path.exists(filepath): return []
    try:
        with open(filepath, 'r') as f: return json.load(f)
    except json.JSONDecodeError: return []
def save_data(filepath, data):
    ensure_data_dir()
    unique_data = sorted(list(set(data)))
    with open(filepath, 'w') as f: json.dump(unique_data, f, indent=4)
def log_message(message_data):
    ensure_data_dir()
    with open(MESSAGES_FILE, 'a') as f: f.write(json.dumps(message_data) + '\n')

def reference_request(service, payload):
    request = {
        "service": service,
        "data": { **payload, "timestamp": int(time.time()), "clock": increment_clock() }
    }
    with ref_lock:
        ref_socket.send(msgpack.packb(request, use_bin_type=True))
        reply = msgpack.unpackb(ref_socket.recv(), raw=False)
    
    data = reply.get('data', {})
    update_clock(data.get('clock'))
    return data

def broadcast_replica(event_type, payload):
    event_id = f"{MY_NAME}:{uuid.uuid4().hex}" # ID único da mensagem
    
    # Marca este evento como "visto" para não processar o próprio broadcast
    with replica_lock:
        seen_events.add(event_id)
        
    packet = {
        "event": event_type,
        "message_id": event_id,
        "payload": payload,
        "clock": increment_clock()
    }
    pub_socket.send_multipart([
        REPLICA_TOPIC.encode('utf-8'), 
        msgpack.packb(packet, use_bin_type=True)
    ])

def announce_self_as_coordinator():
    global COORDINATOR_NAME
    COORDINATOR_NAME = MY_NAME
    print(f"[{MY_NAME}] Anunciando-se como Coordenador (Rank {MY_RANK})...")
    
    # Anuncia no tópico 'servers'
    data = {
        "service": "election",
        "data": { "coordinator": MY_NAME, "clock": increment_clock() }
    }
    pub_socket.send_multipart([
        SERVERS_TOPIC.encode('utf-8'),
        msgpack.packb(data, use_bin_type=True)
    ])
    
    # Também informa o referencia
    try:
        reference_request("announce", {"user": MY_NAME})
    except Exception as e:
        print(f"[{MY_NAME}] Falha ao anunciar-se para a referência: {e}")

# THREAD 2: Loop de Sincronia e Heartbeat
def heartbeat_and_sync_loop():
    global message_counter, COORDINATOR_NAME
    
    while MY_RANK == -1:
        time.sleep(1)
        
    while True:
        try:
            # Envia Heartbeat
            reference_request("heartbeat", {"user": MY_NAME})
            
            # A cada 10 mensagens, sincroniza o relógio
            if message_counter >= 10:
                message_counter = 0 # Reseta o contador
                
                # Pede o relógio e o coordenador ao 'referencia'
                response = reference_request("clock", {})
                
                if response.get('time'):
                    print(f"[{MY_NAME}] Sincronia de relógio centralizada. Tempo: {response['time']}")
                
                if not response.get('coordinator'):
                    announce_self_as_coordinator()
                else:
                    COORDINATOR_NAME = response.get('coordinator')
            
        except Exception as e:
            print(f"[{MY_NAME}] Erro na Thread de Heartbeat: {e}")
        
        time.sleep(5)

# THREAD 3: Loop de Subscrição
def subscriber_loop(users, channels):
    global COORDINATOR_NAME
    
    sub_socket = context.socket(zmq.SUB)
    sub_socket.connect("tcp://proxy:5558")
    sub_socket.setsockopt_string(zmq.SUBSCRIBE, SERVERS_TOPIC)
    sub_socket.setsockopt_string(zmq.SUBSCRIBE, REPLICA_TOPIC)
    
    print(f"[{MY_NAME}] Thread de Subscrição rodando.")

    while True:
        try:
            topic, payload = sub_socket.recv_multipart()
            topic = topic.decode('utf-8')
            message = msgpack.unpackb(payload, raw=False)

            if topic == SERVERS_TOPIC:
                # É um anúncio de eleição
                data = message.get('data', {})
                update_clock(data.get('clock'))
                new_coord = data.get('coordinator')
                if new_coord:
                    COORDINATOR_NAME = new_coord
                    print(f"[{MY_NAME}] Novo Coordenador ANUNCIADO: {COORDINATOR_NAME}")
            
            elif topic == REPLICA_TOPIC:
                event_id = message.get("message_id")
                
                # Verifica se já processamos este evento
                with replica_lock:
                    if not event_id or event_id in seen_events:
                        continue
                    seen_events.add(event_id)
                
                update_clock(message.get("clock"))
                event = message.get("event")
                payload = message.get("payload", {})

                print(f"[{MY_NAME}] Replicando evento '{event}' de {event_id}")

                # Aplica a mudança localmente
                if event == "user":
                    user = payload.get("user")
                    if user and user not in users:
                        users.append(user); save_data(USERS_FILE, users)
                
                elif event == "channel":
                    channel = payload.get("channel")
                    if channel and channel not in channels:
                        channels.append(channel); save_data(CHANNELS_FILE, channels)
                
                elif event in ("publish", "direct_message"):
                    log_message(payload)

        except Exception as e:
            print(f"[{MY_NAME}] Erro na Thread de Subscrição: {e}")

# THREAD 1: Loop Principal
def main():
    global MY_RANK, message_counter
    
    users = load_data(USERS_FILE)
    channels = load_data(CHANNELS_FILE)
    
    # Conecta Sockets globais
    rep_socket = context.socket(zmq.REP)
    rep_socket.connect("tcp://broker:5556")
    pub_socket.connect("tcp://proxy:5557")
    ref_socket.connect("tcp://referencia:5559")

    # Registro Inicial
    try:
        rank_data = reference_request("rank", {"user": MY_NAME})
        MY_RANK = rank_data.get('rank')
        if MY_RANK is None: raise RuntimeError("Não foi possível obter o rank.")
        print(f"[{MY_NAME}] Servidor Registrado. Meu Rank: {MY_RANK}")
    except Exception as e:
        print(f"[{MY_NAME}] FALHA CRÍTICA: Não foi possível registrar com a referência: {e}")
        return
    
    # Inicia as threads de background
    threading.Thread(target=heartbeat_and_sync_loop, daemon=True).start()
    threading.Thread(target=subscriber_loop, args=(users, channels), daemon=True).start()

    print(f"[{MY_NAME}] Servidor pronto para receber requisições.")
    
    while True:
        try:
            message_bytes = rep_socket.recv()
            message = msgpack.unpackb(message_bytes, raw=False)
            
            service = message.get('service')
            data = message.get('data', {})
            update_clock(data.get('clock'))
            
            response = {}
            current_time = int(time.time())
            message_counter += 1

            if service == 'login':
                user = data.get('user')
                if user:
                    if user not in users:
                        users.append(user); save_data(USERS_FILE, users)
                        broadcast_replica("user", {"user": user})
                    response = {"status": "sucesso"}
                else: response = {"status": "erro", "description": "Nome de usuário não fornecido"}

            elif service == 'users':
                response = {"users": users}

            elif service == 'channel':
                channel = data.get('channel')
                if channel:
                    if channel not in channels:
                        channels.append(channel); save_data(CHANNELS_FILE, channels)
                        broadcast_replica("channel", {"channel": channel})
                        response = {"status": "sucesso"}
                    else: response = {"status": "erro", "description": "Canal já existe"}
                else: response = {"status": "erro", "description": "Nome de canal não fornecido"}

            elif service == 'channels':
                response = {"users": channels}

            elif service == 'publish':
                user, channel, msg = data.get('user'), data.get('channel'), data.get('message')
                if channel in channels:
                    pub_message = {"type": "channel", "channel": channel, "user": user, "message": msg, "timestamp": current_time, "clock": increment_clock()}
                    pub_socket.send_multipart([channel.encode('utf-8'), msgpack.packb(pub_message, use_bin_type=True)])
                    log_message(pub_message)
                    broadcast_replica("publish", pub_message)
                    response = {"status": "OK"}
                else: response = {"status": "erro", "message": "Canal não existe"}

            elif service == 'message':
                src, dst, msg = data.get('src'), data.get('dst'), data.get('message')
                if dst in users:
                    pub_message = {"type": "private", "from": src, "to": dst, "message": msg, "timestamp": current_time, "clock": increment_clock()}
                    pub_socket.send_multipart([dst.encode('utf-8'), msgpack.packb(pub_message, use_bin_type=True)])
                    log_message(pub_message)
                    broadcast_replica("direct_message", pub_message)
                    response = {"status": "OK"}
                else: response = {"status": "erro", "message": "Usuário não existe"}
            else:
                response = {"status": "erro", "description": "Serviço desconhecido"}

            final_response = {"service": service, "data": {**response, "clock": increment_clock()}}
            rep_socket.send(msgpack.packb(final_response, use_bin_type=True))

        except Exception as e:
            print(f"[{MY_NAME}] Erro no loop principal: {e}")
            try:
                error_response = {"service": "error", "data": {"status": "erro", "description": str(e), "clock": increment_clock()}}
                rep_socket.send(msgpack.packb(error_response, use_bin_type=True))
            except zmq.ZMQError: pass

if __name__ == "__main__":
    main()