import zmq
import msgpack
import time
import os

HEARTBEAT_TIMEOUT = 30
lamport_clock = 0
rank_counter = 0
current_leader = None
server_registry = {}

zmq_context = zmq.Context()

def update_lamport_time(received_clock=0):
    global lamport_clock
    lamport_clock = max(lamport_clock, received_clock) + 1
    return lamport_clock

def prune_inactive_peers():
    global server_registry, current_leader
    now = time.time()
    active_registry = {}

    # Filtra apenas os servidores que enviaram heartbeat recente
    for name, info in server_registry.items():
        if (now - info['last_heartbeat']) < HEARTBEAT_TIMEOUT:
            active_registry[name] = info

    server_registry = active_registry

    active_list = [{"name": name, "rank": info["rank"]}
                   for name, info in server_registry.items()]

    # Se o líder atual não está mais na lista ativa, ele "caiu"
    if current_leader not in server_registry:
        current_leader = None

    return active_list


def main():
    global server_registry, rank_counter, current_leader

    print("Iniciando Servidor de Referência...")
    registry_socket = zmq_context.socket(zmq.ROUTER)
    registry_socket.bind("tcp://*:5559")

    while True:
        try:
            # Aguarda uma mensagem de 3 partes
            client_id, empty_frame, request_bytes = registry_socket.recv_multipart()

            message = msgpack.unpackb(request_bytes, raw=False)
            service_name = message.get('service')
            payload = message.get('data', {})
            received_clock = payload.get('clock', 0)

            response_payload = {}

            # Roteamento de Serviços
            if service_name == 'rank':
                # Um novo servidor está se registrando
                peer_name = payload.get('user')
                if peer_name not in server_registry:
                    server_registry[peer_name] = {
                        "rank": rank_counter, "last_heartbeat": time.time()}
                    rank_counter += 1
                response_payload = {"rank": server_registry[peer_name]["rank"]}

            elif service_name == 'list':
                # Um servidor pede a lista de pares ativos
                response_payload = {"list": prune_inactive_peers()}

            elif service_name == 'heartbeat':
                # Um servidor envia uma prova de vida
                peer_name = payload.get('user')
                if peer_name in server_registry:
                    server_registry[peer_name]["last_heartbeat"] = time.time()
                    response_payload = {"status": "OK"}
                else:
                    response_payload = {
                        "status": "erro", "description": "Servidor não registrado."}

            elif service_name == 'clock':
                # Servidor pede o tempo mestre e o estado do líder
                response_payload = {
                    "time": time.time(),
                    "coordinator": current_leader
                }

            elif service_name == 'announce':
                # Servidor se anuncia como líder
                current_leader = payload.get('user')
                print(f"[Referência] Novo coordenador definido: {current_leader}")
                response_payload = {"status": "OK"}

            else:
                response_payload = {
                    "status": "erro", "description": "Serviço desconhecido"}

            # Constrói e envia a resposta
            response_message = {
                "service": service_name,
                "data": {**response_payload, "clock": update_lamport_time(received_clock)}
            }

            registry_socket.send_multipart([
                client_id,
                empty_frame,
                msgpack.packb(response_message, use_bin_type=True)
            ])

        except Exception as e:
            print(f"Erro no servidor de referência: {e}")


if __name__ == "__main__":
    main()