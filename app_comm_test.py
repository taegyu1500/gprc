import grpc
import app_comm_pb2 as pb
import app_comm_pb2_grpc as pb_grpc
import json
import sys
import socket
import threading
import time
from concurrent import futures

def start_grpc_callback_server(bind_addr='0.0.0.0', bind_port=50053, timeout=12):
    """
    로컬에서 gRPC 서버를 띄워 AppCommService.SendJSON 호출을 수신합니다.
    반환: (server_thread, result_dict, stop_event, ready_event)
    result_dict['data']에 수신된 json 문자열 저장.
    """
    result = {'data': None, 'addr': None}
    stop_event = threading.Event()
    ready_event = threading.Event()

    class CallbackServicer(pb_grpc.AppCommServiceServicer):
        def SendJSON(self, request, context):
            result['data'] = request.json_payload
            peer = context.peer() if hasattr(context, "peer") else None
            result['addr'] = peer
            stop_event.set()
            return pb.JSONResponse(success=True, message="received by client")

    def _serve():
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
        pb_grpc.add_AppCommServiceServicer_to_server(CallbackServicer(), server)
        bind_target = f"{bind_addr}:{bind_port}"
        # add_insecure_port는 바인드할 포트를 리턴(성공 시)
        bound = server.add_insecure_port(bind_target)
        server.start()
        print(f"[callback server] started grpc server on {bind_target} (bound={bound})")
        ready_event.set()
        # stop 이벤트 또는 타임아웃 대기
        stop_event.wait(timeout=timeout)
        server.stop(0)

    t = threading.Thread(target=_serve, daemon=True)
    t.start()
    return t, result, stop_event, ready_event

def get_local_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(('8.8.8.8', 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return '127.0.0.1'

def send_json(target="192.168.100.54:50052", payload=None):
    # gRPC 콜백 서버 시작
    server_thread, server_result, stop_event, ready_event = start_grpc_callback_server(bind_addr='0.0.0.0', bind_port=50053, timeout=12)

    # 로컬 IP 포함한 callback 주소를 payload에 넣어 전송 (서버가 이를 읽어 클라이언트로 보내야 함)
    local_ip = get_local_ip()
    callback_addr = f"{local_ip}:50053"
    print(f"[client] local ip: {local_ip}, callback addr to advertise: {callback_addr}")

    # 콜백 서버가 실제로 시작될 때까지 대기 (최대 2초)
    if not ready_event.wait(timeout=2.0):
        print("[client] Warning: callback server may not have started before sending request")

    channel = grpc.insecure_channel(target)
    stub = pb_grpc.AppCommServiceStub(channel)
    req = pb.JSONRequest()

    base_payload = json.loads(payload) if payload else {}
    base_payload['callback'] = callback_addr
    base_payload['ts'] = int(time.time())
    req.json_payload = json.dumps(base_payload)

    try:
        resp = stub.SendJSON(req, timeout=5.0)
        print("[client] SendJSON resp:", resp.success, resp.message)
    except Exception as e:
        print("[client] RPC failed:", e)

    # 서버가 수신할 때까지 또는 타임아웃까지 대기
    stop_event.wait(timeout=12)
    received = server_result.get('data')
    if received:
        print("[client] Received callback via gRPC on 50053:")
        try:
            print(json.dumps(json.loads(received), indent=2, ensure_ascii=False))
        except Exception:
            print(received)
    else:
        print("[client] No callback received on 50053 (timeout)")

if __name__ == "__main__":
    payload = json.dumps({"event":"test_forward"})
    tgt = sys.argv[1] if len(sys.argv) > 1 else "192.168.100.54:50052"
    send_json(tgt, payload)