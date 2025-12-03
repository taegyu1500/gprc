import grpc
import time

import stream_example_pb2 as pb2
import stream_example_pb2_grpc as pb2_grpc

# 1. 서버로 보낼 메시지들을 생성하는 제너레이터
def generate_requests():
    messages = ["Hello Pi 1", "Data Chunk 1", "Data Chunk 2", "FINISH"]
    for i, msg in enumerate(messages):
        print(f"[클라이언트 송신]: {msg} (딜레이 0.5초)")
        yield pb2.StreamMessage(content=msg)
        time.sleep(0.5)

def run():
    # **중요:** Raspberry Pi 1의 IP 주소로 변경하세요.
    SERVER_IP = '192.168.100.93:50051' 
    
    with grpc.insecure_channel(SERVER_IP) as channel:
        stub = pb2_grpc.StreamServiceStub(channel)
        
        print(f"서버({SERVER_IP})에 양방향 스트리밍 요청...")
        
        # RPC 호출: 요청 스트림을 인자로 전달
        response_iterator = stub.BidirectionalStream(generate_requests())
        
        # 2. 서버로부터 오는 응답 스트림 처리
        try:
            for response in response_iterator:
                print(f"[클라이언트 수신]: {response.content}")
        except grpc.RpcError as e:
            print(f"gRPC 오류 발생: {e}")

if __name__ == '__main__':
    run()