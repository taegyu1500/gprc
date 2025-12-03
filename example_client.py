import grpc
import calculator_pb2
import calculator_pb2_grpc

def run():
    # **중요:** 서버(Raspberry Pi 1)의 실제 IP 주소와 포트로 연결
    # 아래 'RASPBERRY_PI_1_IP' 부분을 실제 서버 라즈베리 파이의 IP 주소로 바꿔야 합니다.
    # 예: '192.168.0.10:50051'
    SERVER_IP = '192.168.100.93:50051' 
    
    # 서버 채널 생성
    with grpc.insecure_channel(SERVER_IP) as channel:
        # 스텁 생성
        stub = calculator_pb2_grpc.CalculatorStub(channel)
        
        # Add 메서드 호출 (RPC 요청)
        request = calculator_pb2.AddRequest(a=15, b=7)
        print(f"서버에 요청 중: {request.a} + {request.b}")
        
        try:
            # 응답 받기
            response = stub.Add(request)
            print(f"서버로부터 응답 받음: 결과 = {response.result}")
        except grpc.RpcError as e:
            print(f"gRPC 오류 발생: {e}")

if __name__ == '__main__':
    run()