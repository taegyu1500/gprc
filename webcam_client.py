import cv2
import grpc
import numpy as np
import threading
import time

import webcam_pb2 as pb2
import webcam_pb2_grpc as pb2_grpc

def generate_control_stream():
    # 클라이언트가 서버로 보낼 제어 메시지 (시작 명령만 보내고 종료)
    yield pb2.StreamControl(command="Start_Stream", target_fps=30)
    # 실제 시스템에서는 필요에 따라 여기에 지속적으로 제어 메시지를 보낼 수 있습니다.

def run():
    SERVER_IP = '192.168.100.93:50051' 
    SAVE_VIDEO = True         # True로 하면 output.mp4로 저장
    TARGET_FPS = 30.0

    with grpc.insecure_channel(SERVER_IP) as channel:
        stub = pb2_grpc.CameraStreamStub(channel)
        
        response_iterator = stub.LiveStream(generate_control_stream())
        
        video_writer = None
        window_name = "Live Stream"
        frame_interval = 1.0 / TARGET_FPS
        last_display = 0.0

        # 통신 FPS 측정용 변수
        last_fps_time = time.time()
        frames_since_last = 0
        comm_fps = 0.0

        try:
            for chunk in response_iterator:
                np_arr = np.frombuffer(chunk.data, np.uint8)
                frame = cv2.imdecode(np_arr, cv2.IMREAD_COLOR)
                
                if frame is None:
                    continue

                # 통신(수신) 프레임 카운트
                frames_since_last += 1
                now = time.time()
                elapsed = now - last_fps_time
                if elapsed >= 1.0:
                    comm_fps = frames_since_last / elapsed
                    # 콘솔에 1초 단위로 출력
                    print(f"통신 FPS: {comm_fps:.2f}")
                    frames_since_last = 0
                    last_fps_time = now

                # 한 창에서 연속 재생
                # 화면에 통신 FPS 표시
                cv2.putText(frame, f"Comm FPS: {comm_fps:.1f}", (10,30),
                            cv2.FONT_HERSHEY_SIMPLEX, 1.0, (0,255,0), 2, cv2.LINE_AA)
                cv2.imshow(window_name, frame)

                # 영상 저장 초기화 (첫 프레임에서 크기 확보)
                if SAVE_VIDEO and video_writer is None:
                    h, w = frame.shape[:2]
                    fourcc = cv2.VideoWriter_fourcc(*'mp4v')  # 또는 'XVID'
                    video_writer = cv2.VideoWriter('output.mp4', fourcc, TARGET_FPS, (w, h))

                if SAVE_VIDEO and video_writer is not None:
                    video_writer.write(frame)

                # 프레임 속도 제어 (서버가 훨씬 빠르거나 느릴 때 안정화)
                now2 = time.time()
                sleep_time = frame_interval - (now2 - last_display)
                if sleep_time > 0:
                    time.sleep(sleep_time)
                last_display = time.time()

                if cv2.waitKey(1) & 0xFF == ord('q'):
                    break
                
        except grpc.RpcError as e:
            print(f"gRPC 오류: {e}")
        finally:
            if video_writer is not None:
                video_writer.release()
            cv2.destroyAllWindows()

if __name__ == '__main__':
    run()