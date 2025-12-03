import cv2
import grpc
import numpy as np
import time

import hub_streaming_pb2 as pb
import hub_streaming_pb2_grpc as pb2_grpc

SERVER = "192.168.100.59:50055"
TARGET_FPS = 30.0
WINDOW_NAME = "HUD Stream"

def run():
    channel = grpc.insecure_channel(SERVER)
    stub = pb2_grpc.HudServiceStub(channel)
    req = pb.HudRequest(target_fps=int(TARGET_FPS))

    cv2.namedWindow(WINDOW_NAME, cv2.WINDOW_NORMAL)
    last_time = time.time()
    frames = 0
    display_fps = 0.0

    try:
        for frame_msg in stub.StreamHud(req):
            # frame_msg.jpeg : bytes (JPEG)
            arr = np.frombuffer(frame_msg.jpeg, dtype=np.uint8)
            frame = cv2.imdecode(arr, cv2.IMREAD_COLOR)
            if frame is None:
                continue

            # 통신 FPS 계산 (간단)
            frames += 1
            now = time.time()
            if now - last_time >= 1.0:
                display_fps = frames / (now - last_time)
                frames = 0
                last_time = now

            # 타임스탬프와 FPS 오버레이
            try:
                ts_ms = int(frame_msg.ts)
                ts_s = ts_ms / 1000.0
                ts_str = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(ts_s))
            except Exception:
                ts_str = ""

            cv2.putText(frame, f"FPS: {display_fps:.1f}", (10,30),
                        cv2.FONT_HERSHEY_SIMPLEX, 1.0, (0,255,0), 2, cv2.LINE_AA)
            if ts_str:
                cv2.putText(frame, ts_str, (10,60),
                            cv2.FONT_HERSHEY_SIMPLEX, 0.6, (255,255,0), 1, cv2.LINE_AA)

            cv2.imshow(WINDOW_NAME, frame)

            if cv2.waitKey(1) & 0xFF == ord('q'):
                break

    except grpc.RpcError as e:
        print(f"[grpc error] code={e.code()} details={e.details() if hasattr(e, 'details') else e}")
    except KeyboardInterrupt:
        pass
    finally:
        cv2.destroyAllWindows()
        channel.close()

if __name__ == "__main__":
    run()