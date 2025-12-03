import cv2
import grpc
import time
import logging
from concurrent import futures

import webcam_pb2 as pb2
import webcam_pb2_grpc as pb2_grpc

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class CameraStreamer(pb2_grpc.CameraStreamServicer):
    def LiveStream(self, request_iterator, context):
        cap = cv2.VideoCapture(0)
        frame_id = 0

        # FPS 계측 변수
        last_report = time.monotonic()
        frames_since_report = 0
        encode_time_acc = 0.0

        while cap.isOpened():
            start_capture = time.monotonic()
            ret, frame = cap.read()
            if not ret:
                logger.warning("카메라 프레임 읽기 실패")
                break

            # JPEG 인코딩 및 시간 측정
            encode_start = time.monotonic()
            encode_param = [int(cv2.IMWRITE_JPEG_QUALITY), 90]
            _, encoded_image = cv2.imencode('.jpg', frame, encode_param)
            encode_time = time.monotonic() - encode_start
            encode_time_acc += encode_time

            frame_data = encoded_image.tobytes()

            try:
                yield pb2.FrameChunk(
                    data=frame_data,
                    frame_id=frame_id,
                    status_info="Streaming OK"
                )
            except Exception as e:
                logger.error(f"클라이언트 전송 중 예외: {e}")
                break

            frame_id += 1
            frames_since_report += 1

            # 1초 간격으로 FPS 및 인코딩 평균 출력
            now = time.monotonic()
            elapsed = now - last_report
            if elapsed >= 1.0:
                fps = frames_since_report / elapsed
                avg_encode_ms = (encode_time_acc / frames_since_report) * 1000 if frames_since_report else 0
                logger.info(f"STREAM FPS={fps:.2f} (frames={frames_since_report}), avg encode={avg_encode_ms:.1f} ms")
                # 리셋
                last_report = now
                frames_since_report = 0
                encode_time_acc = 0.0

            # 전송 제어(필요시)
            time.sleep(0.01)

        cap.release()


if __name__ == '__main__':
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    pb2_grpc.add_CameraStreamServicer_to_server(CameraStreamer(), server)

    server_address = '192.168.100.93:50051'
    server.add_insecure_port(server_address)
    server.start()
    logger.info(f"웹캠 스트리밍 서버 시작됨: {server_address}")
    try:
        while True:
            time.sleep(86400)
    except KeyboardInterrupt:
        server.stop(0)