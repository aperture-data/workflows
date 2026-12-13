# Pull base image.
ARG VERSION=latest
FROM aperturedata/workflows-base:${VERSION}

ENV APP_NAME=workflows-object-detection

RUN pip3 install torch==2.14.1 torchvision==0.29.2 --index-url https://download.pytorch.org/whl/cpu

ENV TORCH_HOME=/opt/torch
ADD --checksum=sha256:907ea3f91ff92242bc1baea8049276a3e76bca48ce7560bd268cc029f37977b5 https://download.pytorch.org/models/fasterrcnn_mobilenet_v3_large_320_fpn-907ea3f9.pth /opt/torch/hub/checkpoints/fasterrcnn_mobilenet_v3_large_320_fpn-907ea3f9.pth
ADD --checksum=sha256:258fb6c638b15964ddcdd1ae0748c5eef1be9e732750120cc857feed3faac384 https://download.pytorch.org/models/fasterrcnn_resnet50_fpn_coco-258fb6c6.pth /opt/torch/hub/checkpoints/fasterrcnn_resnet50_fpn_coco-258fb6c6.pth
ADD --checksum=sha256:eeacb38b7cec8cf93c57867e05eaab621047f19b0d2ec5accaa405f690da15b7 https://download.pytorch.org/models/retinanet_resnet50_fpn_coco-eeacb38b.pth /opt/torch/hub/checkpoints/retinanet_resnet50_fpn_coco-eeacb38b.pth

COPY app /app/

RUN --network=none cd /app && python -c "from infer import BboxDetector; [BboxDetector(name) for name in ('frcnn-mobilenet', 'frcnn-resnet', 'retinanet')]"
