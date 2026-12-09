# Model image (Q28): ranker files only; an initContainer copies them into the gateway pod, so
# the pod spec pins (gateway image, model image) together and `rollout undo` restores both.
#   docker build -f infra/k8s/models.Dockerfile --build-arg BASE=baseh100 --build-arg GEN=genBh100 \
#     -t rri-models:baseh100-genBh100 data/models
FROM busybox:1.37
ARG BASE
ARG GEN
COPY ${BASE} /models/base
COPY ${GEN} /models/gen
USER 65532
ENTRYPOINT ["cp", "-r", "/models/.", "/shared/"]
