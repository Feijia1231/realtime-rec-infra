# Gateway image: code only. Models are mounted at run time (docs/decisions.md, 2026-12-08 CI).
# The rollout controller (Q29) is built from the same module: --build-arg CMD=./cmd/rollout
FROM golang:1.27 AS build
ARG CMD=.
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/app ${CMD}

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
EXPOSE 50051 9102
USER nonroot
ENTRYPOINT ["/app"]
CMD ["-rank-base", "/models/base", "-rank-gen", "/models/gen"]
