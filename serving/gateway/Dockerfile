# Gateway image: code only. Models are mounted at run time (docs/decisions.md, 2026-12-08 CI).
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/gateway .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/gateway /gateway
EXPOSE 50051 9102
USER nonroot
ENTRYPOINT ["/gateway"]
CMD ["-rank-base", "/models/base", "-rank-gen", "/models/gen"]
