# halyk-genai-aggregate-worker image: the aggregation worker, run as a Deployment
# (/app --config_file /config/app.env). Configuration is not baked in: mount an
# env file; secrets come as environment variables, which win over the file.
# Migrations (schema/postgresql/migration) are embedded and applied at startup.

FROM golang:1.23 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# time/tzdata: Asia/Almaty must load in the distroless image.
RUN CGO_ENABLED=0 go build -trimpath -tags timetzdata -ldflags="-s -w" -o /out/app .

# Static binary on distroless: CA certificates, no shell, runs as non-root.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
# GET /health (HEALTH_PORT) for the liveness probe.
EXPOSE 8086
ENTRYPOINT ["/app"]
CMD ["--config_file", "/config/app.env"]
