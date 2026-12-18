# syntax=docker/dockerfile:1
FROM golang:alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/slyn-server ./cmd/server \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/slyn-probe ./cmd/probe

FROM node:lts-alpine

RUN apk add --no-cache \
    chromium \
    nss \
    freetype \
    harfbuzz \
    ca-certificates \
    ttf-freefont

ENV PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1 \
    PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH=/usr/bin/chromium-browser \
    PLAYWRIGHT_HEADLESS=true

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci --omit=dev

COPY deploy/scripts ./deploy/scripts
COPY --from=builder /out/slyn-server /app/slyn-server
COPY --from=builder /out/slyn-probe /app/slyn-probe

RUN mkdir -p /app/data

VOLUME ["/app/data"]
EXPOSE 8085

CMD ["/app/slyn-server"]
