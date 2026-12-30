# SMJ single Render service: Go rate API + MiroTalk P2P (SMJ Connect)
# Front proxy (Go, $PORT) -> rate API 127.0.0.1:3002, MiroTalk 127.0.0.1:3001
FROM golang:1.23-alpine AS gobuild
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY *.go tv.html live.html create.html delete-account.html delete-data.html ./
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -o smj-api .

FROM node:22-alpine AS miro
RUN apk add --no-cache git
WORKDIR /mirotalk
# MiroTalk P2P v2.4.45, AGPLv3, unmodified. Pinned commit tested 2026-12-20.
RUN git clone https://github.com/miroslavpejic85/mirotalk.git . \
 && git checkout 05994744080a19b5508bb6b68482b7ffff17f3c9 \
 && cp .env.template .env \
 && cp app/src/config.template.js app/src/config.js \
 && npm install --ignore-scripts --omit=dev \
 && rm -rf .git

FROM node:22-alpine
RUN apk add --no-cache ca-certificates
COPY --from=gobuild /app/smj-api /smj-api
COPY --from=miro /mirotalk /mirotalk
COPY start.sh /start.sh
RUN chmod +x /start.sh
EXPOSE 3000
CMD ["/start.sh"]
